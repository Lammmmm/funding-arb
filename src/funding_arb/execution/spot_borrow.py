"""Independent OKX Spot borrowing driven by currency quota and confirmed receipts."""

import asyncio
from collections.abc import Awaitable, Callable
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import re
from uuid import uuid4

from loguru import logger

from funding_arb.core.exceptions import GatewayError, PermissionDeniedError, PreTradeCheckError, RateLimitError
from funding_arb.core.types import OkxAccountProfile, now_ms
from funding_arb.gateways.okx.borrow_transfer import OkxBorrowTransfer
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.storage.spot_borrow import BorrowAttempt, BorrowMode, Control, SpotBorrowStore, SpotBorrowTask


POLL_MS = 4_000
CLOSED_MS = 45_000
WRITE_GAP_MS = 3_100
HISTORY_WINDOW_MS = 60_000
RECHECK_MS = 10_000
RATE_REFRESH_MS = 60_000
TRANSFER_REJECTIONS = frozenset({
    "50014", "51000", "58015", "58101", "58102", "58103", "58110", "58111", "58113",
    "58114", "58116", "58117", "58119", "58120", "58121", "58350",
})


def borrow_inputs(ccy: str, amount: str) -> tuple[str, Decimal]:
    symbol, amount = ccy.strip().upper(), amount.strip()
    if not re.fullmatch(r"[A-Z0-9]{1,32}", symbol):
        raise ValueError("请输入 OKX 币种代码，例如 ZETA")
    if not re.fullmatch(r"(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)", amount) or len(amount) > 28:
        raise ValueError("请输入大于 0 的十进制币数量")
    qty = Decimal(amount)
    if qty <= 0:
        raise ValueError("请输入大于 0 的十进制币数量")
    return symbol, qty


class SpotBorrowQueue:
    def __init__(
        self,
        store: SpotBorrowStore,
        gateway: Callable[[], Awaitable[OkxExchangeGateway]],
        notifier: BaseNotifier,
        *,
        mode: BorrowMode = "spot",
        clock: Callable[[], int] = now_ms,
    ) -> None:
        self.store = store
        self.gateway = gateway
        self.notifier = notifier
        self.mode = mode
        self.clock = clock

    async def _account(self) -> tuple[OkxExchangeGateway, OkxAccountProfile, str]:
        gateway = await self.gateway()
        creds = gateway.credentials
        if not (creds.api_key and creds.api_secret and creds.passphrase):
            raise PreTradeCheckError("请先配置 OKX 实盘账户凭据")
        profile = await gateway.get_account_config()
        account = profile.uid or hashlib.sha256(creds.api_key.encode()).hexdigest()
        return gateway, profile, account

    async def add(self, ccy: str, amount: str) -> SpotBorrowTask:
        symbol, target = borrow_inputs(ccy, amount)
        gateway, profile, account = await self._account()
        self._check_mode(gateway, profile)
        now = self.clock()
        task = SpotBorrowTask(
            task_id=uuid4().hex, account=account, ccy=symbol, target=target,
            created_ts_ms=now, next_ts_ms=now, mode=self.mode,
        )
        self.store.create(task)
        return task

    def _check_mode(self, gateway: OkxExchangeGateway, profile: OkxAccountProfile) -> None:
        if self.mode == "margin_transfer":
            if gateway.credentials.simulated or profile.acct_lv != "3" or not profile.auto_loan:
                raise PreTradeCheckError("借币划转需要已开启自动借币的 OKX 实盘跨币种全仓账户")
        elif gateway.credentials.simulated or profile.acct_lv != "1":
            raise PreTradeCheckError("独立借币需要 OKX 实盘现货模式账户")

    async def tasks(self) -> list[SpotBorrowTask]:
        if not self.store.list():
            return []
        _, _, account = await self._account()
        tasks = (task for task in self.store.list(account) if task.mode == self.mode)
        return sorted(tasks, key=lambda task: task.created_ts_ms, reverse=True)

    async def control(self, task_id: str, action: Control) -> None:
        _, _, account = await self._account()
        if self.store.get(task_id).mode != self.mode:
            raise KeyError(task_id)
        self.store.control(task_id, account, action, now=self.clock())

    async def run(self) -> None:
        failures = 0
        while True:
            try:
                worked = await self.tick()
            except Exception as exc:
                failures += 1
                if failures == 1:
                    logger.warning("Spot borrowing worker delayed by {}", type(exc).__name__)
                await asyncio.sleep(min(60, 5 * 2 ** min(failures - 1, 4)))
            else:
                failures = 0
                if not worked:
                    await asyncio.sleep(0.5)

    def _due(self, task: SpotBorrowTask, now: int) -> bool:
        if task.mode != self.mode:
            return False
        if task.pending is not None:
            return task.next_ts_ms <= now
        return task.control == "stop" or (task.control == "run" and task.next_ts_ms <= now)

    async def tick(self) -> bool:
        if not any(self._due(task, self.clock()) for task in self.store.list(active_only=True)):
            return False
        with self.store.worker() as owned:
            if not owned:
                return False
            gateway, profile, account = await self._account()
            tasks = [task for task in self.store.list(account, active_only=True)
                     if self._due(task, self.clock())]
            if not tasks:
                return False
            task = min(tasks, key=lambda task: (task.next_ts_ms, task.created_ts_ms))
            await self._step(task, gateway, profile, profile.main_uid or account)
            return True

    def _wait(self, task: SpotBorrowTask, status: str, ms: int) -> None:
        task.status = status
        task.next_ts_ms = self.clock() + ms
        self.store.save(task)

    def _finish(self, task: SpotBorrowTask, status: str) -> None:
        task.status = status
        task.ended_ts_ms = self.clock()
        self.store.save(task)

    async def _notify(self, task: SpotBorrowTask, title: str, warning: bool = False) -> None:
        try:
            await self.notifier.send_alert(
                title,
                f"{task.ccy} | 累计 {task.borrowed:f} / {task.target:f} | 剩余 {task.remaining:f}",
                AlertSeverity.WARNING if warning else AlertSeverity.INFO,
            )
        except Exception:
            logger.warning("Spot borrow notification failed for task {}", task.task_id)

    async def _error(self, task: SpotBorrowTask, exc: GatewayError, attempted: Decimal | None) -> None:
        task.error_code = exc.code or ("network" if exc.retryable else "invalid_response")
        code = task.error_code
        if code in {"59410", "58015", "58101", "58103", "58110", "58111", "58113", "58120"}:
            task.disabled = True
            task.error = "币种借币关闭或不支持，继续低频查询"
            self._wait(task, "disabled", CLOSED_MS)
        elif code == "59417":
            task.error = "借贷资金利用率过高"
            self._wait(task, "waiting", POLL_MS)
        elif code in {"59412", "58116", "58350"}:
            task.error = "当前余额或可借额度不足，缩量后继续循环重试"
            if attempted is not None:
                with localcontext(prec=80):
                    task.batch_cap = max(attempted / 2, task.min_qty or Decimal("0"))
            self._wait(task, "waiting", WRITE_GAP_MS)
        elif code in {"59411", "58117", "58121"}:
            task.error = "保证金或账户可用额度不足，等待恢复后继续循环"
            self._wait(task, "waiting", CLOSED_MS)
        elif code == "59414":
            message = str(exc)
            if "]:" in message:
                message = message.partition("]:")[2]
            numbers = re.findall(r"(?<![A-Za-z\d])\d+(?:\.\d+)?", message)
            minimum = Decimal(numbers[-1]) if numbers else Decimal("0")
            task.error = f"最小借币数量 {minimum:f}" if minimum > 0 else "无法识别最小借币数量"
            if minimum <= 0 or minimum > task.remaining:
                self._finish(task, "failed")
            else:
                task.min_qty = minimum
                if task.batch_cap is not None:
                    task.batch_cap = max(task.batch_cap, minimum)
                self._wait(task, "waiting", WRITE_GAP_MS)
        elif not isinstance(exc, PermissionDeniedError) and (exc.retryable or exc.code is None):
            task.network_failures += 1
            task.error = "接口暂不可用，退避重试"
            self._wait(task, "waiting", min(60_000, 5_000 * 2 ** min(task.network_failures - 1, 4)))
        else:
            task.error = "OKX 拒绝借币请求，请核对错误码及账户权限"
            self._finish(task, "failed")

    async def _step(
        self, task: SpotBorrowTask, gateway: OkxExchangeGateway, profile: OkxAccountProfile, master: str
    ) -> None:
        task.poll_count += 1
        task.last_checked_ts_ms = self.clock()
        self.store.save(task)
        transfer = OkxBorrowTransfer(gateway.http) if task.mode == "margin_transfer" else None
        if task.pending is not None:
            if transfer is None:
                await self._reconcile(task, gateway)
            else:
                await self._reconcile_transfer(task, transfer)
            return
        if task.control == "stop":
            self._finish(task, "stopped")
            return
        if task.remaining <= 0:
            self._finish(task, "completed")
            return
        try:
            self._check_mode(gateway, profile)
        except PreTradeCheckError as exc:
            task.error = str(exc)
            self._finish(task, "failed")
            return
        if transfer is None and not profile.spot_manual_borrow_supported:
            await self._error(task, GatewayError("现货借币开关关闭", code="59410"), None)
            return
        if profile.risk_state_at_risk or (transfer is not None and profile.is_restricted):
            await self._error(task, GatewayError("账户处于风险状态", code="59411"), None)
            return
        if task.min_qty is not None and task.remaining < task.min_qty:
            task.error_code = "59414"
            task.error = "剩余目标低于最小借币数量"
            self._finish(task, "failed")
            return

        if not task.rate_ts_ms or self.clock() - task.rate_ts_ms >= RATE_REFRESH_MS:
            task.rate_ts_ms = self.clock()
            try:
                rate = await gateway.get_borrow_rate(task.ccy)
                task.hourly_rate = (
                    rate.hourly_rate if rate.rate_confirmed and rate.hourly_rate.is_finite() else None
                )
            except GatewayError:
                task.hourly_rate = None
            # Rate refresh must also be throttled when the remaining quota is zero.
            self.store.save(task)
        try:
            if transfer is None:
                quota = await gateway.get_spot_manual_max_loan(task.ccy)
            else:
                owned_qty, quota = await transfer.quota(task.ccy)
                if owned_qty > 0:
                    task.error_code = "own_balance"
                    task.error = "交易账户有该币可划转余额，等待纯借币条件"
                    self._wait(task, "waiting", POLL_MS)
                    return
                if task.error_code == "own_balance":
                    task.error_code = task.error = None
        except GatewayError as exc:
            await self._error(task, exc, None)
            return
        task.available_qty = quota
        if quota is None:
            await self._error(task, GatewayError("额度回执不完整"), None)
            return
        task.network_failures = 0
        qty = min(quota, task.remaining, task.batch_cap or task.remaining)
        if qty <= 0 or (task.min_qty is not None and qty < task.min_qty):
            if not task.disabled and task.error_code is None:
                task.error = "当前可借额度为零" if qty <= 0 else "当前额度低于最小借币量"
            self._wait(task, "disabled" if task.disabled else "waiting", CLOSED_MS if task.disabled else POLL_MS)
            return
        until = self.store.write_until(master)
        if until > self.clock():
            self._wait(task, "waiting", until - self.clock())
            return
        if transfer is not None:
            await self._submit_transfer(task, transfer, master, qty)
            return
        try:
            history = await gateway.get_spot_manual_borrow_history(task.ccy)
        except GatewayError as exc:
            await self._error(task, exc, None)
            return
        await self._submit(task, gateway, master, qty, history)

    async def _submit_transfer(
        self, task: SpotBorrowTask, transfer: OkxBorrowTransfer, master: str, qty: Decimal,
    ) -> None:
        try:
            cash, debt = await transfer.cash_and_debt(task.ccy)
        except GatewayError as exc:
            await self._error(task, exc, None)
            return
        if cash > 0:
            task.error_code = "own_balance"
            task.error = "交易账户有该币现货余额，等待纯借币条件"
            self._wait(task, "waiting", POLL_MS)
            return
        now = self.clock()
        client_id = uuid4().hex
        task.pending = BorrowAttempt(
            qty=qty, sent_ts_ms=now, transfer_client_id=client_id, cash_before=cash, debt_before=debt,
            outcome_unknown=True,
        )
        task.attempts += 1
        task.status = "reconciling"
        task.next_ts_ms = now + RECHECK_MS
        if not self.store.save(task, require_running=True):
            return
        self.store.write_until(master, now + HISTORY_WINDOW_MS)
        try:
            await transfer.submit(task.ccy, qty, client_id)
        except GatewayError as exc:
            if not exc.outcome_unknown and (
                isinstance(exc, (PermissionDeniedError, RateLimitError)) or exc.code in TRANSFER_REJECTIONS
            ):
                task.pending = None
                if exc.code == "58102":
                    exc = RateLimitError(str(exc), code=exc.code)
                await self._error(task, exc, qty)
                return
            task.error_code = exc.code or "unknown_outcome"
        finally:
            self.store.write_until(master, self.clock() + WRITE_GAP_MS)
        await self._reconcile_transfer(task, transfer)

    async def _reconcile_transfer(self, task: SpotBorrowTask, transfer: OkxBorrowTransfer) -> None:
        pending = task.pending
        assert pending is not None and pending.transfer_client_id is not None
        assert pending.cash_before is not None and pending.debt_before is not None
        try:
            state = await transfer.state(task.ccy, pending.qty, pending.transfer_client_id)
            if state == "not_found" and task.error_code == "58350" and pending.outcome_unknown is None:
                # Recover legacy requests wrongly left pending after an explicit rejection.
                # A missing receipt alone NEVER proves that a timed-out POST did not execute.
                cash, debt = await transfer.cash_and_debt(task.ccy)
                if cash == pending.cash_before and debt == pending.debt_before:
                    code = task.error_code
                    task.pending = None
                    task.error = "上一笔因余额不足未借入，已解除等待对账"
                    if self.store.get(task.task_id).control == "stop":
                        self._finish(task, "stopped")
                    else:
                        await self._error(task, GatewayError("已核实旧划转被拒绝", code=code), pending.qty)
                    return
            if state == "failed":
                task.pending = None
                if self.store.get(task.task_id).control == "stop":
                    self._finish(task, "stopped")
                    return
                await self._error(task, GatewayError("OKX 已确认划转失败", code="transfer_failed", retryable=True), None)
                return
            if state == "success":
                cash, debt = await transfer.cash_and_debt(task.ccy)
                with localcontext(prec=80):
                    if pending.cash_before - cash >= pending.qty and debt - pending.debt_before >= pending.qty:
                        await self._credit(task, pending.qty)
                        return
        except GatewayError:
            pass
        task.error_code = task.error_code or "unknown_outcome"
        task.error = f"划转 {pending.transfer_client_id} 尚未核实新增负债，确认前不会重复提交"
        self._wait(task, "reconciling", RECHECK_MS)

    async def _submit(
        self, task: SpotBorrowTask, gateway: OkxExchangeGateway, master: str, qty: Decimal,
        history: list[tuple[int, Decimal, Decimal]],
    ) -> None:
        now = self.clock()
        task.pending = BorrowAttempt(qty=qty, sent_ts_ms=now, prior_events=history)
        task.attempts += 1
        task.status = "reconciling"
        task.next_ts_ms = now + RECHECK_MS
        if not self.store.save(task, require_running=True):
            return
        # Until the POST returns, recovery must assume it may have taken effect.
        self.store.write_until(master, now + HISTORY_WINDOW_MS)
        try:
            receipt = await gateway.spot_manual_borrow_repay(task.ccy, "borrow", qty, authorized=True)
        except PreTradeCheckError:
            task.pending = None
            await self._error(task, GatewayError("现货借币开关关闭", code="59410"), qty)
            return
        except GatewayError as exc:
            if not exc.outcome_unknown and exc.code and exc.code not in {"50000", "50004", "50013", "50026"}:
                task.pending = None
                await self._error(task, exc, qty)
                return
            task.error_code = exc.code or "unknown_outcome"
        else:
            try:
                actual = Decimal(str(receipt.get("amt")))
            except InvalidOperation:
                actual = Decimal("NaN")
            if (
                receipt.get("ccy") == task.ccy and receipt.get("side") == "borrow"
                and receipt.get("sCode") in (None, "", "0", 0)
                and actual.is_finite() and 0 < actual <= qty
            ):
                await self._credit(task, actual)
                return
            task.error_code = "unknown_outcome"
        finally:
            self.store.write_until(master, self.clock() + WRITE_GAP_MS)
        task.error = "借币结果未确认，正在核对 OKX 借币记录"
        self._wait(task, "reconciling", RECHECK_MS)

    async def _reconcile(self, task: SpotBorrowTask, gateway: OkxExchangeGateway) -> None:
        pending = task.pending
        assert pending is not None
        try:
            history = await gateway.get_spot_manual_borrow_history(task.ccy)
        except GatewayError:
            self._wait(task, "reconciling", RECHECK_MS)
            return
        fresh = {
            event for event in history
            if event not in pending.prior_events
            and pending.sent_ts_ms - 2_000 <= event[0] <= pending.sent_ts_ms + HISTORY_WINDOW_MS
        }
        if len(fresh) == 1:
            _, qty, debt = next(iter(fresh))
            prior = max(pending.prior_events, default=None)
            prior_debt = prior[2] if prior is not None else Decimal("0")
            with localcontext(prec=80):
                matched = qty == pending.qty and debt - prior_debt == qty
            if matched:
                await self._credit(task, qty)
                return
        task.error_code = task.error_code or "unknown_outcome"
        task.error = "借币结果未确认，等待可唯一匹配的记录；核实前不会重复提交"
        self._wait(task, "reconciling", RECHECK_MS)

    async def _credit(self, task: SpotBorrowTask, actual: Decimal) -> None:
        reopened = task.disabled
        task.pending = None
        task.disabled = False
        with localcontext(prec=80):
            task.borrowed += actual
        task.batch_cap = None
        task.error_code = task.error = None
        task.network_failures = 0
        task.last_success_ts_ms = self.clock()
        if task.remaining == 0:
            self._finish(task, "completed")
        elif self.store.get(task.task_id).control == "stop":
            self._finish(task, "stopped")
        else:
            self._wait(task, "waiting", WRITE_GAP_MS)
        if reopened:
            await self._notify(task, "OKX 借币已恢复")
        await self._notify(task, "OKX 借币目标已达成" if task.remaining == 0 else "OKX 分批借币成功")
