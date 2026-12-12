"""OKX V2 account monitor and journalled, paired reduction batches."""

import asyncio
import json
import os
from decimal import Decimal
from uuid import uuid4

from loguru import logger

from funding_arb.core.enums import ArbAction, ArbDirection, InstrumentType, OrderSide, TaskState
from funding_arb.core.precision import (
    base_qty_to_exchange_size, exchange_size_to_base_qty, truncate_to_step,
)
from funding_arb.core.types import now_ms
from funding_arb.monitor.notifier import AlertSeverity
from funding_arb.risk.ledger import RiskLedger
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.v2 import ZERO, Evaluator
from funding_arb.server.schemas import TaskCreateRequest
from funding_arb.server.supervisor import TaskNotFoundError

D = Decimal


def plan_batch(frame, target, direction, policy):
    engine = Evaluator(frame, target, direction, policy)
    coin = engine.target
    if frame.issues or coin.spot * coin.perp >= 0:
        return None
    paired = min(abs(coin.spot), abs(coin.perp)) * coin.px
    amount = min(paired / D("10"), frame.book_cap, frame.exchange_cap)
    if direction == ArbDirection.NEGATIVE:
        amount = min(amount, coin.debt * coin.px)
    if frame.step_usd:
        amount = truncate_to_step(amount, frame.step_usd)
    if amount <= 0 or amount < frame.minimum_usd:
        return None
    before, after = engine.project(ZERO), engine.project(-amount)
    if after.mm is not None and (frame.mm is None or after.mm <= frame.mm):
        return None
    released = before.initial - after.initial
    stress_before = engine.stress(ZERO, ("standard",))["standard"]["mm"]
    stress_after = engine.stress(-amount, ("standard",))["standard"]["mm"]
    if released <= 0 or (
        stress_after is not None and stress_before is not None and stress_after < stress_before
    ):
        return None
    net = (
        coin.funding_apr
        if direction == ArbDirection.POSITIVE
        else -coin.funding_apr - coin.borrow_apr
    )
    mm_cost = coin.margins(coin.debt, coin.perp, coin.px, coin.mark)[0]
    total = sum(engine.paired_values().values(), ZERO)
    net -= 4 * coin.fee * 100 * 365 / 7
    return dict(
        mm_share=mm_cost / max(D("0.01"), frame.mmr),
        concentration=paired / total,
        symbol=target,
        direction=direction.value,
        amount=amount,
        qty=amount / coin.px,
        mm=frame.mm,
        predicted=after.mm,
        released=released,
        stress=stress_after,
        stress_gain=(stress_after - stress_before if stress_after and stress_before else ZERO),
        debt=coin.debt,
        spot=coin.spot,
        perp=coin.perp,
        interest=coin.accrued_interest,
        net_apr=net,
        depth=frame.book_cap,
        ts=frame.ts_ms,
    )


class AccountRiskMonitor:
    def __init__(self, runtime):
        self.rt = runtime
        self.ledger = RiskLedger()
        self.next_portfolio_check = 0
        self.live = os.getenv("FUNDING_ARB_OKX_AUTO_REDUCE_LIVE", "").lower() == "true"

    async def alert(self, key, value, message, urgent=False):
        attempt = now_ms()
        if self.ledger.event(key, value, attempt, urgent=urgent):
            logger.warning("OKX V2 {}", message)
            try:
                await self.rt.portfolio.notifier.send_alert(
                    title="OKX V2 " + key,
                    message=message,
                    severity=AlertSeverity.CRITICAL if urgent else AlertSeverity.WARNING,
                )
            except Exception as exc:
                self.ledger.retry_event(key, value, attempt)
                logger.warning("V2 通知发送失败：{}", type(exc).__name__)

    async def verify_batch(self, gateway, batch):
        previous = json.loads(batch["evidence"])
        try:
            task = await self.rt.supervisor.get_task_snapshot(batch["task"])
        except TaskNotFoundError:
            # The supervisor persists the task record before it can create any order.
            # A missing record still requires fresh position, debt and open-order checks.
            symbol = previous["symbol"]
            f, _ = await read_frame(
                gateway, symbol, ArbDirection(previous["direction"]), D(20), closing=True
            )
            c = next(c for c in f.coins if c.symbol == symbol)
            if (
                not f.issues
                and 0 <= now_ms() - f.ts_ms <= 20000
                and c.spot == D(previous["spot"])
                and c.perp == D(previous["perp"])
                and c.debt == D(previous["debt"])
            ):
                self.ledger.finish_batch(batch["task"])
                return
            raise ValueError("减仓意图缺少任务记录且交易所状态已变化，保留批次待核对") from None
        if not task.is_terminal:
            if (
                not task.is_active
                and task.can_resume
                and self.live
                and self.ledger.snapshot()["reducing"]
            ):
                await self.rt.supervisor.resume_task(task.task_id)
            return
        symbol = previous["symbol"]
        frame, _ = await read_frame(
            gateway, symbol, ArbDirection(previous["direction"]), D(20), closing=True
        )
        c = next(c for c in frame.coins if c.symbol == symbol)
        qty = D(task.gross_maker_filled_base)
        spot_move, perp_move = c.spot - D(previous["spot"]), c.perp - D(previous["perp"])
        # An unresolved or partially covered batch must retain its durable interlock.
        sign = D(1) if previous["direction"] == "negative" else D(-1)
        ok = (
            task.state in {"completed", "halted"}
            and qty > 0
            and D(task.in_flight_hedge_base) == 0
            and (frame.mm is None or frame.mm >= D(previous["mm"]))
            and not frame.issues
            and frame.ts_ms > int(previous["ts"])
            and 0 <= now_ms() - frame.ts_ms <= 20000
            and abs(sign * spot_move - qty) <= qty * c.fee
            and abs(-sign * perp_move - qty) <= qty * c.fee
            and abs(spot_move + perp_move) <= qty * c.fee
            and (sign < 0 or D(previous["debt"]) - c.debt >= qty * (1 - c.fee))
        )
        message = (
            f"{symbol} 实际 MM={frame.mm}, 负债={c.debt}, "
            f"利息={c.accrued_interest}, 净数量={c.spot + c.perp}"
        )
        await self.alert("减仓复核", batch["task"] + str(ok), message, urgent=not ok)
        if ok:
            self.ledger.finish_batch(batch["task"])

    def trend(self, coin, ts):
        prior = self.ledger.sample_coin(coin.symbol, coin.borrow_apr, coin.funding_apr, coin.px, ts)
        if not prior or ts <= prior["ts"]:
            return {}
        sign = -1 if coin.debt else 1
        return dict(
            borrow_increase=max(ZERO, coin.borrow_apr - D(prior["apr"])),
            carry_drop=max(ZERO, sign * (D(prior["funding"]) - coin.funding_apr)),
            volatility=abs(coin.px / D(prior["price"]) - 1),
        )

    async def review_portfolio(self, gw, policy, metrics):
        summary = await self.rt.portfolio.get_portfolio_snapshot(force_refresh=True)
        pair = next((p for p in summary.pairs if p.direction in {"negative", "positive"}), None)
        if not pair:
            return
        direction = ArbDirection(pair.direction)
        frame, _ = await read_frame(gw, pair.base_ccy, direction, D(20), closing=True)
        if not 0 <= now_ms() - frame.ts_ms <= 20000:
            raise ValueError("逐币压力快照过期")
        worst = Evaluator(frame, pair.base_ccy, direction, policy).stress(ZERO, policy.enforced)
        for name, risk in worst.items():
            failed = risk["mm"] is not None and risk["mm"] < policy.scenario_floor(name)
            await self.alert(
                "压力-" + name, str(failed), f"{risk['scope']} 压力 MM={risk['mm']}。" + metrics
            )
        for c in frame.coins:
            change = self.trend(c, frame.balance_ts)
            if c.debt or c.perp:
                uncovered = max(ZERO, c.debt - max(ZERO, c.perp))
                abnormal = uncovered * c.px > max(frame.minimum_usd, frame.equity * D(".01"))
                await self.alert(
                    c.symbol + "负债",
                    str(abnormal),
                    f"负债={c.debt}, 应计利息={c.accrued_interest}, 未对冲负债={uncovered}。"
                    + metrics,
                )
                jump = change.get("borrow_increase", ZERO)
                await self.alert(
                    c.symbol + "利率",
                    str(jump > D(5)),
                    f"借币 APR={c.borrow_apr}%，上涨={jump} 个百分点。" + metrics,
                )

    async def _verified_interest_adjustment(self, gw, rec, orders, balances, meta):
        """Explain a completed short's balance drift with complete official interest history.

        Interest remains in live liabilities and in every risk projection. This only
        distinguishes already-booked interest from an unsettled execution reservation.
        Missing history, changed positions or unmatched legs retain the reservation.
        """
        baseline_ts = rec.baseline_captured_ts_ms
        now = now_ms()
        if (
            rec.state not in {TaskState.COMPLETED, TaskState.HALTED}
            or rec.direction != ArbDirection.NEGATIVE
            or rec.action != ArbAction.OPEN
            or not baseline_ts
            or not 0 <= now - baseline_ts < 365 * 24 * 3600 * 1000
            or not orders
        ):
            return None
        rows = await gw.get_interest_accrued(meta.base_ccy, limit=100)
        # A full page might omit older charges; never infer complete coverage from it.
        if not rows or len(rows) >= 100:
            return None
        interest = ZERO
        seen = set()
        for row in rows:
            stamp = int(row["ts"])
            cost = D(str(row["interest"]))
            if (
                row["ccy"] != meta.base_ccy
                or row["mgnMode"] != "cross"
                or row.get("instId")
                or str(row["type"]) != "2"
                or stamp in seen
                or not 0 < stamp <= now
                or not cost.is_finite()
                or cost < ZERO
            ):
                return None
            seen.add(stamp)
            if stamp > baseline_ts:
                interest += cost
        if interest <= ZERO:
            return None
        expected = [rec.baseline_spot_base, rec.baseline_perp_base]
        for record in orders:
            order = record.order
            if order.symbol == rec.spot_symbol and order.inst_type in {
                InstrumentType.SPOT, InstrumentType.MARGIN,
            }:
                leg = 0
            elif order.symbol == rec.perp_symbol and order.inst_type == InstrumentType.PERP:
                leg = 1
            else:
                return None
            expected[leg] += order.filled_qty_base * (1 if order.side == OrderSide.BUY else -1)
            if order.fee_ccy == meta.base_ccy:
                expected[0] -= order.fee_paid
        spot_meta = await gw.get_instrument_meta(rec.spot_symbol, InstrumentType.SPOT)
        tolerance = exchange_size_to_base_qty(spot_meta.min_size, spot_meta)
        if (
            abs(balances[0] + interest - expected[0]) >= tolerance
            or balances[1] != expected[1]
        ):
            return None
        health = await gw.get_account_health()
        last_order_ts = max(r.order.updated_ts_ms for r in orders)
        if not (
            0 <= now_ms() - health.ts_ms <= 20000
            and health.ts_ms >= max(rec.updated_ts_ms, last_order_ts, max(seen))
        ):
            return None
        for value, symbol, kind in zip(balances, (rec.spot_symbol, rec.perp_symbol),
                                       (InstrumentType.SPOT, InstrumentType.PERP), strict=True):
            if await gw.get_net_position_base(symbol, kind) != value:
                return None
        return interest

    async def reconcile_terminal_owner(self, gw, owner):
        """Recover a crash after a task committed its terminal state but before budget release."""
        rt = self.rt
        rec = await rt.store.load_task_record(owner)
        if not rec or rec.state not in {TaskState.COMPLETED, TaskState.HALTED}:
            return
        if rec.baseline_spot_base is None or rec.baseline_perp_base is None:
            return
        try:
            self.ledger.lock_executor(owner)
        except ValueError:
            return
        try:
            orders = await rt.store.load_task_orders(owner)
            if any(r.submission_unknown or not r.order.status.is_terminal for r in orders):
                return
            parts = ((rec.spot_symbol, InstrumentType.SPOT), (rec.perp_symbol, InstrumentType.PERP))
            balances = []
            for symbol, kind in parts:
                if await gw.get_open_orders(symbol, kind):
                    return
                balances.append(await gw.get_net_position_base(symbol, kind))
            delta = sum(balances) - rec.baseline_spot_base - rec.baseline_perp_base
            meta = await gw.get_instrument_meta(rec.perp_symbol, InstrumentType.PERP)
            expected = [rec.baseline_spot_base, rec.baseline_perp_base]
            for record in orders:
                order = record.order
                if order.symbol == rec.spot_symbol and order.inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}:
                    leg = 0
                elif order.symbol == rec.perp_symbol and order.inst_type == InstrumentType.PERP:
                    leg = 1
                else:
                    return
                expected[leg] += order.filled_qty_base * (1 if order.side == OrderSide.BUY else -1)
                if order.fee_ccy == meta.base_ccy:
                    expected[0] -= order.fee_paid
            spot_meta = await gw.get_instrument_meta(rec.spot_symbol, InstrumentType.SPOT)
            tolerance = exchange_size_to_base_qty(spot_meta.lot_size, spot_meta)
            if balances[1] != expected[1]:
                return
            if abs(balances[0] - expected[0]) > tolerance:
                interest = await self._verified_interest_adjustment(gw, rec, orders, balances, meta)
                if interest is None:
                    return
                delta += interest
            _, residual = base_qty_to_exchange_size(abs(delta), meta, strict_min_check=False)
            if not residual:
                health = await gw.get_account_health()
                last_order_ts = max((r.order.updated_ts_ms for r in orders), default=rec.updated_ts_ms)
                if not (0 <= now_ms() - health.ts_ms <= 20000 and health.ts_ms >= max(rec.updated_ts_ms, last_order_ts)):
                    return
                for value, (symbol, kind) in zip(balances, parts, strict=True):
                    if await gw.get_net_position_base(symbol, kind) != value or await gw.get_open_orders(symbol, kind):
                        return
                self.ledger.release(owner, now_ms())
                self.ledger.clear_wait(owner)
                reservations = getattr(rt, 'reservation_manager', None)
                if reservations is not None:
                    await reservations.release(owner)
        finally:
            self.ledger.unlock_executor(owner)

    async def cycle(self):
        market = getattr(self.rt, "market_snipe", None)
        if market is not None:
            await market.reconcile_inactive()
        service = self.rt.portfolio
        async with service._gateway_lock:
            gw = await service._get_gateway()
            config = await gw.http.get("/api/v5/account/config", auth=True)
            if (
                not config
                or config[0].get("acctLv") != "3"
                or config[0].get("posMode") != "net_mode"
            ):
                raise ValueError("当前账户模式不支持 OKX V2 自动减仓")
            health = await gw.get_account_health()
        state = self.ledger.snapshot()
        policy = state["policy"]
        active_owners = [
            row["owner"] for row in (state.get("reservations") or []) if row.get("owner")
        ]
        if not active_owners and state["owner"]:
            active_owners = [state["owner"]]
        for active_owner in active_owners:
            await self.reconcile_terminal_owner(gw, active_owner)
        if (
            health.adjusted_equity_usd is None
            or health.adjusted_equity_usd <= 0
            or health.initial_margin_usd is None
        ):
            raise ValueError("缺少有效权益或 IMR")
        mm = health.margin_ratio
        verified_flat = False
        if mm is None and health.initial_margin_usd == 0 and health.maintenance_margin_usd == 0:
            health, wallets = await gw.get_account_health_and_balances()
            mm = health.margin_ratio
            verified_flat = (
                not await gw.get_all_swap_positions()
                and not any(w.liability_base for w in wallets.values())
                and health.initial_margin_usd == 0
                and health.maintenance_margin_usd == 0
            )
        reducing = self.ledger.observe(mm, health.ts_ms, now_ms(), verified_flat=verified_flat)
        imr = health.initial_margin_usd * 100 / health.adjusted_equity_usd
        level = policy.level(mm) if mm is not None else "normal"
        official = f"{mm * 100:.2f}%" if mm is not None else "无负债或持仓"
        metrics = f"官方 MM={official}，IMR={imr:.2f}%，账户时间={health.ts_ms}"
        crossed = [
            str(floor * 100) + "%"
            for floor in (policy.normal, policy.post_open, policy.reduce, policy.emergency)
            if mm is not None and mm < floor
        ]
        await self.alert(
            "账户分级",
            level,
            metrics + "；低于 " + ", ".join(crossed) if crossed else metrics + "，正常",
            urgent=level == "emergency",
        )
        await self.alert("IMR", str(imr >= policy.max_imr_pct), metrics)
        batch = self.ledger.batch()
        if batch:
            if self.live and not reducing:
                try:
                    pending = await self.rt.supervisor.get_task_snapshot(batch["task"])
                    if pending.is_active:
                        await self.rt.supervisor.stop_task(
                            pending.task_id, reason="V2 recovery target reached"
                        )
                except TaskNotFoundError:
                    pass
            await self.verify_batch(gw, batch)
            return
        if not reducing:
            await self.alert("减仓状态", "recovered", "达到恢复目标，重新评估开仓。" + metrics)
            if now_ms() >= self.next_portfolio_check and mm is not None:
                self.next_portfolio_check = now_ms() + 60000
                await self.review_portfolio(gw, policy, metrics)
            return
        await self.alert("减仓状态", "reducing", "禁止新增 Maker 和借币。" + metrics, urgent=True)
        if self.live:
            for task in await self.rt.supervisor.list_tasks():
                if task.is_active and task.action == "open":
                    await self.rt.supervisor.stop_task(task.task_id, reason="V2 risk reduction")
        portfolio = await service.get_portfolio_snapshot(force_refresh=True)
        options = []
        for pair in portfolio.pairs:
            if pair.direction not in {"positive", "negative"}:
                continue
            direction = ArbDirection(pair.direction)
            frame, _ = await read_frame(gw, pair.base_ccy, direction, D(20), closing=True)
            if not 0 <= now_ms() - frame.ts_ms <= 20000 or frame.mm is None:
                continue
            if not self.ledger.observe(frame.mm, frame.balance_ts, now_ms()):
                return
            plan = plan_batch(frame, pair.base_ccy, direction, policy)
            if plan:
                c = next(c for c in frame.coins if c.symbol == pair.base_ccy)
                plan.update(self.trend(c, frame.balance_ts))
                options.append(plan)
        if not options:
            await self.alert(
                "减仓计划", "no_batch", "暂无可验证改善风险的双边批次。" + metrics, urgent=True
            )
            return

        # Rank each observable input across the candidates so USD, APR, and ratios
        # do not dominate merely because their units have larger numeric scales.
        def priority(plan):
            scores = (
                ("stress_gain", 3),
                ("released", 3),
                ("mm_share", 2),
                ("concentration", 1),
                ("net_apr", -1),
                ("borrow_increase", 1),
                ("carry_drop", 1),
                ("volatility", 1),
                ("depth", 1),
            )
            if level == "emergency":
                scores = (("released", 3), ("depth", 3), ("stress_gain", 2), ("mm_share", 1))
            return sum(
                abs(weight)
                for key, weight in scores
                for other in options
                if weight * (plan.get(key, ZERO) - other.get(key, ZERO)) > 0
            )

        best = max(options, key=lambda p: (priority(p), p["released"]))
        mode = "实盘" if self.live else "DRY-RUN"
        await self.alert(
            "减仓计划",
            mode + best["symbol"],
            f"{mode} {best['symbol']} 双边数量={best['qty']}, 预计 MM={best['predicted']}。"
            + metrics,
        )
        if not self.live:
            return
        symbol = best["symbol"]
        task_id = "v2-reduce-" + uuid4().hex[:16]
        if self.ledger.begin_batch(task_id, json.dumps(best, default=str), state["revision"]):
            await self.rt.supervisor.start_task(
                TaskCreateRequest(
                    task_id=task_id,
                    spot_symbol=symbol + "-USDT",
                    perp_symbol=symbol + "-USDT-SWAP",
                    action="close",
                    direction=best["direction"],
                    target_base_qty=best["qty"],
                )
            )

    async def run(self):
        while True:
            try:
                await self.cycle()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
                await self.alert("账户数据或减仓异常", reason, reason + "；保留预占与未核实批次")
            await asyncio.sleep(10)
