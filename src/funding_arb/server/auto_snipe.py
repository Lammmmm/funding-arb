"""Catches by itself what the scan grades A or better, until the margin ratio is used up.

One switch, off by default and kept across restarts. While it is on, all reverse coins are
graded once a minute by the sniper's own rule, and every coin that passes gets an ordinary
loop task with the default parameters. Every check of the sniper still applies to each batch,
and only these tasks also wait while the coin is graded B or C.

At STOP_MM every loop task is stopped, also those started by hand, and the switch goes off.
The sniper refuses a batch that would end below that line, so the ratio comes to rest a
little above it: STOP_BAND counts as reached. Positions are kept.

What the owner did by hand goes first. A coin is left alone while it has a task of theirs,
while it is being closed and for a day after, and once they have stopped a task of it.
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from decimal import ROUND_DOWN, Decimal
from typing import Any

from loguru import logger

from funding_arb.core.enums import ArbDirection
from funding_arb.core.release_window import HOUR_MS, WINDOW_END_MS, WINDOW_START_MS
from funding_arb.core.snipe_batches import LOAN_USE
from funding_arb.core.types import now_ms
from funding_arb.execution.market_snipe import MAX_CONCURRENT_MARKET_TASKS, MarketSnipeCreate
from funding_arb.risk.entry_grade import REFUSED_GRADES
from funding_arb.risk.market_snipe import MIN_ENTRY_USDT
from funding_arb.server.schemas import (
    AutoSnipeCoin,
    AutoSnipeResponse,
    ScanOpportunityResponse,
    quantize_str,
)

_ZERO = Decimal("0")
CAP_USDT = Decimal("5000")  # one leg of a coin, with what is already held
MIN_TARGET_USDT = Decimal("500")  # a drop in price must not start a task for the difference
STOP_MM, STOP_BAND = Decimal("5"), Decimal("0.05")
SCAN_SEC, WATCH_SEC = 60.0, 2.0
# A scan takes CPU time that catches and hedges need in the minutes when quota is released.
QUIET_LEAD_MS = 10_000
CLOSED_PAUSE_MS = 24 * HOUR_MS
IDLE_MS = HOUR_MS  # a waiting task slows down the tries of all others
RETRY_MS = 600_000
SETTLE_MS = 60_000  # until the position table surely shows what a finished task caught

_FINISHED = frozenset({"stopped", "completed"})
_CONFIG_KEY = "auto_snipe"


@dataclass(frozen=True, slots=True)
class Scan:
    rows: list[ScanOpportunityResponse]
    closed: dict[str, int]  # when a coin was last closed, wholly or in part


@dataclass(slots=True)
class State:
    enabled: bool = False
    tasks: dict[str, str] = field(default_factory=dict)  # coin: the task started here
    left_alone: list[str] = field(default_factory=list)  # until the switch is turned on again
    below: dict[str, int] = field(default_factory=dict)  # coin: last pass, while it fails
    stopping: list[str] = field(default_factory=list)  # tasks still to be stopped ...
    reason: str = ""  # ... and why
    note: str = ""  # why it switched itself off


class _Skip(Exception):
    """Why a coin that passed is not started."""


def _pct(ratio: Decimal) -> str:
    return f"{ratio * 100:.0f}%"


def _runs(task: Any) -> bool:
    return task.runner is not None and not task.runner.done()


class AutoSniper:
    def __init__(
        self,
        *,
        engine: Callable[[], Any],
        scan: Callable[[], Awaitable[Scan]],
        live: Callable[[], Any | None],
        store: Any,
        reserve: Callable[[str], Any],
        risk_config: Callable[[], Any],
        closing: Callable[[str], bool] = lambda coin: False,
        blocked: Callable[[], bool] = lambda: False,
        clock: Callable[[], int] = now_ms,
    ) -> None:
        self._engine = engine
        self._scan = scan
        self._live = live
        self._store = store
        self._reserve = reserve
        self._risk_config = risk_config
        self._closing = closing
        self._blocked = blocked
        self._clock = clock
        self._state: State | None = None
        self._lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._passed: dict[str, int] = {}  # coin: last scan that it passed
        self._seen: dict[str, int] = {}  # coin: when one of its tasks last ran
        self._by_hand: set[str] = set()  # running tasks that the owner started
        self._retry: dict[str, tuple[int, str]] = {}
        self._skipped: list[AutoSnipeCoin] = []
        self._scanned_ts: int | None = None
        self._scanned = 0
        self._error = ""
        self._floor: Decimal | None = None

    # --- the switch --------------------------------------------------------------------

    async def switch(self, enabled: bool) -> None:
        async with self._lock:
            state = await self._load()
            if enabled == state.enabled:
                return
            if enabled:
                self._read_floor()
                ratio = self._ratio()
                if ratio is None:
                    raise ValueError("暂时读不到账户 MM，请稍后再试")
                if self._used_up(ratio):
                    raise ValueError(
                        f"账户 MM 现在 {_pct(ratio)}，已经到 {_pct(self._line())}，没有空间再抢")
                # What is still being stopped goes on being stopped.
                self._state = State(enabled=True, stopping=state.stopping, reason=state.reason)
                self._retry.clear()
                self._skipped, self._scanned_ts = [], None
                await self._save()
                self._wake.set()
                logger.info("自动循环抢币已打开，MM {}", _pct(ratio))
                return
            await self._off(list(state.tasks.values()), "自动循环抢币已手动关闭", note="")

    async def view(self) -> AutoSnipeResponse:
        state = await self._load()
        ratio, tasks = self._ratio(), self._engine().tasks
        own = [tasks[i] for i in state.tasks.values() if i in tasks]
        return AutoSnipeResponse(
            enabled=state.enabled,
            mm_pct=quantize_str(ratio * 100, 0) if ratio and ratio.is_finite() else None,
            stop_mm_pct=quantize_str(self._line() * 100, 0),
            coin_cap_usdt=quantize_str(CAP_USDT, 0),
            scanned_ts_ms=self._scanned_ts,
            scanned=self._scanned,
            stopping=[tasks[i].ccy for i in state.stopping if i in tasks],
            running=[t.ccy for t in tasks.values() if t.keep_running],
            coins=[AutoSnipeCoin(
                ccy=t.ccy, task_status=t.status, note=t.stop_reason or t.error,
                caught_usdt=quantize_str(t.spot_notional, 0),
                target_usdt=quantize_str(t.request.target_notional_usdt, 0),
            ) for t in own if t.status not in _FINISHED] + self._skipped,
            note=state.note,
            error=self._error,
        )

    async def _load(self) -> State:
        if self._state is None:
            saved = await self._store.load_global_risk_config(config_key=_CONFIG_KEY) or {}
            if self._state is None:
                self._state = State(**saved)
        return self._state

    async def _save(self) -> None:
        await self._store.save_global_risk_config(asdict(self._state), config_key=_CONFIG_KEY)

    async def _off(self, stop: list[str], reason: str, *, note: str) -> None:
        state = self._state
        state.enabled, state.note, state.reason = False, note, reason
        state.stopping = list(dict.fromkeys([*state.stopping, *stop]))
        state.tasks, state.left_alone, state.below, self._skipped = {}, [], {}, []
        await self._save()
        logger.info("自动循环抢币已关闭：{}", note or reason)
        await self._stop_listed()

    # --- the margin ratio --------------------------------------------------------------

    def _ratio(self) -> Decimal | None:
        """None when it cannot be read. Without any loan the exchange gives no ratio."""
        live = self._live()
        health = live.health() if live else None
        if health is None:
            return None
        return health.margin_ratio if health.margin_ratio is not None else Decimal("Infinity")

    def _read_floor(self) -> None:
        """Once per scan: it takes a transaction on the ledger that the sniper needs, too."""
        self._floor = self._engine().risk.margin_floor()

    def _line(self) -> Decimal:
        if self._floor is None:
            self._read_floor()
        return max(STOP_MM, self._floor)

    def _used_up(self, ratio: Decimal) -> bool:
        return ratio <= self._line() + STOP_BAND

    async def watch(self) -> None:
        async with self._lock:
            state = await self._load()
            now, running = self._clock(), []
            for task in self._engine().tasks.values():
                if task.keep_running or _runs(task):
                    self._seen[task.ccy] = now
                if task.keep_running:
                    running.append(task)
                elif task.task_id in self._by_hand and state.enabled and task.control == "stop":
                    state.left_alone.append(task.ccy)
                    await self._save()
            self._by_hand = {t.task_id for t in running} - set(state.tasks.values())
            if state.enabled and (ratio := self._ratio()) is not None and self._used_up(ratio):
                coins = "、".join(t.ccy for t in running) or "当时没有任务在跑"
                await self._off(
                    [t.task_id for t in running],
                    f"账户 MM 到 {_pct(self._line())}，停止所有抢币任务",
                    note=f"MM 到 {_pct(ratio)}，已停掉所有抢币任务（{coins}）并关闭",
                )
            elif state.stopping:
                await self._stop_listed()

    async def _stop_listed(self) -> None:
        for task_id in list(self._state.stopping):
            task = self._engine().tasks.get(task_id)
            try:
                if task is not None and not await self._stop(task, self._state.reason):
                    continue
            except Exception as exc:
                logger.warning("{} 抢币任务没停掉，马上重试：{}", task.ccy, exc)
                continue
            self._state.stopping.remove(task_id)
            await self._save()

    async def _stop(self, task: Any, reason: str) -> bool:
        """False while it still has to buy a hedge or to look up an order. That goes first."""
        if not task.keep_running:
            return True
        engine = self._engine()
        if engine.only_hedges(task.ccy) or (task.pending and not _runs(task)):
            return False
        await engine.stop_entries(action="stop", ccy=task.ccy, reason=reason)
        return True

    # --- the scan ----------------------------------------------------------------------

    async def scan(self) -> None:
        if not (await self._load()).enabled:
            return
        offset = self._clock() % HOUR_MS
        if WINDOW_START_MS - QUIET_LEAD_MS <= offset < WINDOW_END_MS:
            return
        try:
            found = await self._scan()
        except Exception as exc:
            self._error = f"这次扫描没成功：{type(exc).__name__}，一分钟后再试"
            raise
        async with self._lock:
            if not self._state.enabled:
                return
            self._error = ""
            self._read_floor()
            await self._apply(found)
            self._scanned_ts = self._clock()

    async def _apply(self, found: Scan) -> None:
        rows = [r for r in found.rows if r.direction == ArbDirection.NEGATIVE.value]
        passed = [r for r in rows if r.catch_rating and r.catch_rating not in REFUSED_GRADES]
        self._scanned = len(rows)
        await self._tidy({r.base_ccy for r in passed})
        skipped = [
            AutoSnipeCoin(
                ccy=r.base_ccy, grade=r.rating, note=f"额度要抢时只能算 {r.catch_rating} 级")
            for r in rows if r.rating and r.rating not in REFUSED_GRADES and r not in passed
        ]
        for row in passed:
            coin = row.base_ccy
            if coin in self._state.tasks:
                continue
            try:
                await self._start(coin, self._target(row, found.closed))
            except _Skip as why:
                skipped.append(AutoSnipeCoin(ccy=coin, grade=row.catch_rating, note=str(why)))
        self._skipped = skipped

    async def _tidy(self, passed: set[str]) -> None:
        """Forget finished tasks, and stop those whose coin has not passed for an hour."""
        state, now = self._state, self._clock()
        for coin, task_id in list(state.tasks.items()):
            task = self._engine().tasks.get(task_id)
            if task is None or task.status == "completed":
                del state.tasks[coin]
            elif task.control == "stop":
                del state.tasks[coin]
                state.left_alone.append(coin)
            elif coin in passed or not task.keep_running:
                self._passed[coin] = now
                if state.below.pop(coin, None) is not None:
                    await self._save()
                continue
            else:
                if coin not in state.below:
                    # Saved, so that the hour does not start again with every restart.
                    state.below[coin] = self._passed.get(coin, now)
                    await self._save()
                if now - state.below[coin] < IDLE_MS or task.pending or not await self._stop(
                        task, "评级连续 1 小时不到 A，先停掉，回到 A 会重新开始"):
                    continue
                logger.info("{} 评级连续 1 小时不到 A，停掉它的抢币任务", coin)
                del state.tasks[coin]
            self._passed.pop(coin, None)
            state.below.pop(coin, None)
            await self._save()

    def _target(self, row: ScanOpportunityResponse, closed: dict[str, int]) -> Decimal:
        coin, now = row.base_ccy, self._clock()
        config, tasks = self._risk_config(), self._engine().tasks.values()
        if self._blocked() or config.pause_new_tasks or config.reduce_only_mode:
            raise _Skip("系统现在不允许开新仓")
        if coin in self._state.left_alone:
            raise _Skip("它的抢币任务被你手动停过，重新勾选后才会再抢")
        if any(t.ccy == coin and t.status not in _FINISHED for t in tasks):
            raise _Skip("已经有你自己开的抢币任务")
        if self._closing(coin):
            raise _Skip("正在平仓，或设了到价平仓")
        if now - closed.get(coin, 0) < CLOSED_PAUSE_MS:
            raise _Skip("24 小时内平过仓，先不抢回来")
        if now - self._seen.get(coin, 0) < SETTLE_MS:
            raise _Skip("上一个任务刚结束，等持仓更新")
        retry_ts, why = self._retry.get(coin, (0, ""))
        if now < retry_ts:
            raise _Skip(f"没能开始：{why}，10 分钟后再试")
        if row.rank_state not in {"open", "snipe"}:
            raise _Skip(row.margin_note or "账户或额度还没核实")
        live = self._live()
        view = live.fresh_view() if live else None
        if view is None:
            raise _Skip("持仓数据没更新，先不开新任务")
        held = _ZERO
        for pair in view.pairs:
            if pair.base_ccy.upper() == coin:
                if pair.direction != ArbDirection.NEGATIVE.value:
                    raise _Skip("已有正套持仓")
                legs = pair.spot_notional_usdt, pair.perp_notional_usdt
                held = max(held, *(abs(Decimal(leg or 0)) for leg in legs))
        target = (CAP_USDT - held).to_integral_value(ROUND_DOWN)
        if target < MIN_TARGET_USDT:
            raise _Skip(f"已有 {held:,.0f} U，单币上限 {CAP_USDT:,.0f} U")
        # Of some coins OKX lends this account less than the cap. Then that is the target.
        if row.loan_room_usdt is not None:
            lent = Decimal(row.loan_room_usdt)
            target = min(target, (lent * LOAN_USE).to_integral_value(ROUND_DOWN))
            if target < MIN_TARGET_USDT or held + target < MIN_ENTRY_USDT:
                raise _Skip(f"OKX 按这个账户的借币上限只再借约 {lent:,.0f} U，太少，不抢")
        # Without free quota the room is what margin and tiers carry. The task would only wait.
        room, least = Decimal(row.room_usdt or 0), min(MIN_ENTRY_USDT, target)
        if row.rank_state == "snipe" and room < least:
            raise _Skip(f"按借币上限、档位和 MM 500% 底线只放得下约 {room:,.0f} U，不到 {least:,.0f} U 不抢")
        limit = config.max_active_open_tasks or MAX_CONCURRENT_MARKET_TASKS
        if sum(_runs(t) for t in tasks) >= limit:
            raise _Skip(f"同时最多 {limit} 个任务，已经满了")
        return target

    async def _start(self, coin: str, target: Decimal) -> None:
        engine, state = self._engine(), self._state
        try:
            async with self._reserve(coin):
                task = await engine.create(
                    MarketSnipeCreate(ccy=coin, target_notional_usdt=target).request(
                        refuse_low_grades=True))
                # Saved first: after a crash it is still known whose task this is.
                state.tasks[coin] = task["task_id"]
                await self._save()
                await engine.control(task["task_id"], "start")
        except Exception as exc:
            why = str(getattr(exc, "detail", None) or exc or type(exc).__name__)
            logger.warning("{} 自动抢币没能开始：{}", coin, why)
            self._retry[coin] = self._clock() + RETRY_MS, why
            if task_id := state.tasks.pop(coin, None):
                with suppress(Exception):
                    await engine.control(task_id, "stop")
                await self._save()
            raise _Skip(f"没能开始：{why}，10 分钟后再试") from exc
        self._passed[coin] = self._clock()
        logger.info("{} 评级通过，自动开始抢币，目标 {} U", coin, target)

    # --- the loops ---------------------------------------------------------------------

    async def run(self) -> None:
        await asyncio.gather(self._every(WATCH_SEC, self.watch), self._scans())

    async def _scans(self) -> None:
        while True:
            with suppress(TimeoutError):
                async with asyncio.timeout(SCAN_SEC):
                    await self._wake.wait()
            self._wake.clear()
            await self._try(self.scan)

    async def _every(self, seconds: float, step: Callable[[], Awaitable[None]]) -> None:
        while True:
            await asyncio.sleep(seconds)
            await self._try(step)

    @staticmethod
    async def _try(step: Callable[[], Awaitable[None]]) -> None:
        try:
            await step()
        except Exception as exc:
            logger.warning("自动循环抢币检查失败，稍后重试：{!r}", exc)
