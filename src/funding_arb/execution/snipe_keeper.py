"""Bring snipe tasks back that stopped by themselves.

A task the owner started runs until the owner pauses or stops it, its target is reached, or
waiting cannot help (``NeedsOwner``). Everything else only interrupts it: a lost reply, an
exchange outage, stale data, a restart of the service. The keeper first settles orders whose
replies were lost, by asking the exchange for their original IDs. Then it starts the task
again through the same checks as the owner's resume button. It never sends, repeats or hedges
an order itself, and it never undoes what the owner decided.

A hedge that is missing is bought by the next start. Before that the account must show that it
is really missing, because the owner may have levelled it by hand meanwhile.
"""

import asyncio
import time

from loguru import logger

from funding_arb.core.enums import InstrumentType
from funding_arb.core.exceptions import (
    NeedsOwner, NetworkTransientError, OrderNotFoundError, RateLimitError,
)
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.order_evidence import verify_missing_entry

POLL_SEC = 1
# Pause before the next start, by the number of interruptions in a row.
DELAYS_SEC = (2, 5, 10, 30, 60)
# A lost order can be ruled out one minute after it was sent. Until then ask often: it may
# have been filled, and then it needs its hedge.
LOOK_UP_SEC, LOOK_UP_FAST_MS = 5, 120_000
# After running this long, the next interruption counts as a new one.
HEALTHY_SEC = 60


def needs_owner(exc: BaseException | None) -> bool:
    """Also finds the reason inside the error that the last check before sending wraps it in."""
    return isinstance(exc, NeedsOwner) or exc is not None and isinstance(exc.__cause__, NeedsOwner)


def explain(exc: BaseException, then="自动继续") -> str:
    """The reason as the owner reads it on the page and the phone."""
    if isinstance(exc, (NetworkTransientError, RateLimitError, TimeoutError)):
        return "暂时连不上交易所，连上后" + then
    return str(exc) or type(exc).__name__


class TaskKeeper:
    def __init__(self, engine):
        self.engine = engine
        self._job: asyncio.Task | None = None

    def start(self):
        self._job = asyncio.create_task(self._watch(), name="market-snipe-keeper")

    async def stop(self):
        job, self._job = self._job, None
        if job is not None:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)

    def waiting(self, t) -> bool:
        """Interrupted, and to be started again without the owner."""
        return (
            t.keep_running and not t.halted and not self.engine._closing
            and (t.runner is None or t.runner.done())
            and t.status in {"paused", "reconciling", "error"}
        )

    def interrupted(self, t, exc=None):
        """A run has just ended although the owner wants it to go on."""
        if exc is not None and not t.pending:
            t.error = explain(exc)
        if t.trouble_ts_ms is None or time.monotonic() - t.run_started >= HEALTHY_SEC:
            t.trouble_ts_ms, t.interruptions = now_ms(), 0
        delay = DELAYS_SEC[min(t.interruptions, len(DELAYS_SEC) - 1)]
        t.interruptions += 1
        self._wait(t, delay)
        logger.info("Market snipe {} interrupted, starts again in {} s", t.task_id, delay)

    @staticmethod
    def _wait(t, seconds):
        t.resume_at = time.monotonic() + seconds
        t.next_retry_ts_ms = now_ms() + int(seconds * 1000)

    async def _watch(self):
        while True:
            await asyncio.sleep(POLL_SEC)
            now = time.monotonic()
            due = []
            for t in list(self.engine.tasks.values()):
                if t.runner is not None and not t.runner.done():
                    if t.trouble_ts_ms is not None and now - t.run_started >= HEALTHY_SEC:
                        t.trouble_ts_ms, t.interruptions = None, 0
                elif self.waiting(t) and now >= t.resume_at:
                    due.append(t)
            await asyncio.gather(*(self._bring_back(t) for t in due))

    async def _bring_back(self, t):
        try:
            await self._settle(t)
            if await self.engine.resume_by_itself(t):
                logger.info("Market snipe {} goes on by itself", t.task_id)
        except Exception as exc:
            if not self.waiting(t):
                return  # The owner acted meanwhile, or a hedge failed.
            if t.trouble_ts_ms is None:
                t.trouble_ts_ms = now_ms()
            if t.error != explain(exc):
                logger.warning("Market snipe {} cannot go on yet: {!r}", t.task_id, exc)
            t.error = explain(exc)
            if needs_owner(exc):
                self.engine.halt(t)
            elif t.pending:  # Also while the exchange cannot be reached.
                fresh = now_ms() - t.trouble_ts_ms < LOOK_UP_FAST_MS
                self._wait(t, LOOK_UP_SEC if fresh else DELAYS_SEC[-1])
            else:
                self._wait(t, DELAYS_SEC[min(t.interruptions, len(DELAYS_SEC) - 1)])
                t.interruptions += 1
            self.engine._notify(t)
        finally:
            if t.halted and t.keep_running:
                self.engine.halt(t)  # A lost hedge turned out to have failed.

    async def _settle(self, t):
        """Find out what became of every order. Raises while anything is still unclear."""
        engine = self.engine
        t.gw = await engine.gateway_provider()
        if t.spot_meta is None or t.perp_meta is None:
            t.spot_meta, t.perp_meta = await asyncio.gather(
                t.gw.get_instrument_meta(t.spot_symbol, InstrumentType.MARGIN),
                t.gw.get_instrument_meta(t.perp_symbol, InstrumentType.PERP),
            )
        if any(o.limit for o in t.pending):
            await engine.chaser.cancel(t, "任务中断，先撤回挂单")
        for o in list(t.pending):
            await self._look_up(t, o)
        if t.pending and not t.spot_notional:
            await engine.reconcile_task(t.task_id)
        if t.pending:
            await self._rule_out_lost_orders(t)
        if t.pending:
            raise RuntimeError("有订单没收到交易所回复，正在核实是否成交，" + (
                "核实后自动继续" if t.keep_running else "核实前其他币暂不下单"))
        await engine.find_outside_hedge(t)
        if t.acc.confirmed_net_exposure_base < 0 and engine._has_executable_unhedged(t):
            return  # It is really missing. Starting again buys it.
        if t.status == "reconciling":
            await engine.reconcile_task(t.task_id)
            if t.status == "reconciling" and t._accepted_ids:
                raise RuntimeError(t.error or "订单和仓位还没核实，核实后自动继续")

    async def _look_up(self, t, o):
        try:
            state = await t.gw.get_order(
                o.request.symbol, o.request.inst_type, client_order_id=o.request.client_order_id)
        except OrderNotFoundError:
            return
        if o.pending:
            o.error = ""
            self.engine._account_order(t, o, state)
            self.engine._queue("orders", t, o.payload(), o.request.client_order_id)

    async def settle_idle(self, t):
        """Settle a task that the owner paused or stopped. It is not started again.

        Until then its lost orders hold up the entries of every other coin.
        """
        try:
            await self._settle(t)
        except Exception as exc:
            reason = explain(exc, "继续核实")
            if t.error != reason:
                logger.warning("Market snipe {} cannot be settled yet: {!r}", t.task_id, exc)
                t.error = reason
                self.engine._notify(t)

    async def _rule_out_lost_orders(self, t):
        """Close orders the exchange never executed.

        Two independent proofs: the exchange knows no such order, and the positions are
        exactly those of the other fills, or somebody has levelled them by hand.
        """
        engine = self.engine
        lost = [o for o in t.pending if o.state is None]
        if len(lost) != len(t.pending):
            return
        proofs = await asyncio.gather(*(
            verify_missing_entry(
                t.gw, o.request.symbol, o.request.client_order_id, o.sent_ts_ms)
            for o in lost
        ))
        if not all(proofs):
            return
        await engine.find_outside_hedge(t)
        check = getattr(engine.risk, "check_lost_entry", None)
        if check is not None:
            await check(t, sum(o.request.qty_base for o in lost))
            await engine.store.put("tasks", t.task_id, t.payload())
        for o, proof in zip(lost, proofs, strict=True):
            if o.state is None:  # The private stream may have reported it after all.
                await engine.reject_unexecuted(t, o, proof)
