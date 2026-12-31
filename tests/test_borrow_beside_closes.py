"""A real borrow task and a real close on one account, up to the very end of the close."""

import asyncio
from contextlib import asynccontextmanager
from decimal import Decimal as D

import pytest
from test_close_loop_fixes import CREDS, _ape_metas, _book, _CloseFeeSimGateway
from test_market_snipe_limit_follow import fast, flat, until  # noqa: F401
from test_market_snipe_limit_risk import real_risk

from funding_arb.core.enums import ArbDirection, Environment, InstrumentType, OrderType
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.okx.dust import TailBalance
from funding_arb.risk import market_snipe as risk_module
from funding_arb.server import supervisor as supervisor_module
from funding_arb.server.schemas import PortfolioCloseNowRequest
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore

LEGS = (("APE-USDT", InstrumentType.MARGIN), ("APE-USDT-SWAP", InstrumentType.PERP))


class ClosingApe:
    """APE at 0.1 is bought back. Its price never rests, and someone keeps selling to us."""

    def __init__(self, sup, positions):
        self.sup, self.coins = sup, positions
        self.fills, self.prices, self.seen, self.unhedged = 0, set(), [], []
        self.selling = asyncio.Event()

    @property
    def managed(self):
        return next(iter(self.sup._active_tasks.values()), None)

    @property
    def order(self):
        return next((o for o in self.managed.engine.gateway.orders.values()
                     if o.order_type != OrderType.MARKET and not o.status.is_terminal), None)

    async def market(self):
        n = 0
        while self.managed is not None:
            n += 1
            gateway, bid = self.managed.engine.gateway, D("0.1000") + D("0.0002") * (n // 4 % 3)
            for symbol, kind in LEGS:
                await gateway.event_bus.publish(_book(symbol, kind, str(bid), str(bid + D("0.0002"))))
            order = self.order
            if order is not None:
                self.prices.add(order.price)
                if self.selling.is_set() and n % 3 == 0:
                    self.fills += 1
                    await gateway.emit_maker_fill(
                        order.client_order_id, min(D(130), order.remaining_qty_base))
            self.unhedged.append(abs(sum(self.coins.values())))
            self.seen.append(self.sup.market_close_activity())
            await asyncio.sleep(0.01)

    def account(self, get):
        """For the samples of the borrow task. There every coin costs 100: 1000 times as much."""
        async def read(path, params=None, **kwargs):
            rows = await get(path, params=params, **kwargs)
            name = path.removeprefix("/api/v5/")
            if name == "account/balance":
                for row in rows[0]["details"]:
                    if row["ccy"] == "APE":
                        row.update(dict.fromkeys(("eq", "cashBal", "liab"), str(self.coins["spot"] / 1000)))
                    elif row["ccy"] == "USDT":
                        row["cashBal"] = str(100000 + self.coins["spot"] / 10)
            elif name == "account/positions":
                for row in rows:
                    if row["instId"] == "APE-USDT-SWAP":
                        row["pos"] = str(self.coins["perp"] / 100)
            elif name == "trade/orders-pending" and self.managed is not None and self.order:
                rows = [{"instId": "APE-USDT", "clOrdId": self.order.client_order_id}]
            return rows
        return read


@asynccontextmanager
async def closing_ape(tmp_path, monkeypatch, coins=10000, selling=True):
    positions = {"spot": D(-coins), "perp": D(coins)}
    metas = dict(zip(("spot_meta", "perp_meta"), _ape_metas()))

    def connect(*args):
        gateway = _CloseFeeSimGateway(
            *args, **metas, auto_fill_maker_limit=False, buy_base_fee_rate=D(0), **{
                f"{leg}_book": _book(*where, "0.1000", "0.1002")
                for leg, where in zip(("spot", "perp"), LEGS)})
        gateway.positions = positions
        return gateway

    store = SqliteStateStore(tmp_path / "closes.sqlite")
    await store.initialize()
    sup = TaskSupervisor(
        state_store=store, state_db_path=str(store.db_path), server_env=Environment.DEMO,
        simulated=True, credentials_provider=lambda: CREDS, gateway_factory=connect)

    @asynccontextmanager
    async def guard(ccy, *, after_close=False):
        yield

    async def tail(gateway, ccy):
        return TailBalance(spot=positions["spot"], debt=-positions["spot"], perp=positions["perp"])

    sup.configure_cleanup_guard(guard)
    monkeypatch.setattr(supervisor_module, "read_tail", tail)
    ape = ClosingApe(sup, positions)
    if selling:
        ape.selling.set()
    await sup.close_portfolio_position_now(PortfolioCloseNowRequest(
        spot_symbol="APE-USDT", perp_symbol="APE-USDT-SWAP", direction=ArbDirection.NEGATIVE,
        target_base_qty=D(coins), notional_usdt=D(coins) / 10), auto_cleanup=True)
    market = asyncio.create_task(ape.market())
    try:
        yield ape
    finally:
        market.cancel()
        await asyncio.gather(market, return_exceptions=True)
        await sup.shutdown()


async def borrow_beside(tmp_path, monkeypatch, ape):
    """A task for 3000 U of SOL that has caught some quota and holds the rest with a limit order."""
    engine, gw, t = await real_risk(tmp_path, monkeypatch)
    waits, wait = [], engine._wait_reconciliation

    async def waited(task, exc):
        waits.append(str(exc))
        await wait(task, exc)

    monkeypatch.setattr(engine, "_wait_reconciliation", waited)
    gw.http.get = ape.account(gw.http.get)
    engine.risk.close_provider = ape.sup.market_close_activity
    gw.pool = D(8)
    await engine.control(t.task_id, "start")
    await until(lambda: t.resting and t.status == "waiting_inventory" and flat(gw), 6)
    return engine, gw, t, waits


def borrowed(gw):
    """Coins sold, and coins that an open order holds."""
    return sum(order.remaining_qty_base for order in gw.live.values()) - gw.spot


async def catches(gw, coins):
    """The pool gets some coins back, and they are locked at once."""
    before, gw.pool = borrowed(gw), D(coins)
    await until(lambda: borrowed(gw) > before + coins * D("0.7") and flat(gw), 4)


@pytest.mark.asyncio
async def test_a_catch_goes_on_beside_the_fills_of_a_close(tmp_path, monkeypatch):
    async with closing_ape(tmp_path, monkeypatch, coins=100000) as ape:
        engine, gw, t, waits = await borrow_beside(tmp_path, monkeypatch, ape)
        try:
            for coins in (6, 6, 5):
                enough = ape.fills + 4
                await gw.buy(3)  # Buyers take some of ours, too.
                await catches(gw, coins)
                await until(lambda enough=enough: ape.fills >= enough)
            gw.pool = D(100)
            await until(lambda: t.status == "waiting_sale" and engine._unlocked(t) < 50, 6)
            await gw.buy(100)
            await asyncio.wait_for(t.runner, 8)
            assert t.status == "completed" and flat(gw) and not gw.cancels, t.snapshot()
            # All the while the close went on as usual, and nothing had to wait for it.
            assert ape.fills > 20 and len(ape.prices) > 1 and ape.managed and not waits
            assert not any(a.blocked for a in ape.seen) and any(a.resting_usdt for a in ape.seen)
            assert max(ape.unhedged) * D("0.1") < ape.managed.config.quoting.single_slice_usdt
        finally:
            await engine.shutdown()


@pytest.mark.asyncio
async def test_the_end_of_a_close_leaves_the_quota_alone(tmp_path, monkeypatch):
    """The last sweep, the check and the clean-up take some seconds after the last fill."""
    monkeypatch.setattr(risk_module, "BLOCKED_GRACE_SEC", 0)  # Any trouble would return the quota.
    sweeping, swept = asyncio.Event(), asyncio.Event()

    async def sweep(*args, **kwargs):
        sweeping.set()
        await swept.wait()
        return TailBalance(D(0), D(0), D(0))

    monkeypatch.setattr(supervisor_module, "sweep_after_close", sweep)
    async with closing_ape(tmp_path, monkeypatch, coins=3000, selling=False) as ape:
        engine, gw, t, waits = await borrow_beside(tmp_path, monkeypatch, ape)
        try:
            task_id = ape.managed.task_id
            ape.selling.set()
            await asyncio.wait_for(sweeping.wait(), 10)
            assert ape.sup.market_close_activity().symbols == {"APE"}
            await catches(gw, 6)
            swept.set()
            await until(lambda: ape.managed is None)
            assert (await ape.sup.state_store.load_close_audit(task_id))["status"] == "flat"
            assert not ape.sup.market_close_activity().symbols
            await catches(gw, 6)
            assert t.control == "run" and not gw.cancels and not waits, (waits, t.snapshot())
            assert not any(a.blocked for a in ape.seen)
        finally:
            await engine.shutdown()


@pytest.mark.asyncio
async def test_a_close_that_comes_back_is_looked_up_before_entries_go_on(tmp_path, monkeypatch):
    """After a restart nobody knows at first what became of its last orders."""
    async with closing_ape(tmp_path, monkeypatch) as ape:
        await until(lambda: ape.fills > 3)
        task_id, asked, reply = ape.managed.task_id, asyncio.Event(), asyncio.Event()
        await ape.sup.stop_task(task_id)
        await until(lambda: ape.managed is None)
        look_up = ArbitrageExecutionEngine._reconcile_on_resume

        async def slowly(engine):
            asked.set()
            await reply.wait()
            await look_up(engine)

        monkeypatch.setattr(ArbitrageExecutionEngine, "_reconcile_on_resume", slowly)
        await ape.sup.resume_task(task_id)
        assert ape.sup.market_close_activity().symbols == {"APE"}
        await asyncio.wait_for(asked.wait(), 3)
        assert ape.sup.market_close_activity().blocked
        reply.set()
        await until(lambda: not ape.sup.market_close_activity().blocked)
        assert ape.managed.engine.accumulator.gross_maker_filled_base > 0
