"""What the account says about a missing hedge, with the numbers of MINA on 2027-01-01.

150,000 coins were sold and 113,000 bought as perpetuals. Before the other 37,000 are bought
late, the account has to show that nobody else has bought them, or closed the position.
"""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from test_snipe_push import new_task, trade

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, InstrumentType, LegType, VenueId
from funding_arb.core.exceptions import OrderNotFoundError, PositionsUnclear, StaleMarketDataError
from funding_arb.core.types import InstrumentMeta, now_ms
from funding_arb.gateways.okx.order_evidence import verify_missing_entry
from funding_arb.risk import market_snipe as risk_module
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.server import app as server

SOLD, HEDGED, MISSING = D(150_000), D(113_000), D(37_000)
RISK = MarketSnipeRisk.__new__(MarketSnipeRisk)  # These rules need nothing of its own.


def task(before=(0, 0), others=(0, 0), interest=0, bills=True, keep_running=True, hedged=HEDGED):
    """``before``: the account when the task began. ``others``: what was not done by the task."""
    t = new_task("MINA", "6000")
    t.keep_running = keep_running
    t.spot_meta, t.perp_meta = (
        InstrumentMeta(VenueId.OKX, symbol, kind, "MINA", "USDT", D(".00001"), lot, lot,
                       is_contract=kind == InstrumentType.PERP, contract_val=D(1))
        for symbol, kind, lot in (
            ("MINA-USDT", InstrumentType.MARGIN, D(".000001")),
            ("MINA-USDT-SWAP", InstrumentType.PERP, D(1))))
    t.ref_price = D("0.04")
    t.baseline_spot, t.baseline_perp = map(D, before)
    t.baseline_ts_ms = now_ms() - 3_600_000
    trade(t, LegType.SPOT, SOLD * D("0.04"), "0.04", now_ms())
    trade(t, LegType.PERP, hedged * D("0.04"), "0.04", now_ms())
    held = {
        InstrumentType.MARGIN: t.baseline_spot - SOLD + others[0] - D(interest),
        InstrumentType.PERP: t.baseline_perp + hedged + others[1],
    }

    async def position(symbol, kind):
        return held[kind]

    async def accrued(ccy, limit):
        return [dict(ccy=ccy, ts=now_ms() - 1000, interest=str(interest), mgnMode="cross",
                     type="2")] if interest else []

    t.gw = SimpleNamespace(get_net_position_base=position)
    if bills:
        t.gw.get_interest_accrued = accrued
    t.held = held
    return t


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [
    dict(),
    dict(interest=35),  # As it was after an hour.
    dict(interest=35, bills=False),  # Too little to matter, so no bill is needed.
    dict(interest=900),  # After a day.
    dict(others=(0, 300)),  # Less than anybody would buy to level this.
    dict(before=(-5000, 4000)), dict(before=(-5000, 42_000)),
])
async def test_a_hedge_that_nobody_has_bought_is_still_missing(state):
    t = task(**state)
    assert not await RISK.count_outside_hedge(t)
    assert -t.acc.confirmed_net_exposure_base == MISSING and not t.levelled_spot + t.levelled_perp


@pytest.mark.asyncio
@pytest.mark.parametrize("state, counted", [
    (dict(others=(0, MISSING)), (0, MISSING)),
    (dict(others=(0, MISSING + 900), interest=900), (0, MISSING)),
    (dict(others=(0, MISSING), interest=900), (0, MISSING)),
    (dict(others=(MISSING, 0)), (MISSING, 0)),
    (dict(others=(MISSING - 20_000, 20_000)), (MISSING - 20_000, 20_000)),
    # The gap from before was levelled as well, or had already made up for a part.
    (dict(before=(-5000, 4000), others=(0, MISSING + 1000)), (0, MISSING)),
    (dict(before=(0, 7000), others=(0, 30_000)), (7000, 30_000)),
    # Closed by hand after the task was stopped.
    (dict(others=(SOLD, -HEDGED), keep_running=False), (MISSING, 0)),
])
async def test_what_others_bought_counts_as_the_hedge(state, counted):
    t = task(**state)
    assert await RISK.count_outside_hedge(t)
    assert (t.levelled_spot, t.levelled_perp) == counted
    assert t.acc.confirmed_net_exposure_base == 0
    await RISK.check_positions(t)  # The task can be settled, and a second look finds nothing.
    assert not await RISK.count_outside_hedge(t)


@pytest.mark.asyncio
@pytest.mark.parametrize("state, text", [
    (dict(others=(0, 20_000)), "拉平后会自动识别"), (dict(others=(20_000, 0)), "拉平后会自动识别"),
    (dict(others=(0, -20_000)), "拉平后会自动识别"), (dict(others=(0, 60_000)), "拉平后会自动识别"),
    (dict(others=(SOLD, -HEDGED)), "请停止这个任务"),
    (dict(others=(MISSING, 0), bills=False), "利息账单还没读全"),
])
async def test_an_account_that_fits_neither_is_left_alone(state, text):
    t = task(**state)
    with pytest.raises(PositionsUnclear, match=text):
        await RISK.count_outside_hedge(t)
    assert -t.acc.confirmed_net_exposure_base == MISSING


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", [None, D(37_000)])
@pytest.mark.parametrize("state, taken", [
    (dict(), False), (dict(interest=900), False),
    (dict(interest=900, others=(0, 900)), True), (dict(interest=900, others=(899, 0)), True),
    (dict(interest=900, others=(0, 500)), True),
    (dict(others=(SOLD, -SOLD)), True), (dict(others=(70_000, -70_000)), True),
    (dict(before=(-5000, 4000), others=(0, 1000)), True),
    (dict(others=(SOLD + 120, -SOLD)), True),  # 5 USDT more had to be bought back than was owed.
])
async def test_a_level_account_is_taken_as_it_is(monkeypatch, state, taken, lost):
    """Levelled or closed by somebody else while the task was paused. Nothing is open then."""
    monkeypatch.setattr(risk_module, "LOOK_AGAIN_SEC", 0)
    t = task(**state, hedged=SOLD)
    before, t.account_rest = (t.baseline_spot, t.baseline_perp), (D(1), D(1))
    await (RISK.check_lost_entry(t, lost) if lost else RISK.check_settled(t))
    assert ((t.baseline_spot, t.baseline_perp) != before) is taken
    assert (t.account_rest is None) is taken
    await RISK.check_positions(t)  # The next comparison is exact again.


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", [None, D(37_000)])
@pytest.mark.parametrize("state, text", [
    (dict(others=(0, 20_000)), "永续比现货多 20000 MINA"),  # A hedge that was bought twice.
    (dict(others=(-37_000, 0)), "永续比现货少 37000 MINA"),  # A sale that nobody knows of.
    (dict(others=(SOLD, 0)), "永续比现货多 150000 MINA"),
    (dict(others=(0, -SOLD), interest=900), "永续比现货少 150900 MINA"),
    (dict(others=(-900, 0)), "永续比现货少 900 MINA"),  # Like interest, but there is no bill.
    (dict(others=(SOLD + 130, -SOLD)), "永续比现货多 130 MINA"),
])
async def test_an_account_with_one_leg_more_is_refused(monkeypatch, state, text, lost):
    monkeypatch.setattr(risk_module, "LOOK_AGAIN_SEC", 0)
    t = task(**state, hedged=SOLD)
    before = t.baseline_spot, t.baseline_perp
    with pytest.raises(ValueError, match=text):
        await (RISK.check_lost_entry(t, lost) if lost else RISK.check_settled(t))
    assert (t.baseline_spot, t.baseline_perp) == before


@pytest.mark.asyncio
async def test_who_bought_a_missing_hedge_is_settled_before_the_base_is_moved():
    """Otherwise the hedge would be a part of the base, still missing, and be bought again."""
    t = task(others=(0, MISSING))
    for check in (RISK.check_settled(t), RISK.check_lost_entry(t, D(1000))):
        with pytest.raises(ValueError, match="不一致"):
            await check
    assert t.baseline_perp == 0 and await RISK.count_outside_hedge(t)
    await RISK.check_settled(t)
    assert t.acc.confirmed_net_exposure_base == 0


@pytest.mark.asyncio
async def test_a_sale_during_the_look_at_the_account_calls_for_another_look():
    t = task(others=(0, MISSING))
    read = t.gw.get_net_position_base

    async def slow(symbol, kind):
        t.activity_version += 1
        return await read(symbol, kind)

    t.gw.get_net_position_base = slow
    with pytest.raises(StaleMarketDataError):
        await RISK.count_outside_hedge(t)
    assert not t.levelled_perp


@pytest.mark.asyncio
@pytest.mark.parametrize("bought, state, counted", [
    (MISSING, dict(), MISSING),
    (MISSING + 35, dict(interest=35), MISSING),
    (MISSING + 1000, dict(before=(-5000, 4000)), MISSING),
    (MISSING - 7000, dict(), MISSING - 7000),  # More was sold after the page had looked.
    (MISSING + 900, dict(interest=900), None),  # Here the account and the bills have to tell.
    (MISSING - 7000, dict(before=(0, 7000)), None),
    (MISSING + 5000, dict(), None),  # A sale that is not booked yet.
])
@pytest.mark.parametrize("leg", [LegType.PERP, LegType.SPOT])
async def test_a_purchase_on_the_page_counts_without_a_look_at_the_account(
        leg, bought, state, counted):
    t = task(**state)
    assert RISK.count_levelled(t, leg, bought) is (counted is not None)
    levelled = {LegType.SPOT: t.levelled_spot, LegType.PERP: t.levelled_perp}
    assert levelled.pop(leg) == (counted or 0) and not any(levelled.values())
    assert -t.acc.confirmed_net_exposure_base == MISSING - (counted or 0)
    if counted:
        t.held[InstrumentType.PERP if leg == LegType.PERP else InstrumentType.MARGIN] += bought
        await RISK.check_positions(t)


@pytest.mark.asyncio
@pytest.mark.parametrize("listed_in, proven", [(None, True), ("SWAP", False), ("MARGIN", True)])
async def test_a_lost_hedge_is_looked_for_among_the_perpetuals(listed_in, proven):
    asked = []

    async def get(path, *, params, **kwargs):
        asked.append(params["instType"])
        return [{"clOrdId": "lost"}] if params["instType"] == listed_in else []

    async def get_order(symbol, kind, *, client_order_id):
        asked.append(kind)
        raise OrderNotFoundError("Order does not exist", code="51603")

    gw = SimpleNamespace(http=SimpleNamespace(get=get), get_order=get_order)
    proof = await verify_missing_entry(gw, "MINA-USDT-SWAP", "lost", now_ms() - 120_000)
    assert bool(proof) is proven and {*asked} == {InstrumentType.PERP, "SWAP"}


def test_the_patrol_sells_nothing_while_a_task_is_about_to_buy_the_hedge(tmp_path):
    """Also between two runs, when no order is open and nobody seems to be at work."""
    app = server.create_app(
        venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.DEMO},
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        db_path=tmp_path / "state.sqlite")
    rt = app.state.runtimes[VenueId.OKX]
    t = new_task("MINA")
    trade(t, LegType.SPOT, "1500", "0.04", now_ms())
    t.runner, rt.market_snipe.tasks["ms1"] = None, t
    for order in t.orders.values():
        order.unknown = False

    async def cap():
        await rt.store.initialize()
        try:
            return await rt.position_manager._managed_cap_provider("MINA")
        finally:
            await rt.store.close()

    rt.market_snipe.keeper.waiting = lambda task: False
    asyncio.run(cap())  # Nobody hedges it. Then the patrol may act as before.
    rt.market_snipe.keeper.waiting = lambda task: True
    with pytest.raises(ValueError, match="正在自动补对冲"):
        asyncio.run(cap())
