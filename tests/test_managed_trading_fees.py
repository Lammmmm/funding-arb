"""The 24-hour trading fee of held coins comes from the account bills, not from local fills."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.core.enums import InstrumentType, LegType
from funding_arb.core.types import now_ms
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.server.closed_positions import BILLS_FRESH_MS, ClosedPositionService
from funding_arb.storage.bill_archive import BillArchive
from test_closed_positions import HOUR, T0, Ledger
from test_closed_positions import Gateway as BillGateway
from test_managed_income_paging import Gateway, service


def fill(leg, price, *, fee="0", fee_ccy="USDT"):
    perp = leg == LegType.PERP
    return "task", SimpleNamespace(
        symbol="BARD-USDT-SWAP" if perp else "BARD-USDT", leg_type=leg, fill_price=D(price),
        fill_qty_base=D("10"), fee=D(fee), fee_ccy=fee_ccy,
        inst_type=InstrumentType.PERP if perp else InstrumentType.SPOT)


def store(*fills):
    """The local store of ordinary tasks; the sniper keeps its fills elsewhere."""
    return SimpleNamespace(
        load_fills_since=AsyncMock(return_value=list(fills)),
        list_task_records=AsyncMock(return_value=[]),
        load_all_managed_orders=AsyncMock(return_value=[]))


async def portfolio(tmp_path, *ledgers, coins=("BARD",), synced=True, clock=now_ms):
    rows = sorted((r for led in ledgers for r in led.rows), key=lambda r: int(r["ts"]))
    rows = [{**r, "billId": str(10**18 + i)} for i, r in enumerate(rows)]
    source = SimpleNamespace(
        _gateway_lock=asyncio.Lock(), _get_gateway=AsyncMock(return_value=BillGateway(rows)))
    pf = service(Gateway([], coins=coins))
    pf.ledger = ClosedPositionService(
        source, BillArchive(tmp_path / "bills.sqlite3"), page_pause_sec=0, clock=clock)
    if synced:
        await pf.ledger.sync()
    return pf


def ago(hours):
    return now_ms() - T0 - int(hours * HOUR)


def traded(coin="BARD"):
    """One trade outside the window, then a sniped pair: 0.07 U on spot and 0.10 U on the perp."""
    led = Ledger(coin)
    led.perp(ago(25), 1, "0.1", fee="-5")
    led.spot(ago(2), "-1000", "0.1")
    led.perp(ago(2) + 1000, 100, "0.0999", fee="-0.1")
    return led


async def rows_of(pf, local):
    return await pf.get_managed_positions(
        position_manager=PositionRiskManager(), state_store=local)


@pytest.mark.asyncio
async def test_trades_missing_from_the_local_store_are_counted(tmp_path):
    pf = await portfolio(tmp_path, traded(), traded("CRO"), coins=("BARD", "CRO", "WLD"))
    # A local fill that is also in the bills must not be added on top.
    rows = await rows_of(pf, store(fill(LegType.PERP, "0.0999", fee="0.1")))

    assert {r["base_ccy"]: r["realized_trading_fee_usd"] for r in rows} == {
        "BARD": "0.1700", "CRO": "0.1700", "WLD": "0.0000"}


@pytest.mark.asyncio
async def test_coin_fees_use_the_trade_price_and_rebates_lower_the_cost(tmp_path):
    led = Ledger()
    led.perp(ago(30), 1, "0.1")
    led.spot(ago(3), "1000", "0.2")  # 0.7 coin x 0.2 U
    led.perp(ago(2), -100, "0.5", fee="0.04")
    led.funding(ago(1), "9", "0.5")
    led.interest(ago(1), "7")
    got = await (await portfolio(tmp_path, led)).fetch_realized_pnl_data(
        state_store=store(), managed_ccys={"BARD"}, spot_prices={"BARD": D("2")})

    assert got["realized_fees_by_ccy"] == {"BARD": D("0.10")}
    assert got["total_trading_cost_usd"] == D("0.10")
    assert got["note"] == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["not synced", "stale", "too short"])
async def test_a_record_that_cannot_answer_is_unknown_and_not_zero(tmp_path, why):
    led = traded()
    if why == "too short":
        led.rows = led.rows[1:]
    pf = await portfolio(tmp_path, led, synced=why != "not synced")
    if why == "stale":
        pf.ledger._clock = lambda: now_ms() + BILLS_FRESH_MS + 1000
    [row] = await rows_of(pf, store(fill(LegType.PERP, "0.0999", fee="0.1")))

    assert row["realized_trading_fee_usd"] is None
    assert row["estimated_net_exit_pnl_usd"] is None
    assert row["realized_funding_usd"] == "0.0000"
    assert "手续费未获取：账单尚未同步到最新" in row["data_completeness_note"]


@pytest.mark.asyncio
async def test_a_coin_fee_without_a_price_is_unknown(tmp_path):
    led, other = Ledger(), traded("CRO")
    led.spot(ago(2), "1000", "0.2")
    for row in led.rows:
        row["instId"] = "BARD-USDC"
    pf = await portfolio(tmp_path, led, other)
    got = await pf.fetch_realized_pnl_data(state_store=store(), managed_ccys={"BARD", "CRO"})

    assert got["realized_fees_by_ccy"] == {"BARD": None, "CRO": D("0.17")}
    assert got["total_trading_cost_usd"] is None
    assert got["note"] == "手续费缺少折算价：BARD"


@pytest.mark.asyncio
async def test_bills_are_read_again_only_after_new_ones_arrive(tmp_path, monkeypatch):
    led = Ledger()
    led.perp(ago(30), 1, "0.1")
    led.perp(ago(5), 1, "0.1", fee="-0.3")
    led.perp(ago(2), 1, "0.1", fee="-0.1")
    ledger = (await portfolio(tmp_path, led)).ledger
    reads = []
    read = ledger.archive.since
    monkeypatch.setattr(ledger.archive, "since", lambda *a: reads.append(a) or read(*a))
    day = now_ms() - 24 * HOUR

    assert await ledger.fees_since(day) == {"BARD": D("0.4")}
    await ledger.sync()  # nothing new
    # The window moves on without another read: the older trade has left it.
    assert await ledger.fees_since(day + 20 * HOUR) == {"BARD": D("0.1")}
    assert len(reads) == 1
    assert await ledger.fees_since(day - HOUR) == {"BARD": D("0.4")}  # further back needs one
    assert len(reads) == 2

    led.perp(ago(1), 1, "0.1", fee="-0.2")
    gateway = await ledger.portfolio._get_gateway()
    gateway.rows.append({**led.rows[-1], "billId": str(10**18 + 99)})
    await ledger.sync()
    assert await ledger.fees_since(day) == {"BARD": D("0.6")}
    assert len(reads) == 3


@pytest.mark.asyncio
async def test_entry_basis_still_comes_from_local_fills(tmp_path):
    """The exit signal reads this one, so it must not move with the fee source."""
    pf = await portfolio(tmp_path, traded())
    local = store(fill(LegType.SPOT, "0.11"), fill(LegType.PERP, "0.12"))
    got = await pf.fetch_realized_pnl_data(state_store=local, managed_ccys={"BARD"})

    assert got["entry_basis_by_ccy"] == {"BARD": (D("0.11"), D("0.12"))}


@pytest.mark.asyncio
async def test_without_a_bill_record_local_fills_are_used():
    pf = service(Gateway([], coins=("BARD",)))
    local = store(fill(LegType.SPOT, "0.2", fee="0.5", fee_ccy="BARD"),
                  fill(LegType.PERP, "0.2", fee="0.1"))
    got = await pf.fetch_realized_pnl_data(state_store=local, managed_ccys={"BARD"})

    assert got["realized_fees_by_ccy"] == {"BARD": D("0.20")}
