"""Renew an existing Maker without counting its proved frozen resources twice."""

import asyncio
from copy import deepcopy
from decimal import Decimal as D
from unittest.mock import AsyncMock

import pytest
from test_okx_v2_non_margin_coin import _gateway

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.okx_v2 import read_frame


def renewal_gateway(kind="MARGIN", *, total="20", filled="0", frozen="20", borrow_imr="50"):
    negative = kind != "SPOT"
    gw = _gateway(["VVV"] if negative else [], [])
    original = gw.http.get
    pending = {
        "instId": "VVV-USDT-SWAP" if kind == "SWAP" else "VVV-USDT",
        "instType": kind, "clOrdId": "mine", "ordId": "123",
        "side": "sell" if kind == "MARGIN" else "buy", "tdMode": "cross",
        "sz": total, "accFillSz": filled, "px": "25", "ordType": "post_only",
        "state": "partially_filled" if filled != "0" else "live", "reduceOnly": "" if kind == "SPOT" else "false",
    }
    settings = {"external": False, "missing_end": False, "change_id": False, "mm": "100",
                "missing_frozen": False, "borrow_imr": borrow_imr, "frozen": frozen,
                "cash_frozen": "500", "cash_available": "300", "price_end": None, "usd": "1"}
    order_reads = 0

    async def get(path, params=None, auth=False):
        nonlocal order_reads
        params = params or {}
        endpoint = path.removeprefix("/api/v5/")
        if endpoint == "market/index-tickers" and params.get("instId") == "USDT-USD":
            return [{"idxPx": settings["usd"], "ts": str(now_ms())}]
        if endpoint == "account/balance":
            cash = kind == "SPOT"
            imr = "0" if cash else "50"
            row = {
                "uTime": str(now_ms()), "adjEq": "10000", "availEq": "800" if cash else "60",
                "imr": imr, "mmr": "100", "mgnRatio": settings["mm"], "isoEq": "0",
                "ordFroz": "50" if kind == "SWAP" else "0",
                "borrowFroz": settings["borrow_imr"] if kind == "MARGIN" else "0",
                "details": [
                    {"ccy": "USDT", "cashBal": "800" if cash else "10000",
                     "eq": "800" if cash else "10000", "availBal": settings["cash_available"] if cash else "10000",
                     "liab": "0", "ordFrozen": settings["cash_frozen"] if cash else "0"},
                    {"ccy": "VVV", "cashBal": "0", "eq": "0", "liab": "0", "interest": "0",
                     "ordFrozen": settings["frozen"] if kind == "MARGIN" else "0",
                     "borrowFroz": settings["borrow_imr"] if kind == "MARGIN" else "0"},
                ],
            }
            if settings["missing_frozen"]:
                for detail in row["details"]:
                    detail.pop("ordFrozen", None)
                    detail.pop("borrowFroz", None)
            return [row]
        if endpoint == "trade/orders-pending":
            order_reads += 1
            if settings["missing_end"] and order_reads % 2 == 0:
                return []
            row = deepcopy(pending)
            if settings["change_id"] and order_reads % 2 == 0:
                row["ordId"] = "different-order"
            if settings["price_end"] is not None and order_reads % 2 == 0:
                row["px"] = settings["price_end"]
            return [row, {**row, "clOrdId": "external", "ordId": "456"}] if settings["external"] else [row]
        if endpoint == "public/position-tiers" and params.get("instType") == "MARGIN":
            return [{"tier": "1", "minSz": "0", "maxSz": "1000000", "mmr": "0.02", "imr": "0.1", "maxLever": "10"}]
        if endpoint == "account/leverage-info" and "ccy" in params:
            return [{"lever": "10"}]
        if endpoint == "account/interest-limits":
            return [{"records": [{"ccy": "VVV", "rate": "0.000001", "surplusLmt": "40" if kind == "SWAP" else "4"}]}]
        if endpoint == "account/max-size":
            if params["instId"].endswith("-SWAP"):
                return [{"maxBuy": "40" if kind == "SWAP" else "100000", "maxSell": "100000"}]
            return [{"maxBuy": "12", "maxSell": "1000" if kind == "SWAP" else "100"}]
        return await original(path, params, auth)

    gw.http.get = get
    gw.get_max_borrowable_batch = AsyncMock(return_value={"VVV-USDT": D("40") if kind == "SWAP" else D("4")})
    gw.list_usdt_margin_markets = AsyncMock(return_value={"VVV-USDT"})
    return gw, settings, pending


def run_frame(gw, direction, **kwargs):
    return read_frame(gw, "VVV", direction, D("20"), **kwargs)


@pytest.mark.parametrize("kind", ["SPOT", "MARGIN", "SWAP"])
def test_tight_resources_renew_real_ledger_without_losing_500u_reservation(kind):
    async def run():
        # SWAP size is contracts: 200 * 0.1 VVV * 25 USD = 500 USD.
        gw, _, _ = renewal_gateway(kind, total="200" if kind == "SWAP" else "20")
        direction = ArbDirection.POSITIVE if kind == "SPOT" else ArbDirection.NEGATIVE
        raw, _ = await run_frame(gw, direction)
        assert raw.issues
        f, _ = await run_frame(gw, direction, renewal_orders=(("mine", "123"),))
        assert not f.issues
        assert f.mm == raw.mm == D("100")
        assert f.equity == raw.equity and f.mmr == raw.mmr
        assert f.order_size_cap_usd == raw.order_size_cap_usd
        if kind == "SPOT":
            assert f.free_cash == D("800") and f.spot_max_size_usd == D("800")
            assert f.renewal_cash_credit_usd == D("500")
            assert f.renewal_borrow_credit_usd == f.renewal_imr_credit_usd == 0
        elif kind == "MARGIN":
            assert f.borrow_cap == f.borrow_surplus_usd == f.spot_max_size_usd == D("600")
            assert f.renewal_borrow_credit_usd == D("500")
            assert f.renewal_imr_credit_usd == D("50")
            assert f.imr == 0 and f.available == D("110")
        else:
            assert f.swap_max_size_usd == D("600")
            assert f.borrow_cap == raw.borrow_cap == D("1000")
            assert f.renewal_imr_credit_usd == D("50")
        ledger = RiskLedger()
        owner = "tight-maker"
        ledger.claim(owner, D("500"), ledger.snapshot()["revision"], now_ms(), now_ms(), symbol="VVV")
        try:
            result = await assess(
                gw, ledger, Simulation(symbol="VVV", direction=direction, amount_usdt=D("500")), D("20"),
                owner=owner, remaining_base=D("20"), slice_base=D("20"), allow_partial=True,
                renewal_orders=(("mine", "123"),), renewal_budget_usdt=D("500"),
            )
            assert result["approved_base"] == D("20")
            assert result["reserved_usdt"] == D("500")
            assert D(ledger.snapshot()["reserved_usd"]) == D("500")
        finally:
            ledger.unlock_executor(owner)
    asyncio.run(run())


def test_partial_fills_and_amends_only_restore_the_smaller_unfilled_reservation():
    async def run():
        gw, settings, _ = renewal_gateway(total="30", filled="10", frozen="100", borrow_imr="250")
        f, _ = await run_frame(gw, ArbDirection.NEGATIVE, renewal_orders=(("mine", "123"),))
        # Large aggregate freezes cannot turn 20 remaining VVV into the total 30 VVV.
        assert f.renewal_borrow_credit_usd == D("500")
        assert f.renewal_imr_credit_usd == D("50")
        gw, settings, _ = renewal_gateway("SPOT", total="30", filled="10")
        settings["price_end"] = "24"
        f, _ = await run_frame(gw, ArbDirection.POSITIVE, renewal_orders=(("mine", "123"),))
        assert f.renewal_cash_credit_usd == D("480")
    asyncio.run(run())


@pytest.mark.parametrize("mode", ["external", "missing_end", "change_id", "missing_frozen", "unowned"])
def test_unproved_or_foreign_reservations_never_inflate_capacity(mode):
    async def run():
        gw, settings, _ = renewal_gateway()
        if mode != "unowned":
            settings[mode] = True
        orders = (("other", "different"),) if mode == "unowned" else (("mine", "123"),)
        f, _ = await run_frame(gw, ArbDirection.NEGATIVE, renewal_orders=orders)
        assert f.renewal_borrow_credit_usd == f.renewal_imr_credit_usd == f.renewal_cash_credit_usd == 0
        assert f.borrow_cap == D("100") and f.imr == D("50") and f.available == D("60")
    asyncio.run(run())


def test_credit_is_bounded_by_actual_potential_borrow_margin_and_cash_freeze():
    async def run():
        gw, _, _ = renewal_gateway(borrow_imr="10")
        f, _ = await run_frame(gw, ArbDirection.NEGATIVE, renewal_orders=(("mine", "123"),))
        assert f.renewal_borrow_credit_usd == D("100")
        assert f.renewal_imr_credit_usd == D("10")
        gw, settings, _ = renewal_gateway("SPOT")
        settings["cash_frozen"] = "100"
        f, _ = await run_frame(gw, ArbDirection.POSITIVE, renewal_orders=(("mine", "123"),))
        assert f.renewal_cash_credit_usd == D("100")
        assert f.free_cash == D("400")
    asyncio.run(run())


def test_bad_mm_still_denies_renewal_despite_proved_freeze():
    async def run():
        gw, settings, _ = renewal_gateway()
        settings["mm"] = "4"
        ledger = RiskLedger()
        owner = "bad-mm"
        ledger.claim(owner, D("500"), ledger.snapshot()["revision"], now_ms(), now_ms(), symbol="VVV")
        with pytest.raises(AdmissionDenied, match="MM"):
            await assess(gw, ledger, Simulation(symbol="VVV", direction=ArbDirection.NEGATIVE, amount_usdt=D("500")),
                         D("20"), owner=owner, remaining_base=D("20"), slice_base=D("20"), allow_partial=True,
                         renewal_orders=(("mine", "123"),), renewal_budget_usdt=D("500"))
        assert D(ledger.snapshot()["reserved_usd"]) == D("500")
    asyncio.run(run())


def test_renewal_credit_requires_an_existing_owner_reservation():
    async def run():
        gw, _, _ = renewal_gateway()
        with pytest.raises(AdmissionDenied, match="已有预占"):
            await assess(gw, RiskLedger(), Simulation(symbol="VVV", direction=ArbDirection.NEGATIVE),
                         D("20"), owner="not-reserved", renewal_orders=(("mine", "123"),))
    asyncio.run(run())


@pytest.mark.parametrize("kind,credit", [("SPOT", "450"), ("MARGIN", "450")])
def test_reservations_keep_usdt_cash_and_usd_margin_units_separate(kind, credit):
    async def run():
        gw, settings, _ = renewal_gateway(kind)
        settings["usd"] = "0.9"
        f, usd = await run_frame(gw, ArbDirection.POSITIVE if kind == "SPOT" else ArbDirection.NEGATIVE,
                                renewal_orders=(("mine", "123"),))
        assert usd == D("0.9")
        if kind == "SPOT":
            assert f.renewal_cash_credit_usd == D(credit) and f.free_cash == D("720")
        else:
            assert f.renewal_borrow_credit_usd == D(credit)
            assert f.borrow_cap == D("540") and f.renewal_imr_credit_usd == D("45")
    asyncio.run(run())


@pytest.mark.parametrize("field,value", [("reduceOnly", "true"), ("side", "buy"), ("tdMode", "isolated"),
                                        ("ordType", "market"), ("state", "canceled")])
def test_only_live_opening_maker_reservations_are_reusable(field, value):
    async def run():
        gw, _, pending = renewal_gateway()
        pending[field] = value
        f, _ = await run_frame(gw, ArbDirection.NEGATIVE, renewal_orders=(("mine", "123"),))
        assert f.renewal_borrow_credit_usd == f.renewal_imr_credit_usd == 0
    asyncio.run(run())


def test_restored_frame_cannot_be_reused_as_fresh_admission_capacity():
    async def run():
        gw, _, _ = renewal_gateway()
        f, usd = await run_frame(gw, ArbDirection.NEGATIVE, renewal_orders=(("mine", "123"),))
        assert f.renewal_borrow_credit_usd == D("500")
        with pytest.raises(AdmissionDenied, match="仅适用于在线 Maker 续期"):
            await assess(gw, RiskLedger(), Simulation(symbol="VVV", direction=ArbDirection.NEGATIVE),
                         D("20"), owner="fresh", frame_snapshot=(f, usd))
    asyncio.run(run())


def test_other_symbols_consuming_usdt_cash_are_not_credited_to_this_maker():
    async def run():
        gw, settings, _ = renewal_gateway("SPOT")
        # Total frozen 1000 = our 500 + another symbol's 500, with only 800 cash.
        settings["cash_frozen"] = "1000"
        settings["cash_available"] = "0"
        f, _ = await run_frame(gw, ArbDirection.POSITIVE, renewal_orders=(("mine", "123"),))
        assert f.renewal_cash_credit_usd == D("300")
        assert f.free_cash == D("300")
        assert f.spot_max_size_usd == D("600")
    asyncio.run(run())
