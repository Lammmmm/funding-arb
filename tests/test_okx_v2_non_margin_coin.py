"""read_frame must not query MARGIN tiers / loan leverage for coins without a margin market.

OKX answers `public/position-tiers?instType=MARGIN&ccy=VVV` with 50049
"No information on the position tier. The current currency doesn't support margin trading",
which used to abort every positive-direction admission for spot-only coins.
"""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace

import pytest

from funding_arb.core.enums import ArbDirection, InstrumentType, VenueId
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import InstrumentMeta, OrderBookSnapshot, PriceLevel, now_ms
from funding_arb.risk.okx_v2 import read_frame


def _gateway(
    margin_markets: list[str], calls: list[tuple[str, dict]], *, collateral: bool = True
):
    ts = str(now_ms())

    async def get(path, params=None, auth=False):
        params = params or {}
        calls.append((path, dict(params)))
        p = path.removeprefix("/api/v5/")
        if p == "account/config":
            return [{"acctLv": "3", "posMode": "net_mode", "autoLoan": True}]
        if p == "account/balance":
            return [
                {
                    "uTime": ts, "adjEq": "1000", "imr": "0", "mmr": "0", "ordFroz": "0",
                    "availEq": "1000", "isoEq": "0",
                    "details": [
                        {"ccy": "USDT", "liab": "0", "cashBal": "1000", "availBal": "1000"}
                    ],
                }
            ]
        if p in {"account/positions", "trade/orders-pending", "trade/orders-algo-pending"}:
            return []
        if p == "market/index-tickers":
            px = "1" if params["instId"] == "USDT-USD" else "25"
            return [{"idxPx": px, "ts": ts}]
        if p == "public/instruments" and params["instType"] == "MARGIN":
            return [
                {"baseCcy": m, "quoteCcy": "USDT", "state": "live", "lever": "10"}
                for m in margin_markets
            ]
        if p == "public/instruments" and params["instType"] == "SWAP":
            return [
                {"ctType": "linear", "ctValCcy": "VVV", "state": "live",
                 "maxMktSz": "100000", "maxLmtSz": "100000"}
            ]
        if p == "public/instruments" and params["instType"] == "SPOT":
            return [{"state": "live", "maxMktSz": "1000000", "maxLmtSz": "100000"}]
        if p == "public/mark-price":
            return [{"markPx": "25", "ts": ts}]
        if p == "public/position-tiers" and params["instType"] == "MARGIN":
            raise GatewayError("OKX API error [50049]: doesn't support margin trading")
        if p == "public/position-tiers":
            return [
                {"tier": "1", "minSz": "0", "maxSz": "1000000", "mmr": "0.02",
                 "imr": "0.1", "maxLever": "10"}
            ]
        if p == "public/discount-rate-interest-free-quota":
            details = (
                [{"tier": "1", "minAmt": "0", "maxAmt": "", "discountRate": "0.5"}]
                if collateral
                else []
            )
            return [{"ccy": "VVV", "details": details}]
        if p == "account/leverage-info":
            if "ccy" in params:
                raise GatewayError("OKX API error [50049]: doesn't support margin trading")
            return [{"lever": "10"}]
        if p == "account/trade-fee":
            return [{"taker": "-0.001", "maker": "-0.0008"}]
        if p == "public/funding-rate":
            t = now_ms()
            return [
                {"instId": "VVV-USDT-SWAP", "fundingRate": "0.0001", "ts": ts,
                 "fundingTime": str(t + 3_600_000), "nextFundingTime": str(t + 3_600_000 + 28_800_000)}
            ]
        if p == "account/max-size":
            return [{"maxBuy": "100000", "maxSell": "100000"}]
        raise AssertionError(f"unexpected request {path} {params}")

    swap_meta = InstrumentMeta(
        venue=VenueId.OKX, symbol="VVV-USDT-SWAP", inst_type=InstrumentType.PERP,
        base_ccy="VVV", quote_ccy="USDT", tick_size=D("0.001"), lot_size=D("1"),
        min_size=D("1"), is_contract=True, contract_val=D("0.1"),
    )
    spot_meta = InstrumentMeta(
        venue=VenueId.OKX, symbol="VVV-USDT", inst_type=InstrumentType.SPOT,
        base_ccy="VVV", quote_ccy="USDT", tick_size=D("0.01"), lot_size=D("0.1"),
        min_size=D("0.1"),
    )

    async def get_instrument_meta(symbol, inst_type):
        return swap_meta if inst_type == InstrumentType.PERP else spot_meta

    async def get_orderbook(symbol, inst_type, depth=20):
        return OrderBookSnapshot(
            venue=VenueId.OKX, symbol=symbol,
            bids=(PriceLevel(D("24.9"), D("1000")),), asks=(PriceLevel(D("25.1"), D("1000")),),
        )

    return SimpleNamespace(
        http=SimpleNamespace(get=get),
        get_instrument_meta=get_instrument_meta,
        get_orderbook=get_orderbook,
    )


def test_positive_open_skips_margin_queries_for_non_margin_coin():
    calls: list[tuple[str, dict]] = []
    gw = _gateway(margin_markets=["BTC"], calls=calls, collateral=False)

    frame, _ = asyncio.run(read_frame(gw, "VVV", ArbDirection.POSITIVE, D(20)))

    assert not any(
        path.endswith("position-tiers") and params.get("instType") == "MARGIN"
        for path, params in calls
    )
    assert not any(
        path.endswith("leverage-info") and "ccy" in params for path, params in calls
    )
    coin = next(c for c in frame.coins if c.symbol == "VVV")
    assert coin.debt == 0
    assert coin.spot_lever == 1
    assert coin.margin_tiers[0].max_leverage == 1
    # No published discount tiers -> not collateral: worth nothing toward adjEq.
    assert coin.discounted(D("100")) == 0


def test_negative_direction_still_rejected_for_non_margin_coin():
    gw = _gateway(margin_markets=["BTC"], calls=[])
    with pytest.raises(ValueError, match="不支持借币"):
        asyncio.run(read_frame(gw, "VVV", ArbDirection.NEGATIVE, D(20)))
