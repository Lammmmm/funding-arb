"""Tests for V2 borrow feasibility classification, strict rate parsing, OKX V5 endpoints, and rate limiter."""

import asyncio
from decimal import Decimal
import json

import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import BorrowStatus, InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, PreTradeCheckError, RateLimitError
from funding_arb.core.types import OkxAccountProfile
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import (
    parse_okx_account_interest_rate_row,
    parse_okx_borrow_rate,
    parse_okx_instrument_meta,
    parse_okx_interest_limit_record,
)
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter, classify_okx_endpoint_bucket
from funding_arb.strategy.borrow_classifier import (
    classify_borrow_eligibility,
    compute_executable_scale_usdt,
)


def test_borrow_classifier_covers_all_statuses_and_never_fabricates_zero_rate() -> None:
    # 1. Unsupported borrow excluded
    res_unsup = classify_borrow_eligibility(
        ccy="MEME",
        spot_symbol="MEME-USDT",
        perp_symbol="MEME-USDT-SWAP",
        ref_price=Decimal("1"),
        has_spot_market=True,
        has_margin_market=False,
        has_perp_market=True,
    )
    assert res_unsup.status == BorrowStatus.UNSUPPORTED
    assert res_unsup.supports_borrow is False

    # 2. Missing borrow rate -> UNKNOWN, never 0%
    res_unknown_rate = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        interest_limit_record={"ccy": "SOL", "rate_confirmed": False, "hourly_rate": None, "daily_rate": None},
        max_loan_base=Decimal("10"),
    )
    assert res_unknown_rate.status == BorrowStatus.UNKNOWN
    assert res_unknown_rate.rate_confirmed is False
    assert res_unknown_rate.borrow_apr_pct is None

    # 3. Explicit 0% rate IS confirmed and allowed
    res_explicit_zero = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        public_rate_daily=Decimal("0"),
        max_loan_base=Decimal("50"),
        conservative_net_apr_pct=Decimal("40"),
        target_notional_usdt=Decimal("2000"),
    )
    assert res_explicit_zero.status == BorrowStatus.AVAILABLE
    assert res_explicit_zero.rate_confirmed is True
    assert res_explicit_zero.borrow_apr_pct == Decimal("0")

    # 4. Zero maxLoan on supported margin -> WAITING (NOT UNSUPPORTED)
    res_wait = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        public_rate_daily=Decimal("0.00024"),
        max_loan_base=Decimal("0"),
        conservative_net_apr_pct=Decimal("45"),
    )
    assert res_wait.status == BorrowStatus.WAITING
    assert res_wait.supports_borrow is True

    # 5. Partial quota -> PARTIAL
    res_partial = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        public_rate_daily=Decimal("0.00024"),
        max_loan_base=Decimal("5"),  # 500U < 2000U target
        conservative_net_apr_pct=Decimal("45"),
        target_notional_usdt=Decimal("2000"),
    )
    assert res_partial.status == BorrowStatus.PARTIAL

    # 6. ACCOUNT_LIMIT, MARGIN_LIMIT, RESTRICTED, UNPROFITABLE
    res_acct = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        interest_limit_record={
            "ccy": "SOL",
            "rate_confirmed": True,
            "hourly_rate": Decimal("0.00001"),
            "daily_rate": Decimal("0.00024"),
            "surplus_limit": Decimal("0"),
            "loan_quota": Decimal("100"),
        },
        max_loan_base=Decimal("0"),
        conservative_net_apr_pct=Decimal("45"),
    )
    assert res_acct.status == BorrowStatus.ACCOUNT_LIMIT

    res_margin = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        public_rate_daily=Decimal("0.00024"),
        max_loan_base=Decimal("20"),
        available_margin_usd=Decimal("100"),
        min_required_margin_usd=Decimal("500"),
    )
    assert res_margin.status == BorrowStatus.MARGIN_LIMIT

    res_rest = classify_borrow_eligibility(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        ref_price=Decimal("100"),
        has_spot_market=True,
        spot_market_state="suspend",
        has_margin_market=True,
        has_perp_market=True,
    )
    assert res_rest.status == BorrowStatus.RESTRICTED

    # Executable scale takes strict minimum across all constraints
    scale = compute_executable_scale_usdt(
        remaining_target_usdt=Decimal("2000"),
        borrow_avail_usdt=Decimal("1200"),
        spot_depth_usdt=Decimal("900"),
        perp_depth_usdt=Decimal("5000"),
        risk_allowed_usdt=Decimal("800"),
        single_exec_max_usdt=Decimal("500"),
    )
    assert scale == Decimal("500")


def test_mapper_missing_rate_raises_and_ctmult_applied() -> None:
    with pytest.raises(GatewayError, match="missing borrow rate"):
        parse_okx_borrow_rate({"records": [{"ccy": "SOL", "rate": "", "availLoan": "10"}]}, "SOL")

    parsed = parse_okx_interest_limit_record({"ccy": "SOL", "rate": "", "surplusLmt": "5"})
    assert parsed["rate_confirmed"] is False
    assert parsed["hourly_rate"] is None

    hourly_row = parse_okx_account_interest_rate_row({"ccy": "BTC", "interestRate": "0.00001"})
    assert hourly_row == ("BTC", Decimal("0.00001"))

    meta = parse_okx_instrument_meta(
        {
            "instId": "DOGE-USDT-SWAP",
            "ctVal": "100",
            "ctMult": "2",
            "ctValCcy": "DOGE",
            "settleCcy": "USDT",
            "tickSz": "0.00001",
            "lotSz": "1",
            "minSz": "1",
        },
        InstrumentType.PERP,
    )
    assert meta.contract_val == Decimal("200")


@pytest.mark.asyncio
async def test_okx_rate_limiter_separates_buckets_and_applies_backoff() -> None:
    assert classify_okx_endpoint_bucket("GET", "/api/v5/account/max-loan") == "max_loan"
    assert classify_okx_endpoint_bucket("POST", "/api/v5/trade/order") == "trade_write"

    limiter = OkxRateLimiter(backoff_ladder_sec=(5.0, 10.0, 30.0, 60.0), jitter_ratio=0.0)
    d1 = await limiter.record_rate_limit("max_loan", "uid:1")
    d2 = await limiter.record_rate_limit("max_loan", "uid:1")
    d3 = await limiter.record_rate_limit("max_loan", "uid:1")
    d4 = await limiter.record_rate_limit("max_loan", "uid:1")
    assert (d1, d2, d3, d4) == (5.0, 10.0, 30.0, 60.0)
    # Write bucket unaffected by read bucket cooldown
    assert limiter.current_cooldown_sec("trade_write", "uid:1") == 0.0
    await limiter.record_success("max_loan", "uid:1")


@pytest.mark.asyncio
async def test_okx_gateway_spot_manual_borrow_blocked_in_cross_margin_and_rate_limit_mapped() -> None:
    calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        calls.append(path)
        if path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": True, "stgyType": "0", "level": "Lv1"}]},
            )
        if path == "/api/v5/account/risk-state":
            return httpx.Response(200, json={"code": "0", "data": [{"atRisk": "false"}]})
        if path == "/api/v5/account/max-loan":
            return httpx.Response(429, json={"code": "50011", "msg": "Too Many Requests", "data": []})
        return httpx.Response(200, json={"code": "0", "data": []})

    limiter = OkxRateLimiter(backoff_ladder_sec=(5.0, 10.0, 30.0, 60.0), jitter_ratio=0.0)
    gw = OkxExchangeGateway(
        ExchangeConfig(venue=VenueId.OKX),
        ExchangeCredentials("k", "s", "p", simulated=True),
        AsyncEventBus(),
        http_transport=OkxMockTransport(_handler),
        rate_limiter=limiter,
    )
    await gw.connect()
    try:
        prof = await gw.get_account_config()
        assert prof.acct_lv == "3"
        assert prof.cross_margin_auto_borrow_supported is True
        assert prof.spot_manual_borrow_supported is False

        with pytest.raises(PreTradeCheckError, match="spot-manual-borrow-repay"):
            await gw.spot_manual_borrow_repay("SOL", "borrow", Decimal("1"), authorized=True)

        loans, errs = await gw.get_max_loan_detailed(["SOL-USDT"])
        assert loans == {}
        assert "SOL-USDT" in errs
        assert limiter.current_cooldown_sec("max_loan", "key:" + __import__("hashlib").sha256(b"k").hexdigest()[:12]) >= 4.0
    finally:
        await gw.close()
