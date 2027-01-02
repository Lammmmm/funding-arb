"""
Funding Rate Opportunity Scanner: evaluates net annualized APR for positive & negative arb
after deducting margin borrow interest and amortized round-trip fee costs.
"""

import asyncio
from collections.abc import Awaitable, Callable, Collection
from contextlib import suppress
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import TYPE_CHECKING

from funding_arb.core.enums import ArbDirection, BorrowStatus, InstrumentType, VenueId
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import (
    AccountFeeRates,
    BorrowQuotaDetail,
    BorrowRateSnapshot,
    ConservativeYieldBreakdown,
    FundingSnapshot,
    OkxAccountProfile,
    PremiumStats,
    SpotCollateralInfo,
    TickerPriceSnapshot,
    extract_base_ccy,
    format_spot_symbol,
    now_ms,
)
from funding_arb.strategy.borrow_classifier import (
    classify_borrow_eligibility,
    compute_executable_scale_usdt,
)
from funding_arb.strategy.funding_analysis import (
    analyze_funding_dynamics,
    compute_conservative_yield,
    compute_incremental_margin_ratio,
    summarize_funding_window,
)
from funding_arb.strategy.premium import fetch_premium_history, summarize_7d_premium

if TYPE_CHECKING:
    from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway


@dataclass(frozen=True, slots=True)
class OpportunityScore:
    symbol: str
    recommended_direction: ArbDirection
    gross_funding_apr_pct: Decimal
    borrow_cost_apr_pct: Decimal
    net_apr_pct: Decimal
    breakeven_days: Decimal | None


@dataclass(frozen=True, slots=True)
class MarketOpportunity:
    """Ranked market arbitrage opportunity combining funding rate, borrow cost, volume, and premium."""

    symbol: str
    base_ccy: str
    funding_rate: Decimal
    predicted_rate: Decimal | None
    interval_hours: Decimal
    volume_24h_usdt: Decimal
    score: OpportunityScore
    premium: PremiumStats | None = None
    borrow_available_base: Decimal | None = None
    borrow_available_usdt: Decimal | None = None
    borrow_quota_source: str = "none"
    # V2 extended fields (all optional for backwards compatibility)
    spot_symbol: str = ""
    supports_borrow: bool = False
    borrow_status: BorrowStatus = BorrowStatus.UNKNOWN
    borrow_status_reason: str = ""
    account_loan_quota: Decimal | None = None
    account_surplus_limit: Decimal | None = None
    account_used_limit: Decimal | None = None
    borrow_rate_confirmed: bool = True
    actual_borrow_apr_pct: Decimal | None = None
    instant_net_apr_pct: Decimal | None = None
    historical_net_apr_pct: Decimal | None = None
    conservative_net_apr_pct: Decimal | None = None
    capital_roe_pct: Decimal | None = None
    executable_scale_usdt: Decimal = Decimal("0")
    expected_daily_net_profit_usdt: Decimal = Decimal("0")
    last_borrow_check_ts_ms: int | None = None
    in_snipe_queue: bool = False
    zone: str = "executable"  # "executable" | "waiting_borrow" | "non_executable"
    risk_level: str = "normal"
    spot_collateral_eligible: bool | None = None
    spot_collateral_discount_rate: Decimal | None = None
    spot_collateral_reason: str = ""
    borrow_supported: bool | None = None
    borrow_availability_status: str = "unknown"
    collateral_tiers: tuple[tuple[Decimal, Decimal], ...] = ()

    @property
    def loan_room_usdt(self) -> Decimal | None:
        """What OKX still lends this account of the coin at most, whatever its pool holds."""
        price = self.premium.spot_price if self.premium else None
        if not price or self.account_loan_quota is None or self.account_used_limit is None:
            return None
        return max(Decimal("0"), self.account_loan_quota - self.account_used_limit) * price


async def _filter_scan_borrow(
    items: list[MarketOpportunity], *, reference_prices: dict[str, Decimal], auth_gateway,
    margin_pairs: set[str] | None,
    mode: str, min_borrow_usdt: Decimal | None,
    legacy_only_borrowable: bool, legacy_min_borrow: Decimal | None,
) -> list[MarketOpportunity]:
    """Keep structural borrow support separate from confirmed account availability.

    maxLoan is an account capacity, not a pure pool inventory measurement. Missing
    rows, API errors and public allowance quotas must never become a confirmed zero.
    """
    loans: dict[str, Decimal] = {}
    errors: dict[str, str] = {}
    supported_pairs = [format_spot_symbol(VenueId.OKX, item.base_ccy) for item in items
                       if margin_pairs is not None
                       and format_spot_symbol(VenueId.OKX, item.base_ccy) in margin_pairs]
    # Check candidates before Top N so a zero/available filter cannot miss later matches.
    if mode == "unsupported":
        supported_pairs = []
    if auth_gateway is not None and supported_pairs:
        detailed = getattr(auth_gateway, "get_max_loan_detailed", None)
        batch = getattr(auth_gateway, "get_max_borrowable_batch", None)
        try:
            if callable(detailed):
                loans, errors = await detailed(list(dict.fromkeys(supported_pairs)))
            elif callable(batch):
                loans = await batch(list(dict.fromkeys(supported_pairs)))
        except GatewayError as exc:
            errors = {pair: str(exc) for pair in supported_pairs}

    result: list[MarketOpportunity] = []
    for item in items:
        pair = format_spot_symbol(VenueId.OKX, item.base_ccy)
        supported = pair in margin_pairs if margin_pairs is not None else None
        qty = loans.get(pair) if supported is True and pair not in errors else None
        if qty is not None and (not qty.is_finite() or qty < 0):
            qty = None
        price = reference_prices.get(item.base_ccy)
        notional = (Decimal("0") if qty == 0 else qty * price
                    if qty is not None and price is not None and price > 0 else None)
        if supported is False:
            status, source = "unsupported", "unsupported"
            reason = "无有效 USDT 杠杆借币交易对，不支持借币；与库存为 0 不同"
        elif supported is None:
            status, source = "unknown", "unavailable"
            reason = "借币交易对目录未核实，无法判断是否支持借币"
        elif qty is None:
            status = "unknown"
            source = "unavailable" if auth_gateway is not None else "margin_supported_no_key"
            reason = "支持借币；实时可借额度未核实"
            if pair in errors:
                reason += "（查询失败或返回数据缺失）"
        elif qty == 0:
            status, source = "zero", "account_max_loan"
            reason = "支持借币，但账户当前可借额度为 0；可能受库存、保证金或账户限额影响"
        else:
            status, source = "available", "account_max_loan"
            reason = "支持借币，账户当前可借额度大于 0"
        matches = (
            mode == "all"
            or mode == "supported" and supported is True
            or mode == "unsupported" and supported is False
            or mode == "available" and status == "available" and notional is not None
                and (min_borrow_usdt is None or notional >= min_borrow_usdt)
            or mode == "zero" and status == "zero"
            or mode == "unknown" and status == "unknown"
        )
        if not matches:
            continue
        if item.score.recommended_direction == ArbDirection.NEGATIVE and (
            legacy_only_borrowable or legacy_min_borrow is not None
        ):
            if status != "available" or notional is None or (
                legacy_min_borrow is not None and notional < legacy_min_borrow
            ):
                continue
        result.append(replace(
            item, borrow_supported=supported, borrow_availability_status=status,
            borrow_status_reason=reason, borrow_available_base=qty,
            borrow_available_usdt=notional, borrow_quota_source=source,
            last_borrow_check_ts_ms=now_ms() if qty is not None else None,
        ))
    return result


def evaluate_funding_opportunity(
    funding: FundingSnapshot,
    base_borrow: BorrowRateSnapshot | None = None,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
) -> OpportunityScore:
    """
    Calculate net expected APR (%) for either Positive or Negative Funding Arbitrage.

    - If `funding_rate >= 0` -> Positive Arb (Long Spot + Short Perp): no coin borrow needed
      (assuming USDT collateral on hand).
    - If `funding_rate < 0`  -> Negative Arb (Borrow & Short Spot + Long Perp): must subtract
      base asset annualized borrow APR!
    """
    raw_apr = funding.annualized_apr_pct
    amortized_fee_apr = (round_trip_fee_bps / Decimal("100")) * (
        Decimal("365") / holding_days_assumption
    )

    if funding.funding_rate >= Decimal("0"):
        direction = ArbDirection.POSITIVE
        gross_apr = raw_apr
        borrow_apr = Decimal("0")
    else:
        direction = ArbDirection.NEGATIVE
        gross_apr = abs(raw_apr)
        borrow_apr = base_borrow.annualized_apr_pct if base_borrow is not None else Decimal("0")

    net_apr = gross_apr - borrow_apr - amortized_fee_apr
    daily_net_pct = (gross_apr - borrow_apr) / Decimal("365")
    round_trip_pct = round_trip_fee_bps / Decimal("100")
    breakeven_days = (
        round_trip_pct / daily_net_pct if daily_net_pct > Decimal("0") else None
    )

    return OpportunityScore(
        symbol=funding.symbol,
        recommended_direction=direction,
        gross_funding_apr_pct=gross_apr,
        borrow_cost_apr_pct=borrow_apr,
        net_apr_pct=net_apr,
        breakeven_days=breakeven_days,
    )


async def scan_funding_opportunities(
    gateway: "OkxExchangeGateway | BinanceExchangeGateway",
    *,
    venue: VenueId = VenueId.OKX,
    min_volume_24h_usdt: Decimal = Decimal("5000000"),
    direction_filter: str = "all",
    top_n: int | None = 15,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
    include_premium_history: bool = True,
    history_fetcher: Callable[
        [str, str, Decimal | None, Decimal | None], Awaitable[PremiumStats | None]
    ]
    | None = None,
    only_borrowable: bool = False,
    min_borrow_usdt: Decimal | None = None,
    check_borrow_availability: bool = False,
    auth_gateway: "OkxExchangeGateway | BinanceExchangeGateway | None" = None,
    positive_collateral: str = "all",
    borrow_filter: str | None = None,
    keep_symbols: Collection[str] = (),
) -> list[MarketOpportunity]:
    """Use top_n=None for the dashboard's full filtered universe before margin ranking.

    ``keep_symbols`` are exempt from the volume floor, but from no other filter.
    """

    if positive_collateral not in {"all", "eligible", "ineligible"}:
        raise ValueError("positive_collateral must be all, eligible, or ineligible")
    if venue != VenueId.OKX and positive_collateral != "all":
        raise ValueError("正套有效抵押筛选仅支持 OKX")
    if borrow_filter is not None and borrow_filter not in {
        "all", "supported", "available", "zero", "unsupported", "unknown",
    }:
        raise ValueError("Invalid borrow_filter")
    if venue != VenueId.OKX and borrow_filter not in (None, "all"):
        raise ValueError("能否借币筛选仅支持 OKX")

    eff_min_borrow = (
        min_borrow_usdt
        if (min_borrow_usdt is not None and min_borrow_usdt > Decimal("0"))
        else None
    )
    filter_borrow = bool(only_borrowable or eff_min_borrow is not None)
    modern_borrow = venue == VenueId.OKX and borrow_filter is not None
    need_borrow_check = bool(filter_borrow or check_borrow_availability or modern_borrow)

    async def _safe_spot_tickers() -> dict[str, TickerPriceSnapshot]:
        try:
            return await gateway.get_tickers(InstrumentType.SPOT)
        except GatewayError:
            return {}

    async def _safe_margin_markets() -> set[str] | None:
        if not need_borrow_check:
            return set()
        list_fn = getattr(gateway, "list_usdt_margin_markets", None)
        if not callable(list_fn):
            return None if modern_borrow else set()
        try:
            pairs = await list_fn()
            return None if modern_borrow and not pairs else pairs
        except GatewayError:
            return None if modern_borrow else set()

    async def _safe_borrow_rates() -> dict[str, BorrowRateSnapshot]:
        rate_gw = (
            auth_gateway
            if (need_borrow_check and auth_gateway is not None and venue == VenueId.OKX)
            else gateway
        )
        try:
            rates = await rate_gw.get_all_borrow_rates()
        except Exception:
            rates = {}
        if not rates and rate_gw is not gateway:
            with suppress(Exception):
                rates = await gateway.get_all_borrow_rates()
        return rates

    markets, swap_tickers, spot_tickers, borrow_rates, margin_pairs = await asyncio.gather(
        gateway.list_usdt_swap_markets(),
        gateway.get_tickers(InstrumentType.PERP),
        _safe_spot_tickers(),
        _safe_borrow_rates(),
        _safe_margin_markets(),
    )

    filtered_markets: list[tuple[str, str, Decimal]] = []
    for market in markets:
        symbol = str(market.get("instId") or "")
        if not symbol:
            continue
        swap_tick = swap_tickers.get(symbol)
        vol = swap_tick.volume_24h_usdt if swap_tick is not None else Decimal("0")
        if vol < min_volume_24h_usdt and symbol not in keep_symbols:
            continue
        base_ccy = str(market.get("ctValCcy") or extract_base_ccy(symbol)).upper()
        filtered_markets.append((symbol, base_ccy, vol))

    if not filtered_markets:
        return []

    funding_map = await gateway.get_all_funding_snapshots(
        symbols=[sym for sym, _, _ in filtered_markets]
    )

    dir_norm = direction_filter.lower().strip()
    collateral: dict[str, SpotCollateralInfo] = {}
    if venue == VenueId.OKX and dir_norm != "negative":
        assets = [
            base for symbol, base, _ in filtered_markets
            if symbol in funding_map and funding_map[symbol].funding_rate >= 0
        ]
        lookup = getattr(auth_gateway or gateway, "get_spot_collateral_info", None)
        if assets and callable(lookup):
            try:
                collateral = await lookup(assets)
            except GatewayError:
                pass  # Unknown data is displayed explicitly and cannot match either filter.
    pos_candidates: list[MarketOpportunity] = []
    neg_candidates: list[tuple[FundingSnapshot, str, Decimal, OpportunityScore]] = []

    for symbol, base_ccy, vol in filtered_markets:
        funding = funding_map.get(symbol)
        if funding is None:
            continue
        borrow = borrow_rates.get(base_ccy)
        score = evaluate_funding_opportunity(
            funding,
            borrow,
            round_trip_fee_bps=round_trip_fee_bps,
            holding_days_assumption=holding_days_assumption,
        )
        if dir_norm == "positive" and score.recommended_direction != ArbDirection.POSITIVE:
            continue
        if dir_norm == "negative" and score.recommended_direction != ArbDirection.NEGATIVE:
            continue

        if score.recommended_direction == ArbDirection.POSITIVE:
            info = collateral.get(base_ccy, SpotCollateralInfo())
            if (positive_collateral == "eligible" and info.eligible is not True
                    or positive_collateral == "ineligible" and info.eligible is not False):
                continue
            pos_candidates.append(
                MarketOpportunity(
                    symbol=symbol,
                    base_ccy=base_ccy,
                    funding_rate=funding.funding_rate,
                    predicted_rate=funding.predicted_rate,
                    interval_hours=funding.interval_hours,
                    volume_24h_usdt=vol,
                    score=score,
                    borrow_quota_source="not_needed" if need_borrow_check else "none",
                    spot_collateral_eligible=info.eligible,
                    spot_collateral_discount_rate=info.discount_rate,
                    spot_collateral_reason=info.reason,
                    collateral_tiers=info.discounts,
                )
            )
        else:
            neg_candidates.append((funding, base_ccy, vol, score))

    opportunities: list[MarketOpportunity] = list(pos_candidates)

    def _ref_price_for(base_ccy: str, perp_sym: str) -> Decimal:
        spot_sym = format_spot_symbol(venue, base_ccy)
        st = spot_tickers.get(spot_sym)
        if st is not None and st.ref_price is not None:
            return st.ref_price
        pt = swap_tickers.get(perp_sym)
        if pt is not None and pt.ref_price is not None:
            return pt.ref_price
        return Decimal("0")

    def _passes_borrow(avail_base: Decimal, avail_usdt: Decimal) -> bool:
        if not filter_borrow:
            return True
        if avail_base <= Decimal("0"):
            return False
        if eff_min_borrow is not None and avail_usdt < eff_min_borrow:
            return False
        return True

    if modern_borrow:
        opportunities.extend(
            MarketOpportunity(
                symbol=f.symbol, base_ccy=base, funding_rate=f.funding_rate,
                predicted_rate=f.predicted_rate, interval_hours=f.interval_hours,
                volume_24h_usdt=vol, score=score,
            ) for f, base, vol, score in neg_candidates
        )
        opportunities = await _filter_scan_borrow(
            opportunities,
            reference_prices={i.base_ccy: _ref_price_for(i.base_ccy, i.symbol) for i in opportunities},
            auth_gateway=auth_gateway,
            margin_pairs=margin_pairs, mode=borrow_filter, min_borrow_usdt=eff_min_borrow,
            legacy_only_borrowable=only_borrowable,
            legacy_min_borrow=eff_min_borrow if borrow_filter == "all" else None,
        )
    elif not need_borrow_check:
        for funding, base_ccy, vol, score in neg_candidates:
            opportunities.append(
                MarketOpportunity(
                    symbol=funding.symbol,
                    base_ccy=base_ccy,
                    funding_rate=funding.funding_rate,
                    predicted_rate=funding.predicted_rate,
                    interval_hours=funding.interval_hours,
                    volume_24h_usdt=vol,
                    score=score,
                )
            )
    elif neg_candidates:
        if venue == VenueId.BINANCE and auth_gateway is not None:
            with suppress(Exception):
                auth_rates = await auth_gateway.get_all_borrow_rates(
                    assets=[c[1] for c in neg_candidates]
                )
                if auth_rates:
                    borrow_rates.update(auth_rates)
                    neg_candidates = [
                        (
                            f,
                            bc,
                            v,
                            evaluate_funding_opportunity(
                                f,
                                borrow_rates.get(bc),
                                round_trip_fee_bps=round_trip_fee_bps,
                                holding_days_assumption=holding_days_assumption,
                            ),
                        )
                        for f, bc, v, _ in neg_candidates
                    ]

        neg_candidates.sort(key=lambda c: c[3].net_apr_pct, reverse=True)
        margin_neg: list[tuple[FundingSnapshot, str, Decimal, OpportunityScore, str]] = []

        for funding, base_ccy, vol, score in neg_candidates:
            spot_sym = format_spot_symbol(venue, base_ccy)
            if spot_sym not in margin_pairs:
                if not filter_borrow:
                    opportunities.append(
                        MarketOpportunity(
                            symbol=funding.symbol,
                            base_ccy=base_ccy,
                            funding_rate=funding.funding_rate,
                            predicted_rate=funding.predicted_rate,
                            interval_hours=funding.interval_hours,
                            volume_24h_usdt=vol,
                            score=score,
                            borrow_available_base=Decimal("0"),
                            borrow_available_usdt=Decimal("0"),
                            borrow_quota_source="unsupported",
                        )
                    )
                continue
            margin_neg.append((funding, base_ccy, vol, score, spot_sym))

        if venue == VenueId.OKX and auth_gateway is not None and margin_neg:
            limit = top_n or len(neg_candidates)
            max_check = max(limit * 6, 80) if filter_borrow else max(limit * 2, 30)
            candidates_to_check = margin_neg[:max_check]
            passed_neg: list[MarketOpportunity] = []
            max_loans: dict[str, Decimal] = {}
            get_batch_fn = getattr(auth_gateway, "get_max_borrowable_batch", None)

            if callable(get_batch_fn):
                for wave_start in range(0, len(candidates_to_check), 15):
                    wave = candidates_to_check[wave_start : wave_start + 15]
                    with suppress(Exception):
                        wave_loans = await get_batch_fn([row[4] for row in wave])
                        max_loans.update(wave_loans)
                    for funding, base_ccy, vol, score, spot_sym in wave:
                        avail_base = max_loans.get(spot_sym, Decimal("0"))
                        avail_usdt = avail_base * _ref_price_for(base_ccy, funding.symbol)
                        if _passes_borrow(avail_base, avail_usdt):
                            passed_neg.append(
                                MarketOpportunity(
                                    symbol=funding.symbol,
                                    base_ccy=base_ccy,
                                    funding_rate=funding.funding_rate,
                                    predicted_rate=funding.predicted_rate,
                                    interval_hours=funding.interval_hours,
                                    volume_24h_usdt=vol,
                                    score=score,
                                    borrow_available_base=avail_base,
                                    borrow_available_usdt=avail_usdt,
                                    borrow_quota_source="account_max_loan",
                                )
                            )
                    if filter_borrow and len(passed_neg) >= limit:
                        break
                opportunities.extend(passed_neg)
            if not filter_borrow and len(margin_neg) > max_check:
                for funding, base_ccy, vol, score, _ in margin_neg[max_check:]:
                    opportunities.append(
                        MarketOpportunity(
                            symbol=funding.symbol,
                            base_ccy=base_ccy,
                            funding_rate=funding.funding_rate,
                            predicted_rate=funding.predicted_rate,
                            interval_hours=funding.interval_hours,
                            volume_24h_usdt=vol,
                            score=score,
                            borrow_quota_source="margin_supported",
                        )
                    )
        elif venue == VenueId.OKX:
            for funding, base_ccy, vol, score, _ in margin_neg:
                br = borrow_rates.get(base_ccy)
                if br is None or br.max_borrowable <= Decimal("0"):
                    avail_base = Decimal("0")
                    avail_usdt = Decimal("0")
                    src = "unsupported"
                else:
                    avail_base = br.max_borrowable
                    avail_usdt = avail_base * _ref_price_for(base_ccy, funding.symbol)
                    src = "public_quota"
                if _passes_borrow(avail_base, avail_usdt):
                    opportunities.append(
                        MarketOpportunity(
                            symbol=funding.symbol,
                            base_ccy=base_ccy,
                            funding_rate=funding.funding_rate,
                            predicted_rate=funding.predicted_rate,
                            interval_hours=funding.interval_hours,
                            volume_24h_usdt=vol,
                            score=score,
                            borrow_available_base=avail_base,
                            borrow_available_usdt=avail_usdt,
                            borrow_quota_source=src,
                        )
                    )
        elif venue == VenueId.BINANCE and auth_gateway is not None:
            inv_map: dict[str, Decimal] = {}
            borrowable_set: set[str] | None = None
            get_inv_fn = getattr(auth_gateway, "get_margin_borrow_inventory", None)
            if callable(get_inv_fn):
                with suppress(Exception):
                    inv_map, borrowable_set = await get_inv_fn()
            for funding, base_ccy, vol, score, _ in margin_neg:
                if not inv_map and borrowable_set is None:
                    # Testnet / fallback without SAPI inventory: keep margin-eligible symbols clearly labeled
                    opportunities.append(
                        MarketOpportunity(
                            symbol=funding.symbol,
                            base_ccy=base_ccy,
                            funding_rate=funding.funding_rate,
                            predicted_rate=funding.predicted_rate,
                            interval_hours=funding.interval_hours,
                            volume_24h_usdt=vol,
                            score=score,
                            borrow_quota_source="margin_supported_no_key",
                        )
                    )
                    continue
                if borrowable_set is not None and base_ccy not in borrowable_set:
                    avail_base = Decimal("0")
                    avail_usdt = Decimal("0")
                    src = "unsupported"
                else:
                    avail_base = inv_map.get(base_ccy, Decimal("0"))
                    avail_usdt = avail_base * _ref_price_for(base_ccy, funding.symbol)
                    src = "platform_inventory"
                if _passes_borrow(avail_base, avail_usdt):
                    opportunities.append(
                        MarketOpportunity(
                            symbol=funding.symbol,
                            base_ccy=base_ccy,
                            funding_rate=funding.funding_rate,
                            predicted_rate=funding.predicted_rate,
                            interval_hours=funding.interval_hours,
                            volume_24h_usdt=vol,
                            score=score,
                            borrow_available_base=avail_base,
                            borrow_available_usdt=avail_usdt,
                            borrow_quota_source=src,
                        )
                    )
        else:
            # Binance without live SAPI credentials: futures-only/non-margin coins excluded above;
            # keep margin-allowed pairs and mark pool check as requiring live key.
            for funding, base_ccy, vol, score, _ in margin_neg:
                opportunities.append(
                    MarketOpportunity(
                        symbol=funding.symbol,
                        base_ccy=base_ccy,
                        funding_rate=funding.funding_rate,
                        predicted_rate=funding.predicted_rate,
                        interval_hours=funding.interval_hours,
                        volume_24h_usdt=vol,
                        score=score,
                        borrow_quota_source="margin_supported_no_key",
                    )
                )

    opportunities.sort(key=lambda item: item.score.net_apr_pct, reverse=True)
    top_items = opportunities[:top_n]
    if not top_items:
        return []

    sem = asyncio.Semaphore(4)
    pace_needed = len(top_items) > 15

    async def _enrich(idx: int, item: MarketOpportunity) -> MarketOpportunity:
        spot_symbol = format_spot_symbol(venue, item.base_ccy)
        spot_tick = spot_tickers.get(spot_symbol)
        swap_tick = swap_tickers.get(item.symbol)
        spot_price = spot_tick.ref_price if spot_tick is not None else None
        perp_price = swap_tick.ref_price if swap_tick is not None else None

        stats: PremiumStats | None = None
        if include_premium_history and spot_symbol in spot_tickers:
            async with sem:
                if pace_needed and idx > 0:
                    await asyncio.sleep(0.05)
                if history_fetcher is not None:
                    with suppress(GatewayError):
                        stats = await history_fetcher(
                            spot_symbol, item.symbol, spot_price, perp_price
                        )
                else:
                    with suppress(GatewayError):
                        series = await fetch_premium_history(
                            gateway,
                            spot_symbol=spot_symbol,
                            perp_symbol=item.symbol,
                            window="7d",
                            spot_price=spot_price,
                            perp_price=perp_price,
                        )
                        stats = summarize_7d_premium(
                            series.points,
                            spot_price=spot_price,
                            perp_price=perp_price,
                        )

        if stats is None and (spot_price is not None or perp_price is not None):
            stats = summarize_7d_premium(
                (),
                spot_price=spot_price,
                perp_price=perp_price,
            )

        rate = borrow_rates.get(item.base_ccy)
        return replace(
            item, premium=stats,
            account_loan_quota=rate.loan_quota if rate else None,
            account_used_limit=rate.used_limit if rate else None,
            borrow_rate_confirmed=(item.score.recommended_direction == ArbDirection.POSITIVE
                                   or (rate is not None and rate.rate_confirmed)),
        )

    return list(
        await asyncio.gather(*(_enrich(idx, item) for idx, item in enumerate(top_items)))
    )


async def scan_okx_funding_opportunities(
    gateway: "OkxExchangeGateway",
    *,
    min_volume_24h_usdt: Decimal = Decimal("5000000"),
    direction_filter: str = "all",
    top_n: int = 15,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
    include_premium_history: bool = True,
    history_fetcher: Callable[
        [str, str, Decimal | None, Decimal | None], Awaitable[PremiumStats | None]
    ]
    | None = None,
    only_borrowable: bool = False,
    min_borrow_usdt: Decimal | None = None,
    check_borrow_availability: bool = False,
    auth_gateway: "OkxExchangeGateway | None" = None,
) -> list[MarketOpportunity]:
    """Backwards-compatible OKX wrapper around `scan_funding_opportunities`."""
    return await scan_funding_opportunities(
        gateway,
        venue=VenueId.OKX,
        min_volume_24h_usdt=min_volume_24h_usdt,
        direction_filter=direction_filter,
        top_n=top_n,
        round_trip_fee_bps=round_trip_fee_bps,
        holding_days_assumption=holding_days_assumption,
        include_premium_history=include_premium_history,
        history_fetcher=history_fetcher,
        only_borrowable=only_borrowable,
        min_borrow_usdt=min_borrow_usdt,
        check_borrow_availability=check_borrow_availability,
        auth_gateway=auth_gateway,
    )


def _fmt_signed_pct(val: Decimal | None) -> str:
    if val is None:
        return "N/A"
    return f"{val:+.2f}%"


def _fmt_borrow_avail(item: MarketOpportunity) -> str:
    src = item.borrow_quota_source
    if src == "not_needed" or item.score.recommended_direction == ArbDirection.POSITIVE:
        return "--"
    if src == "unsupported":
        return "NO_MGN"
    if src == "margin_supported_no_key":
        return "MARGIN"
    if item.borrow_available_usdt is not None:
        return f"{item.borrow_available_usdt:.0f}"
    return "N/A"


def format_opportunities_table(items: list[MarketOpportunity]) -> str:
    """Format ranked `MarketOpportunity` entries into a readable fixed-width CLI table."""
    if not items:
        return "No matching funding rate arbitrage opportunities found."

    show_borrow = any(item.borrow_quota_source != "none" for item in items)
    borrow_hdr = f" | {'Borrow(U)':>9}" if show_borrow else ""
    header = (
        f"{'Rank':<4} | {'Symbol':<18} | {'Dir':<8} | {'Rate(%)':>9} | {'Int':>4} | "
        f"{'Prem%':>8} | {'24hAvg%':>8} | {'7dAvg%':>8} | "
        f"{'GrossAPR%':>9} | {'BorrowAPR%':>10}{borrow_hdr} | {'NetAPR%':>9} | {'BE(d)':>6} | {'24hVol(M)':>10}"
    )
    sep = "-" * len(header)
    lines = [sep, header, sep]

    for idx, item in enumerate(items, start=1):
        rate_pct = item.funding_rate * Decimal("100")
        vol_m = item.volume_24h_usdt / Decimal("1000000")
        be_str = (
            f"{item.score.breakeven_days:.1f}"
            if item.score.breakeven_days is not None
            else "N/A"
        )
        prem = item.premium
        prem_str = _fmt_signed_pct(prem.current_premium_pct if prem is not None else None)
        avg24_str = _fmt_signed_pct(prem.avg_24h_pct if prem is not None else None)
        avg7d_str = _fmt_signed_pct(prem.avg_7d_pct if prem is not None else None)
        borrow_col = f" | {_fmt_borrow_avail(item):>9}" if show_borrow else ""
        lines.append(
            f"{idx:<4} | {item.symbol:<18} | {item.score.recommended_direction.value:<8} | "
            f"{rate_pct:>9.4f} | {item.interval_hours:>3.0f}h | "
            f"{prem_str:>8} | {avg24_str:>8} | {avg7d_str:>8} | "
            f"{item.score.gross_funding_apr_pct:>9.2f} | {item.score.borrow_cost_apr_pct:>10.2f}{borrow_col} | "
            f"{item.score.net_apr_pct:>9.2f} | {be_str:>6} | {vol_m:>10.2f}"
        )
    lines.append(sep)
    return "\n".join(lines)


async def scan_v2_okx_opportunities(
    market_gateway: "OkxExchangeGateway",
    *,
    auth_gateway: "OkxExchangeGateway | None" = None,
    min_volume_24h_usdt: Decimal = Decimal("5000000"),
    direction_filter: str = "all",
    top_n: int = 30,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
    persistence_discount: Decimal = Decimal("0.7"),
    min_conservative_apr_pct: Decimal = Decimal("30"),
    min_history_coverage_hours: Decimal = Decimal("24"),
    min_24h_consistency_pct: Decimal = Decimal("80"),
    max_borrow_apr_enabled: bool = False,
    max_borrow_apr_pct: Decimal = Decimal("80"),
    fee_rates: AccountFeeRates | None = None,
    planned_perp_leverage: Decimal = Decimal("3"),
    planned_margin_leverage: Decimal = Decimal("3"),
    target_notional_usdt: Decimal = Decimal("2000"),
    single_exec_max_usdt: Decimal = Decimal("500"),
    risk_allowed_usdt: Decimal | None = None,
    available_margin_usd: Decimal | None = None,
    min_required_margin_usd: Decimal | None = None,
    snipe_active_ccys: set[str] | None = None,
    include_premium_history: bool = True,
    history_fetcher: Callable[
        [str, str, Decimal | None, Decimal | None], Awaitable[PremiumStats | None]
    ]
    | None = None,
) -> dict[str, object]:
    """
    V2 OKX Three-Zone Opportunity Scanner:
    1. Evaluates borrow feasibility (`BorrowStatus`) BEFORE yield ranking.
    2. Distinguishes `WAITING` (supported, maxLoan == 0), `UNSUPPORTED`, `UNKNOWN` (missing rate/API error).
    3. Ranks `executable` items by conservative daily net profit (`expected_daily_net_profit_usdt`) DESC.
    4. Partitions into `executable`, `waiting_borrow`, and `non_executable`.
    """
    checked_ts = now_ms()
    snipe_set = {c.upper() for c in (snipe_active_ccys or set())}

    async def _safe_spot_markets() -> dict[str, str]:
        fn = getattr(market_gateway, "list_usdt_spot_markets", None)
        if callable(fn):
            with suppress(GatewayError):
                return await fn()
        return {}

    async def _safe_margin_markets() -> set[str]:
        fn = getattr(market_gateway, "list_usdt_margin_markets", None)
        if callable(fn):
            with suppress(GatewayError):
                return await fn()
        return set()

    async def _safe_spot_tickers() -> dict[str, TickerPriceSnapshot]:
        with suppress(GatewayError):
            return await market_gateway.get_tickers(InstrumentType.SPOT)
        return {}

    async def _safe_pub_rates() -> dict[str, BorrowRateSnapshot]:
        with suppress(Exception):
            return await market_gateway.get_all_borrow_rates()
        return {}

    async def _safe_account_profile() -> OkxAccountProfile | None:
        if auth_gateway is None:
            return None
        fn = getattr(auth_gateway, "get_account_config", None)
        if callable(fn):
            with suppress(Exception):
                return await fn()
        return None

    async def _safe_interest_limits() -> dict[str, dict]:
        if auth_gateway is None:
            return {}
        fn = getattr(auth_gateway, "get_account_interest_limits", None)
        if callable(fn):
            with suppress(Exception):
                return await fn()
        return {}

    async def _safe_fee_rates() -> AccountFeeRates | None:
        if fee_rates is not None:
            return fee_rates
        if auth_gateway is None:
            return None
        fn = getattr(auth_gateway, "get_account_trade_fee_rates", None)
        if callable(fn):
            with suppress(Exception):
                return await fn()
        return None

    (
        markets,
        swap_tickers,
        spot_tickers,
        spot_states,
        margin_pairs,
        pub_rates,
        profile,
        interest_limits,
        eff_fee_rates,
    ) = await asyncio.gather(
        market_gateway.list_usdt_swap_markets(),
        gateway_tickers := market_gateway.get_tickers(InstrumentType.PERP),
        _safe_spot_tickers(),
        _safe_spot_markets(),
        _safe_margin_markets(),
        _safe_pub_rates(),
        _safe_account_profile(),
        _safe_interest_limits(),
        _safe_fee_rates(),
    )
    _ = gateway_tickers

    filtered: list[tuple[str, str, Decimal]] = []
    for market in markets:
        sym = str(market.get("instId") or "")
        if not sym:
            continue
        tick = swap_tickers.get(sym)
        vol = tick.volume_24h_usdt if tick is not None else Decimal("0")
        if vol < min_volume_24h_usdt:
            continue
        base_ccy = str(market.get("ctValCcy") or extract_base_ccy(sym)).upper()
        filtered.append((sym, base_ccy, vol))

    if not filtered:
        return {
            "executable": [],
            "waiting_borrow": [],
            "non_executable": [],
            "all_items": [],
            "checked_ts_ms": checked_ts,
            "account_profile": profile,
        }

    funding_map = await market_gateway.get_all_funding_snapshots(
        symbols=[sym for sym, _, _ in filtered]
    )

    dir_norm = direction_filter.strip().lower()
    neg_spot_symbols: list[str] = []
    prelim: list[tuple[FundingSnapshot, str, Decimal]] = []
    for sym, base_ccy, vol in filtered:
        f = funding_map.get(sym)
        if f is None:
            continue
        rec_dir = ArbDirection.POSITIVE if f.funding_rate >= Decimal("0") else ArbDirection.NEGATIVE
        if dir_norm == "positive" and rec_dir != ArbDirection.POSITIVE:
            continue
        if dir_norm == "negative" and rec_dir != ArbDirection.NEGATIVE:
            continue
        prelim.append((f, base_ccy, vol))
        if rec_dir == ArbDirection.NEGATIVE:
            spot_sym = format_spot_symbol(VenueId.OKX, base_ccy)
            if spot_sym in margin_pairs:
                neg_spot_symbols.append(spot_sym)

    loans_by_spot: dict[str, Decimal] = {}
    loan_errors_by_spot: dict[str, str] = {}
    if auth_gateway is not None and neg_spot_symbols:
        # Check highest-rate candidates first (bounded to avoid wasting API budget)
        neg_spot_symbols = list(dict.fromkeys(neg_spot_symbols))[: max(top_n * 3, 60)]
        detail_fn = getattr(auth_gateway, "get_max_loan_detailed", None)
        if callable(detail_fn):
            with suppress(Exception):
                loans_by_spot, loan_errors_by_spot = await detail_fn(neg_spot_symbols)
        else:
            batch_fn = getattr(auth_gateway, "get_max_borrowable_batch", None)
            if callable(batch_fn):
                with suppress(Exception):
                    loans_by_spot = await batch_fn(neg_spot_symbols)

    # Fetch 3d funding history for top negative/positive candidates to compute conservative yield
    prelim.sort(key=lambda row: abs(row[0].annualized_apr_pct), reverse=True)
    hist_candidates = [row[0].symbol for row in prelim[: max(top_n * 2, 30)]]
    history_map: dict[str, list] = {}
    sem_hist = asyncio.Semaphore(5)
    since_3d_ms = checked_ts - 3 * 24 * 3600 * 1000

    async def _load_hist(perp_sym: str) -> None:
        async with sem_hist:
            with suppress(Exception):
                history_map[perp_sym] = await market_gateway.get_funding_rate_history(
                    perp_sym, since_ts_ms=since_3d_ms, limit_per_page=100, max_pages=2
                )

    await asyncio.gather(*(_load_hist(sym) for sym in hist_candidates))

    if eff_fee_rates is not None:
        open_fee_bps = eff_fee_rates.spot_maker_bps + eff_fee_rates.swap_taker_bps
        close_fee_bps = open_fee_bps
        eff_round_trip_fee_bps = open_fee_bps + close_fee_bps
    else:
        eff_round_trip_fee_bps = round_trip_fee_bps
        open_fee_bps = round_trip_fee_bps / Decimal("2")
        close_fee_bps = round_trip_fee_bps - open_fee_bps

    items: list[MarketOpportunity] = []
    for funding, base_ccy, vol in prelim:
        spot_sym = format_spot_symbol(VenueId.OKX, base_ccy)
        spot_tick = spot_tickers.get(spot_sym)
        swap_tick = swap_tickers.get(funding.symbol)
        spot_px = spot_tick.ref_price if spot_tick is not None else None
        perp_px = swap_tick.ref_price if swap_tick is not None else None
        ref_px = spot_px or perp_px

        has_spot = (spot_sym in spot_states) or (spot_tick is not None)
        spot_state = spot_states.get(spot_sym, "live" if has_spot else "missing")
        has_margin = spot_sym in margin_pairs

        rec_dir = (
            ArbDirection.POSITIVE if funding.funding_rate >= Decimal("0") else ArbDirection.NEGATIVE
        )

        hist_pts = history_map.get(funding.symbol, [])
        dynamics = analyze_funding_dynamics(
            hist_pts,
            direction=rec_dir,
            min_coverage_hours=min_history_coverage_hours,
        )
        inc_mgn_ratio = compute_incremental_margin_ratio(
            rec_dir,
            perp_leverage=planned_perp_leverage,
            margin_leverage=planned_margin_leverage,
        )
        pub_br = pub_rates.get(base_ccy)
        limit_rec = interest_limits.get(base_ccy)

        if rec_dir == ArbDirection.POSITIVE:
            windows = [
                summarize_funding_window(
                    hist_pts,
                    window=w_lbl,
                    window_days=w_days,
                    direction=ArbDirection.POSITIVE,
                    borrow_apr_pct=Decimal("0"),
                    default_interval_hours=funding.interval_hours,
                    ref_ts_ms=checked_ts,
                )
                for w_lbl, w_days in (("1d", 1), ("3d", 3))
            ]
            w_1d = windows[0]
            yld = compute_conservative_yield(
                current_funding_rate=funding.funding_rate,
                interval_hours=funding.interval_hours,
                direction=ArbDirection.POSITIVE,
                borrow_apr_pct=Decimal("0"),
                borrow_rate_confirmed=True,
                windows=windows,
                open_fee_bps=open_fee_bps,
                close_fee_bps=close_fee_bps,
                holding_days_assumption=holding_days_assumption,
                persistence_discount=persistence_discount,
                incremental_margin_ratio=inc_mgn_ratio,
            )
            score = evaluate_funding_opportunity(
                funding,
                None,
                round_trip_fee_bps=eff_round_trip_fee_bps,
                holding_days_assumption=holding_days_assumption,
            )
            exec_scale = compute_executable_scale_usdt(
                remaining_target_usdt=target_notional_usdt,
                risk_allowed_usdt=risk_allowed_usdt,
                single_exec_max_usdt=single_exec_max_usdt,
            )
            if not has_spot or spot_state != "live":
                zone = "non_executable"
                b_status = BorrowStatus.UNSUPPORTED if not has_spot else BorrowStatus.RESTRICTED
                b_reason = "无有效现货交易对" if not has_spot else f"现货交易对状态 {spot_state}"
            elif min_history_coverage_hours > Decimal("0") and not dynamics.meets_min_coverage:
                zone = "non_executable"
                b_status = BorrowStatus.UNKNOWN
                b_reason = f"历史资金费覆盖 {dynamics.history_coverage_hours:.1f}h < {min_history_coverage_hours}h"
            elif (
                min_24h_consistency_pct > Decimal("0")
                and w_1d.settlement_count > 0
                and w_1d.consistency_pct < min_24h_consistency_pct
            ):
                zone = "non_executable"
                b_status = BorrowStatus.UNPROFITABLE
                b_reason = f"24h费率同向占比 {w_1d.consistency_pct:.1f}% < {min_24h_consistency_pct:.1f}%"
            elif (
                yld.conservative_net_apr_pct is not None
                and yld.conservative_net_apr_pct < min_conservative_apr_pct
            ):
                zone = "non_executable"
                b_status = BorrowStatus.UNPROFITABLE
                b_reason = f"保守净年化 {yld.conservative_net_apr_pct:.2f}% < 门槛 {min_conservative_apr_pct:.2f}%"
            else:
                zone = "executable"
                b_status = BorrowStatus.AVAILABLE
                b_reason = "正向套利无需借币"

            daily_net = (
                exec_scale * yld.conservative_daily_net_rate
                if yld.conservative_daily_net_rate is not None
                else Decimal("0")
            )
            items.append(
                MarketOpportunity(
                    symbol=funding.symbol,
                    base_ccy=base_ccy,
                    funding_rate=funding.funding_rate,
                    predicted_rate=funding.predicted_rate,
                    interval_hours=funding.interval_hours,
                    volume_24h_usdt=vol,
                    score=score,
                    borrow_available_base=None,
                    borrow_available_usdt=None,
                    borrow_quota_source="not_needed",
                    spot_symbol=spot_sym,
                    supports_borrow=False,
                    borrow_status=b_status,
                    borrow_status_reason=b_reason,
                    borrow_rate_confirmed=True,
                    actual_borrow_apr_pct=Decimal("0"),
                    instant_net_apr_pct=yld.instant_net_apr_pct,
                    historical_net_apr_pct=yld.historical_net_apr_pct,
                    conservative_net_apr_pct=yld.conservative_net_apr_pct,
                    capital_roe_pct=yld.capital_roe_pct,
                    executable_scale_usdt=exec_scale if zone == "executable" else Decimal("0"),
                    expected_daily_net_profit_usdt=daily_net if zone == "executable" else Decimal("0"),
                    last_borrow_check_ts_ms=checked_ts,
                    in_snipe_queue=base_ccy in snipe_set,
                    zone=zone,
                    risk_level="low" if zone == "executable" else "blocked",
                )
            )
            continue

        # Negative arbitrage: borrow classification first
        prelim_detail = classify_borrow_eligibility(
            ccy=base_ccy,
            spot_symbol=spot_sym,
            perp_symbol=funding.symbol,
            ref_price=ref_px,
            has_spot_market=has_spot,
            spot_market_state=spot_state,
            has_margin_market=has_margin,
            has_perp_market=True,
            account_profile=profile,
            interest_limit_record=limit_rec,
            public_rate_daily=pub_br.daily_rate if pub_br is not None else None,
            max_loan_base=loans_by_spot.get(spot_sym),
            max_loan_error=loan_errors_by_spot.get(spot_sym),
            available_margin_usd=available_margin_usd,
            min_required_margin_usd=min_required_margin_usd,
            conservative_net_apr_pct=None,
            min_conservative_apr_pct=min_conservative_apr_pct,
            target_notional_usdt=target_notional_usdt,
            checked_ts_ms=checked_ts,
        )
        eff_borrow_apr = prelim_detail.borrow_apr_pct
        windows = [
            summarize_funding_window(
                hist_pts,
                window=w_lbl,
                window_days=w_days,
                direction=ArbDirection.NEGATIVE,
                borrow_apr_pct=eff_borrow_apr if eff_borrow_apr is not None else Decimal("0"),
                default_interval_hours=funding.interval_hours,
                ref_ts_ms=checked_ts,
            )
            for w_lbl, w_days in (("1d", 1), ("3d", 3))
        ]
        w_1d = windows[0]
        yld = compute_conservative_yield(
            current_funding_rate=funding.funding_rate,
            interval_hours=funding.interval_hours,
            direction=ArbDirection.NEGATIVE,
            borrow_apr_pct=eff_borrow_apr,
            borrow_rate_confirmed=prelim_detail.rate_confirmed,
            windows=windows,
            open_fee_bps=open_fee_bps,
            close_fee_bps=close_fee_bps,
            holding_days_assumption=holding_days_assumption,
            persistence_discount=persistence_discount,
            incremental_margin_ratio=inc_mgn_ratio,
        )
        final_detail: BorrowQuotaDetail = classify_borrow_eligibility(
            ccy=base_ccy,
            spot_symbol=spot_sym,
            perp_symbol=funding.symbol,
            ref_price=ref_px,
            has_spot_market=has_spot,
            spot_market_state=spot_state,
            has_margin_market=has_margin,
            has_perp_market=True,
            account_profile=profile,
            interest_limit_record=limit_rec,
            public_rate_daily=pub_br.daily_rate if pub_br is not None else None,
            max_loan_base=loans_by_spot.get(spot_sym),
            max_loan_error=loan_errors_by_spot.get(spot_sym),
            available_margin_usd=available_margin_usd,
            min_required_margin_usd=min_required_margin_usd,
            conservative_net_apr_pct=yld.conservative_net_apr_pct,
            min_conservative_apr_pct=min_conservative_apr_pct,
            target_notional_usdt=target_notional_usdt,
            checked_ts_ms=checked_ts,
        )

        borrow_snap_for_score = (
            BorrowRateSnapshot(
                venue=VenueId.OKX,
                ccy=base_ccy,
                hourly_rate=final_detail.borrow_hourly_rate or Decimal("0"),
                max_borrowable=final_detail.max_borrowable_base or Decimal("0"),
                rate_confirmed=final_detail.rate_confirmed,
                source=final_detail.rate_source,
            )
            if final_detail.rate_confirmed
            else None
        )
        score = evaluate_funding_opportunity(
            funding,
            borrow_snap_for_score,
            round_trip_fee_bps=eff_round_trip_fee_bps,
            holding_days_assumption=holding_days_assumption,
        )

        # Enforce optional borrow APR cap, history coverage, and 24h consistency gates
        eff_status = final_detail.status
        eff_reason = final_detail.reason
        if (
            max_borrow_apr_enabled
            and final_detail.borrow_apr_pct is not None
            and final_detail.borrow_apr_pct > max_borrow_apr_pct
        ):
            eff_status = BorrowStatus.UNPROFITABLE
            eff_reason = f"借币年化 {final_detail.borrow_apr_pct:.2f}% > 启用上限 {max_borrow_apr_pct:.2f}%"
        elif (
            eff_status in {BorrowStatus.AVAILABLE, BorrowStatus.PARTIAL, BorrowStatus.WAITING}
            and min_history_coverage_hours > Decimal("0")
            and not dynamics.meets_min_coverage
        ):
            eff_status = BorrowStatus.UNKNOWN
            eff_reason = f"历史资金费覆盖 {dynamics.history_coverage_hours:.1f}h < {min_history_coverage_hours}h"
        elif (
            eff_status in {BorrowStatus.AVAILABLE, BorrowStatus.PARTIAL, BorrowStatus.WAITING}
            and min_24h_consistency_pct > Decimal("0")
            and w_1d.settlement_count > 0
            and w_1d.consistency_pct < min_24h_consistency_pct
        ):
            eff_status = BorrowStatus.UNPROFITABLE
            eff_reason = f"24h费率同向占比 {w_1d.consistency_pct:.1f}% < {min_24h_consistency_pct:.1f}%"

        if eff_status in {BorrowStatus.AVAILABLE, BorrowStatus.PARTIAL}:
            zone = "executable"
            exec_scale = compute_executable_scale_usdt(
                remaining_target_usdt=target_notional_usdt,
                borrow_avail_usdt=final_detail.max_borrowable_usdt,
                risk_allowed_usdt=risk_allowed_usdt,
                single_exec_max_usdt=single_exec_max_usdt,
            )
            daily_net = (
                exec_scale * yld.conservative_daily_net_rate
                if yld.conservative_daily_net_rate is not None
                else Decimal("0")
            )
            risk_level = "normal" if eff_status == BorrowStatus.AVAILABLE else "medium"
        elif eff_status in {BorrowStatus.WAITING, BorrowStatus.ACCOUNT_LIMIT, BorrowStatus.MARGIN_LIMIT}:
            zone = "waiting_borrow"
            exec_scale = Decimal("0")
            daily_net = Decimal("0")
            risk_level = "waiting"
        else:
            zone = "non_executable"
            exec_scale = Decimal("0")
            daily_net = Decimal("0")
            risk_level = "blocked"

        items.append(
            MarketOpportunity(
                symbol=funding.symbol,
                base_ccy=base_ccy,
                funding_rate=funding.funding_rate,
                predicted_rate=funding.predicted_rate,
                interval_hours=funding.interval_hours,
                volume_24h_usdt=vol,
                score=score,
                borrow_available_base=final_detail.max_borrowable_base,
                borrow_available_usdt=final_detail.max_borrowable_usdt,
                borrow_quota_source=final_detail.quota_source,
                spot_symbol=spot_sym,
                supports_borrow=final_detail.supports_borrow,
                borrow_status=eff_status,
                borrow_status_reason=eff_reason,
                account_loan_quota=final_detail.account_loan_quota,
                account_surplus_limit=final_detail.account_surplus_limit,
                account_used_limit=final_detail.account_used_limit,
                borrow_rate_confirmed=final_detail.rate_confirmed,
                actual_borrow_apr_pct=final_detail.borrow_apr_pct,
                instant_net_apr_pct=yld.instant_net_apr_pct,
                historical_net_apr_pct=yld.historical_net_apr_pct,
                conservative_net_apr_pct=yld.conservative_net_apr_pct,
                capital_roe_pct=yld.capital_roe_pct,
                executable_scale_usdt=exec_scale,
                expected_daily_net_profit_usdt=daily_net,
                last_borrow_check_ts_ms=checked_ts,
                in_snipe_queue=base_ccy in snipe_set,
                zone=zone,
                risk_level=risk_level,
            )
        )

    executable = [i for i in items if i.zone == "executable"]
    waiting_borrow = [i for i in items if i.zone == "waiting_borrow"]
    non_executable = [i for i in items if i.zone == "non_executable"]

    # Default ranking: actual executable expected daily net profit DESC, then conservative APR DESC
    executable.sort(
        key=lambda i: (
            i.expected_daily_net_profit_usdt,
            i.conservative_net_apr_pct if i.conservative_net_apr_pct is not None else Decimal("-9999"),
        ),
        reverse=True,
    )
    waiting_borrow.sort(
        key=lambda i: (
            i.conservative_net_apr_pct if i.conservative_net_apr_pct is not None else Decimal("-9999"),
            i.volume_24h_usdt,
        ),
        reverse=True,
    )
    non_executable.sort(key=lambda i: i.volume_24h_usdt, reverse=True)

    executable = executable[:top_n]
    waiting_borrow = waiting_borrow[:top_n]
    non_executable = non_executable[:top_n]

    # Enrich premium stats for visible items
    enrich_pool = executable + waiting_borrow
    if enrich_pool:
        sem_prem = asyncio.Semaphore(4)

        async def _enrich_item(item: MarketOpportunity) -> MarketOpportunity:
            spot_tick = spot_tickers.get(item.spot_symbol)
            swap_tick = swap_tickers.get(item.symbol)
            spot_px = spot_tick.ref_price if spot_tick is not None else None
            perp_px = swap_tick.ref_price if swap_tick is not None else None
            stats: PremiumStats | None = None
            if include_premium_history and item.spot_symbol in spot_tickers:
                async with sem_prem:
                    if history_fetcher is not None:
                        with suppress(GatewayError):
                            stats = await history_fetcher(
                                item.spot_symbol, item.symbol, spot_px, perp_px
                            )
                    else:
                        with suppress(GatewayError):
                            series = await fetch_premium_history(
                                market_gateway,
                                spot_symbol=item.spot_symbol,
                                perp_symbol=item.symbol,
                                window="7d",
                                spot_price=spot_px,
                                perp_price=perp_px,
                            )
                            stats = summarize_7d_premium(
                                series.points, spot_price=spot_px, perp_price=perp_px
                            )
            if stats is None and (spot_px is not None or perp_px is not None):
                stats = summarize_7d_premium((), spot_price=spot_px, perp_price=perp_px)
            return MarketOpportunity(
                symbol=item.symbol,
                base_ccy=item.base_ccy,
                funding_rate=item.funding_rate,
                predicted_rate=item.predicted_rate,
                interval_hours=item.interval_hours,
                volume_24h_usdt=item.volume_24h_usdt,
                score=item.score,
                premium=stats,
                borrow_available_base=item.borrow_available_base,
                borrow_available_usdt=item.borrow_available_usdt,
                borrow_quota_source=item.borrow_quota_source,
                spot_symbol=item.spot_symbol,
                supports_borrow=item.supports_borrow,
                borrow_status=item.borrow_status,
                borrow_status_reason=item.borrow_status_reason,
                account_loan_quota=item.account_loan_quota,
                account_surplus_limit=item.account_surplus_limit,
                account_used_limit=item.account_used_limit,
                borrow_rate_confirmed=item.borrow_rate_confirmed,
                actual_borrow_apr_pct=item.actual_borrow_apr_pct,
                instant_net_apr_pct=item.instant_net_apr_pct,
                historical_net_apr_pct=item.historical_net_apr_pct,
                conservative_net_apr_pct=item.conservative_net_apr_pct,
                capital_roe_pct=item.capital_roe_pct,
                executable_scale_usdt=item.executable_scale_usdt,
                expected_daily_net_profit_usdt=item.expected_daily_net_profit_usdt,
                last_borrow_check_ts_ms=item.last_borrow_check_ts_ms,
                in_snipe_queue=item.in_snipe_queue,
                zone=item.zone,
                risk_level=item.risk_level,
            )

        enriched = list(await asyncio.gather(*(_enrich_item(i) for i in enrich_pool)))
        n_exec = len(executable)
        executable = enriched[:n_exec]
        waiting_borrow = enriched[n_exec:]

    return {
        "executable": executable,
        "waiting_borrow": waiting_borrow,
        "non_executable": non_executable,
        "all_items": executable + waiting_borrow + non_executable,
        "checked_ts_ms": checked_ts,
        "account_profile": profile,
    }
