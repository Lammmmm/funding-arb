"""Borrow feasibility classifier & adaptive executable scale estimator for OKX negative arb."""

from decimal import Decimal

from funding_arb.core.enums import BorrowStatus
from funding_arb.core.types import BorrowQuotaDetail, OkxAccountProfile, now_ms

_ZERO = Decimal("0")


def classify_borrow_limit_source(
    *,
    max_loan_usdt: Decimal | None,
    available_margin_usd: Decimal | None,
    spot_leverage: Decimal | None,
    surplus_limit_usdt: Decimal | None = None,
) -> str:
    """Distinguish account-margin truncation from OKX pool liquidity or account borrow limits."""
    if surplus_limit_usdt is not None and (
        surplus_limit_usdt <= _ZERO
        or (max_loan_usdt is not None and max_loan_usdt >= surplus_limit_usdt * Decimal("0.95"))
    ):
        return "account_surplus_limit"
    if available_margin_usd is not None and spot_leverage is not None and spot_leverage > _ZERO:
        margin_cap = max(_ZERO, available_margin_usd) * spot_leverage
        if max_loan_usdt is not None and (
            (max_loan_usdt <= _ZERO and available_margin_usd <= _ZERO)
            or (
                margin_cap > _ZERO
                and max_loan_usdt >= margin_cap * Decimal("0.95")
                and (surplus_limit_usdt is None or max_loan_usdt < surplus_limit_usdt * Decimal("0.90"))
            )
        ):
            return "account_margin"
    if max_loan_usdt is not None:
        return "pool_liquidity"
    return "unknown"


def compute_executable_scale_usdt(
    *,
    remaining_target_usdt: Decimal | None = None,
    borrow_avail_usdt: Decimal | None = None,
    spot_depth_usdt: Decimal | None = None,
    perp_depth_usdt: Decimal | None = None,
    risk_allowed_usdt: Decimal | None = None,
    single_exec_max_usdt: Decimal | None = None,
) -> Decimal:
    """
    Compute actual executable slice/open notional in USDT:
    `min(remaining_target, borrow_avail_usdt, spot_depth_usdt, perp_depth_usdt, risk_allowed_usdt, single_exec_max_usdt)`.
    """
    caps: list[Decimal] = []
    for cap in (
        remaining_target_usdt,
        borrow_avail_usdt,
        spot_depth_usdt,
        perp_depth_usdt,
        risk_allowed_usdt,
        single_exec_max_usdt,
    ):
        if cap is not None:
            if cap <= _ZERO:
                return _ZERO
            caps.append(cap)
    if not caps:
        return _ZERO
    return min(caps)


def classify_borrow_eligibility(
    *,
    ccy: str,
    spot_symbol: str,
    perp_symbol: str,
    ref_price: Decimal | None,
    has_spot_market: bool,
    spot_market_state: str | None = "live",
    has_margin_market: bool,
    has_perp_market: bool,
    account_profile: OkxAccountProfile | None = None,
    interest_limit_record: dict | None = None,
    public_rate_daily: Decimal | None = None,
    hourly_rate_override: Decimal | None = None,
    max_loan_base: Decimal | None = None,
    max_loan_error: str | None = None,
    max_avail_sell_base: Decimal | None = None,
    available_margin_usd: Decimal | None = None,
    min_required_margin_usd: Decimal | None = None,
    spot_leverage: Decimal | None = None,
    conservative_net_apr_pct: Decimal | None = None,
    min_conservative_apr_pct: Decimal = Decimal("30"),
    target_notional_usdt: Decimal = Decimal("500"),
    checked_ts_ms: int | None = None,
) -> BorrowQuotaDetail:
    """
    Classify a negative-arb pair into one of the 9 exact `BorrowStatus` values.

    Strict precedence:
    RESTRICTED -> UNSUPPORTED -> UNKNOWN -> MARGIN_LIMIT -> ACCOUNT_LIMIT ->
    UNPROFITABLE -> WAITING -> PARTIAL -> AVAILABLE.

    CRITICAL INVARIANTS:
    - Never confuse `maxLoan == 0` (`WAITING`) with `UNSUPPORTED`.
    - Never coerce missing/empty borrow rate or API error into `0%` rate.
    - Never assume `loanQuota` equals live borrowable liquidity (`maxLoan`).
    """
    ts = checked_ts_ms if checked_ts_ms is not None else now_ms()
    ccy_u = ccy.strip().upper()
    spot_sym = spot_symbol.strip().upper()
    perp_sym = perp_symbol.strip().upper()

    # Resolve borrow interest rate strictly without fabricating 0%.
    borrow_hourly: Decimal | None = None
    borrow_daily: Decimal | None = None
    borrow_apr: Decimal | None = None
    rate_confirmed = False
    rate_source = "missing"

    if hourly_rate_override is not None:
        borrow_hourly = hourly_rate_override
        borrow_daily = hourly_rate_override * Decimal("24")
        borrow_apr = borrow_hourly * Decimal("24") * Decimal("365") * Decimal("100")
        rate_confirmed = True
        rate_source = "account_interest_rate"
    elif interest_limit_record is not None and interest_limit_record.get("rate_confirmed"):
        borrow_hourly = interest_limit_record.get("hourly_rate")
        borrow_daily = interest_limit_record.get("daily_rate")
        if borrow_hourly is not None:
            borrow_apr = borrow_hourly * Decimal("24") * Decimal("365") * Decimal("100")
            rate_confirmed = True
            rate_source = "account_interest_limits"
    elif public_rate_daily is not None:
        borrow_daily = public_rate_daily
        borrow_hourly = public_rate_daily / Decimal("24")
        borrow_apr = borrow_hourly * Decimal("24") * Decimal("365") * Decimal("100")
        rate_confirmed = True
        rate_source = "public_loan_quota"

    loan_quota = (
        interest_limit_record.get("loan_quota") if interest_limit_record is not None else None
    )
    surplus_limit = (
        interest_limit_record.get("surplus_limit") if interest_limit_record is not None else None
    )
    used_limit = (
        interest_limit_record.get("used_limit") if interest_limit_record is not None else None
    )
    interest_free_liab = (
        interest_limit_record.get("interest_free_liab")
        if interest_limit_record is not None
        else None
    )
    accrued_interest = (
        interest_limit_record.get("interest") if interest_limit_record is not None else None
    )

    eff_avail_base: Decimal | None = max_loan_base
    if eff_avail_base is not None and max_avail_sell_base is not None:
        eff_avail_base = min(eff_avail_base, max_avail_sell_base)
    quota_source = "account_max_loan" if max_loan_base is not None else "unavailable"

    eff_avail_usdt: Decimal | None = None
    if eff_avail_base is not None and ref_price is not None and ref_price > _ZERO:
        eff_avail_usdt = eff_avail_base * ref_price

    surplus_usdt = (
        surplus_limit * ref_price
        if surplus_limit is not None and ref_price is not None and ref_price > _ZERO
        else None
    )
    limit_source = (
        classify_borrow_limit_source(
            max_loan_usdt=eff_avail_usdt,
            available_margin_usd=available_margin_usd,
            spot_leverage=spot_leverage,
            surplus_limit_usdt=surplus_usdt,
        )
        if (available_margin_usd is not None and spot_leverage is not None and spot_leverage > _ZERO and eff_avail_usdt is not None)
        else None
    )
    if limit_source == "account_margin":
        quota_source = "account_margin_capped"

    supports_borrow = bool(has_spot_market and has_margin_market and has_perp_market)

    def _build(status: BorrowStatus, reason: str, *, supports: bool = supports_borrow) -> BorrowQuotaDetail:
        return BorrowQuotaDetail(
            ccy=ccy_u,
            spot_symbol=spot_sym,
            perp_symbol=perp_sym,
            status=status,
            reason=reason,
            supports_borrow=supports,
            has_spot_market=has_spot_market,
            has_margin_market=has_margin_market,
            has_perp_market=has_perp_market,
            max_borrowable_base=eff_avail_base,
            max_borrowable_usdt=eff_avail_usdt,
            account_loan_quota=loan_quota,
            account_surplus_limit=surplus_limit,
            account_used_limit=used_limit,
            interest_free_liab=interest_free_liab,
            accrued_interest=accrued_interest,
            borrow_hourly_rate=borrow_hourly,
            borrow_daily_rate=borrow_daily,
            borrow_apr_pct=borrow_apr,
            rate_confirmed=rate_confirmed,
            rate_source=rate_source,
            quota_source=quota_source,
            checked_ts_ms=ts,
        )

    # 1. RESTRICTED: delisted, suspended, or account risk restriction
    spot_state_norm = (spot_market_state or "live").strip().lower()
    if has_spot_market and spot_state_norm != "live":
        return _build(
            BorrowStatus.RESTRICTED,
            f"现货交易对 {spot_sym} 状态异常 ({spot_state_norm})，禁止新增仓位",
            supports=False,
        )
    if account_profile is not None and (
        account_profile.is_restricted or account_profile.risk_state_at_risk
    ):
        return _build(
            BorrowStatus.RESTRICTED,
            account_profile.restriction_reason or "账户处于风控/限制状态，禁止新增仓位",
        )

    # 2. UNSUPPORTED: missing spot, margin, perp, or incompatible OKX account mode
    if not has_spot_market or not has_perp_market:
        return _build(
            BorrowStatus.UNSUPPORTED,
            f"缺少有效配对市场 (spot={has_spot_market}, perp={has_perp_market})",
            supports=False,
        )
    if not has_margin_market:
        return _build(
            BorrowStatus.UNSUPPORTED,
            f"{spot_sym} 不支持杠杆借币卖出 (MARGIN)",
            supports=False,
        )
    if account_profile is not None and account_profile.acct_lv == "1" and not account_profile.spot_manual_borrow_supported:
        return _build(
            BorrowStatus.UNSUPPORTED,
            f"当前账户模式 {account_profile.account_mode_label} 未启用现货借币",
            supports=False,
        )

    # 3. UNKNOWN: missing/unconfirmed rate or API error when checking loan quota
    if not rate_confirmed:
        return _build(
            BorrowStatus.UNKNOWN,
            "借币利率缺失或未确认，禁止将未知利率视为0%并禁止交易",
        )
    if max_loan_error:
        return _build(
            BorrowStatus.UNKNOWN,
            f"可借额度查询失败 ({max_loan_error})，无法判断原因，等待重新核验",
        )
    if eff_avail_base is None:
        return _build(
            BorrowStatus.UNKNOWN,
            "缺少实时账户可借额度 (max-loan) 数据，禁止交易",
        )
    if ref_price is None or ref_price <= _ZERO:
        return _build(
            BorrowStatus.UNKNOWN,
            "缺少有效现货/永续参考价格，无法折算可借价值",
        )

    # 4. MARGIN_LIMIT: insufficient available margin (never auto-raise leverage)
    if (
        available_margin_usd is not None
        and min_required_margin_usd is not None
        and available_margin_usd < min_required_margin_usd
    ):
        return _build(
            BorrowStatus.MARGIN_LIMIT,
            f"可用保证金 {available_margin_usd:.2f} USD < 最低需求 {min_required_margin_usd:.2f} USD",
        )

    # 5. ACCOUNT_LIMIT: account/master borrow quota exhausted
    if surplus_limit is not None and surplus_limit <= _ZERO:
        return _build(
            BorrowStatus.ACCOUNT_LIMIT,
            f"账户/母账户剩余借币限额 surplusLmt={surplus_limit} <= 0",
        )
    if loan_quota is not None and loan_quota <= _ZERO:
        return _build(
            BorrowStatus.ACCOUNT_LIMIT,
            f"账户总借币限额 loanQuota={loan_quota} <= 0",
        )

    # 6. UNPROFITABLE: conservative net yield below threshold
    if (
        conservative_net_apr_pct is not None
        and conservative_net_apr_pct < min_conservative_apr_pct
    ):
        return _build(
            BorrowStatus.UNPROFITABLE,
            f"保守净年化 {conservative_net_apr_pct:.2f}% < 门槛 {min_conservative_apr_pct:.2f}%",
        )

    # 7. WAITING: margin borrow is supported, but live borrowable amount is zero
    assert eff_avail_usdt is not None
    if eff_avail_base <= _ZERO or eff_avail_usdt <= _ZERO:
        return _build(
            BorrowStatus.WAITING,
            f"支持杠杆借币但当前可借额度为 0 (maxLoan={eff_avail_base})",
        )

    # 8. PARTIAL vs AVAILABLE
    if eff_avail_usdt < target_notional_usdt:
        suffix = (
            "（受本账户可用保证金/杠杆约束，提高杠杆释放 IMR 后可放大）"
            if limit_source == "account_margin"
            else ""
        )
        return _build(
            BorrowStatus.PARTIAL,
            f"可借价值 {eff_avail_usdt:.2f} U < 目标规模 {target_notional_usdt:.2f} U，可分批建仓{suffix}",
        )

    return _build(
        BorrowStatus.AVAILABLE,
        f"可借额度充足 ({eff_avail_usdt:.2f} U >= 目标 {target_notional_usdt:.2f} U)",
    )
