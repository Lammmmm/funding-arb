"""Pure-Decimal cross-margin account safety, stress-test, and remaining arbitrage capacity engine."""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.core.enums import AccountMode, VenueId
from funding_arb.core.types import (
    AccountHealth,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    now_ms,
)

_STABLECOINS = frozenset({"USDT", "USDC", "USD", "FDUSD", "TUSD", "DAI"})
_PCT = Decimal("100")
_ZERO = Decimal("0")
_ONE = Decimal("1")

_DEFAULT_PERP_MMR_PCT = Decimal("1.5")
_DEFAULT_MARGIN_MMR_PCT = Decimal("5.0")

_LIQ_RATIO_OKX = Decimal("1.00")
_LIQ_RATIO_BINANCE_PAPI = Decimal("1.05")
_LIQ_RATIO_BINANCE_CLASSIC = Decimal("1.00")


def _clamp(val: Decimal, low: Decimal, high: Decimal) -> Decimal:
    if val < low:
        return low
    if val > high:
        return high
    return val


def _fmt_dec(val: Decimal, places: int = 2) -> str:
    q = Decimal("1").scaleb(-places)
    return format(val.quantize(q), "f")


@dataclass(frozen=True, slots=True)
class CapitalSizingParams:
    """User-configurable safety targets and leverage assumptions for capacity sizing."""

    target_margin_ratio: Decimal = Decimal("2.00")
    planned_perp_leverage: Decimal = Decimal("3")
    planned_margin_leverage: Decimal = Decimal("3")
    reserve_margin_pct: Decimal = Decimal("10")
    spot_collateral_discount: Decimal = Decimal("0.85")
    assumed_perp_mmr_pct: Decimal | None = None
    assumed_margin_mmr_pct: Decimal | None = None
    stress_price_move_pct: Decimal = Decimal("30")
    stress_basis_shock_pct: Decimal = Decimal("2")
    max_arb_leverage_cap: Decimal | None = None


@dataclass(frozen=True, slots=True)
class CapacityConstraint:
    """Single binding or non-binding constraint limiting additional arbitrage notional."""

    key: str
    label: str
    max_new_notional_usdt: Decimal
    is_bottleneck: bool
    detail: str


@dataclass(frozen=True, slots=True)
class DirectionCapacityEstimate:
    """Closed-form remaining arbitrage capacity for either negative or positive arbitrage."""

    direction: str
    gross_max_new_usdt: Decimal
    net_max_new_usdt: Decimal
    bottleneck_key: str
    bottleneck_label: str
    per_usdt_margin_cost: Decimal
    per_usdt_mmr_add: Decimal
    projected_total_arb_usdt: Decimal
    projected_margin_ratio: Decimal | None
    projected_imr_utilization_pct: Decimal
    projected_arb_leverage: Decimal
    constraints: tuple[CapacityConstraint, ...]


@dataclass(frozen=True, slots=True)
class StressScenarioResult:
    """Result of a simultaneous coin price move + basis shock stress test."""

    label: str
    price_move_pct: Decimal
    basis_shock_pct: Decimal
    projected_adjusted_equity_usd: Decimal
    projected_mmr_usd: Decimal
    projected_margin_ratio: Decimal | None
    survives: bool
    status: str  # "safe" | "warning" | "danger" | "liquidated"


@dataclass(frozen=True, slots=True)
class AccountCapitalSnapshot:
    """Complete cross-margin safety diagnosis and remaining arbitrage capacity snapshot."""

    venue: VenueId
    account_mode: AccountMode
    account_mode_label: str
    liquidation_margin_ratio: Decimal
    safety_level: str  # "safe" | "warning" | "danger" | "critical"
    safety_label: str
    safety_reasons: tuple[str, ...]
    total_equity_usd: Decimal
    adjusted_equity_usd: Decimal
    collateral_haircut_usd: Decimal
    collateral_ratio_pct: Decimal | None
    available_margin_usd: Decimal
    initial_margin_usd: Decimal
    maintenance_margin_usd: Decimal
    order_frozen_margin_usd: Decimal
    margin_ratio: Decimal | None
    imr_utilization_pct: Decimal
    mmr_utilization_pct: Decimal
    liquidation_buffer_usd: Decimal
    liquidation_drawdown_pct: Decimal
    reserve_margin_usd: Decimal
    deployable_margin_usd: Decimal
    free_usdt_usd: Decimal
    total_spot_long_usd: Decimal
    total_spot_liability_usd: Decimal
    total_perp_notional_usd: Decimal
    total_arb_notional_usd: Decimal
    gross_exposure_usd: Decimal
    net_delta_usd: Decimal
    abs_net_delta_usd: Decimal
    arb_leverage: Decimal
    gross_leverage: Decimal
    net_delta_leverage: Decimal
    liability_leverage: Decimal
    empirical_portfolio_mmr_pct: Decimal | None
    empirical_portfolio_imr_pct: Decimal | None
    effective_perp_mmr_pct: Decimal
    effective_margin_mmr_pct: Decimal
    mmr_rate_source: str
    active_open_tasks_remaining_usdt: Decimal
    max_survivable_pump_pct: Decimal | None
    suggested_deleverage_usdt: Decimal
    negative_capacity: DirectionCapacityEstimate
    positive_capacity: DirectionCapacityEstimate
    stress_scenarios: tuple[StressScenarioResult, ...]
    params: CapitalSizingParams
    ts_ms: int


def validate_capital_sizing_params(params: CapitalSizingParams) -> CapitalSizingParams:
    """Validate finiteness and safe bounds for all CapitalSizingParams fields."""
    fields = (
        ("target_margin_ratio", params.target_margin_ratio),
        ("planned_perp_leverage", params.planned_perp_leverage),
        ("planned_margin_leverage", params.planned_margin_leverage),
        ("reserve_margin_pct", params.reserve_margin_pct),
        ("spot_collateral_discount", params.spot_collateral_discount),
        ("stress_price_move_pct", params.stress_price_move_pct),
        ("stress_basis_shock_pct", params.stress_basis_shock_pct),
    )
    for name, val in fields:
        if not val.is_finite():
            raise ValueError(f"{name} must be a finite Decimal")

    if params.target_margin_ratio < Decimal("1.15") or params.target_margin_ratio > Decimal("100"):
        raise ValueError("target_margin_ratio must be between 1.15 and 100")
    if params.planned_perp_leverage < Decimal("1") or params.planned_perp_leverage > Decimal("20"):
        raise ValueError("planned_perp_leverage must be between 1 and 20")
    if params.planned_margin_leverage < Decimal("1") or params.planned_margin_leverage > Decimal("10"):
        raise ValueError("planned_margin_leverage must be between 1 and 10")
    if params.reserve_margin_pct < Decimal("0") or params.reserve_margin_pct > Decimal("80"):
        raise ValueError("reserve_margin_pct must be between 0 and 80")
    if params.spot_collateral_discount < Decimal("0") or params.spot_collateral_discount > Decimal("1"):
        raise ValueError("spot_collateral_discount must be between 0 and 1")
    if params.assumed_perp_mmr_pct is not None:
        if (
            not params.assumed_perp_mmr_pct.is_finite()
            or params.assumed_perp_mmr_pct <= _ZERO
            or params.assumed_perp_mmr_pct > Decimal("50")
        ):
            raise ValueError("assumed_perp_mmr_pct must be > 0 and <= 50")
    if params.assumed_margin_mmr_pct is not None:
        if (
            not params.assumed_margin_mmr_pct.is_finite()
            or params.assumed_margin_mmr_pct <= _ZERO
            or params.assumed_margin_mmr_pct > Decimal("50")
        ):
            raise ValueError("assumed_margin_mmr_pct must be > 0 and <= 50")
    if params.stress_price_move_pct < Decimal("0") or params.stress_price_move_pct > Decimal("300"):
        raise ValueError("stress_price_move_pct must be between 0 and 300")
    if params.stress_basis_shock_pct < Decimal("0") or params.stress_basis_shock_pct > Decimal("50"):
        raise ValueError("stress_basis_shock_pct must be between 0 and 50")
    if params.max_arb_leverage_cap is not None:
        if (
            not params.max_arb_leverage_cap.is_finite()
            or params.max_arb_leverage_cap <= _ZERO
            or params.max_arb_leverage_cap > Decimal("50")
        ):
            raise ValueError("max_arb_leverage_cap must be > 0 and <= 50")
    return params


def _resolve_venue_mode(venue: VenueId, account_mode: AccountMode) -> tuple[Decimal, str]:
    if venue == VenueId.BINANCE:
        if account_mode == AccountMode.PORTFOLIO_MARGIN:
            return _LIQ_RATIO_BINANCE_PAPI, "统一账户 PAPI"
        return _LIQ_RATIO_BINANCE_CLASSIC, "经典分仓 Classic"
    if account_mode == AccountMode.PORTFOLIO_MARGIN:
        return _LIQ_RATIO_OKX, "组合保证金"
    if account_mode == AccountMode.UNIFIED_SINGLE_CCY:
        return _LIQ_RATIO_OKX, "单币种全仓"
    return _LIQ_RATIO_OKX, "跨币种全仓"


def _evaluate_stress_status(
    proj_ratio: Decimal | None,
    liq_ratio: Decimal,
    target_ratio: Decimal,
) -> tuple[bool, str]:
    if proj_ratio is None:
        return True, "safe"
    survives = proj_ratio > liq_ratio
    if not survives:
        return False, "liquidated"
    if proj_ratio < liq_ratio + Decimal("0.25"):
        return True, "danger"
    if proj_ratio < target_ratio:
        return True, "warning"
    return True, "safe"


def analyze_account_capital(
    *,
    venue: VenueId,
    account_mode: AccountMode,
    health: AccountHealth,
    balances: dict[str, SpotBalanceSnapshot],
    swap_positions: list[PerpPositionSnapshot],
    params: CapitalSizingParams | None = None,
    active_open_tasks_remaining_usdt: Decimal = _ZERO,
    fallback_prices: dict[str, Decimal] | None = None,
) -> AccountCapitalSnapshot:
    """Compute cross-margin safety diagnosis, stress tests, and remaining capacity."""
    eff_params = validate_capital_sizing_params(params or CapitalSizingParams())
    liq_ratio, mode_label = _resolve_venue_mode(venue, account_mode)

    e_total = health.total_equity_usd
    e_adj = (
        health.adjusted_equity_usd
        if (health.adjusted_equity_usd is not None and health.adjusted_equity_usd > _ZERO)
        else e_total
    )
    collateral_haircut_usd = max(_ZERO, e_total - e_adj)
    collateral_ratio_pct = (e_adj / e_total * _PCT) if e_total > _ZERO else None

    m_avail = max(_ZERO, health.available_margin_usd)
    imr = (
        max(_ZERO, health.initial_margin_usd)
        if health.initial_margin_usd is not None
        else max(_ZERO, e_adj - m_avail)
    )
    mmr = max(_ZERO, health.maintenance_margin_usd)
    order_frozen_usd = max(_ZERO, health.order_frozen_margin_usd or _ZERO)

    if health.margin_ratio is not None:
        eff_mgn_ratio: Decimal | None = health.margin_ratio
    elif mmr > _ZERO and e_adj > _ZERO:
        eff_mgn_ratio = e_adj / mmr
    elif mmr > _ZERO:
        eff_mgn_ratio = _ZERO
    else:
        eff_mgn_ratio = None

    imr_util_pct = (
        (imr / e_adj * _PCT)
        if e_adj > _ZERO
        else (_PCT if imr > _ZERO else _ZERO)
    )
    if eff_mgn_ratio is not None and eff_mgn_ratio > _ZERO:
        mmr_util_pct = _PCT / eff_mgn_ratio
    elif mmr > _ZERO:
        mmr_util_pct = _PCT
    else:
        mmr_util_pct = _ZERO

    liq_buffer_usd = max(_ZERO, e_adj - mmr * liq_ratio)
    liq_drawdown_pct = (liq_buffer_usd / e_adj * _PCT) if e_adj > _ZERO else _ZERO
    reserve_margin_usd = max(_ZERO, e_adj * eff_params.reserve_margin_pct / _PCT)
    deployable_margin_usd = max(_ZERO, m_avail - reserve_margin_usd)

    # Free USDT cash
    usdt_bal = balances.get("USDT")
    if usdt_bal is None:
        free_usdt_usd = _ZERO
    elif usdt_bal.available_balance_base is not None:
        free_usdt_usd = max(_ZERO, usdt_bal.available_balance_base)
    else:
        free_usdt_usd = max(_ZERO, usdt_bal.cash_balance_base - usdt_bal.liability_base)

    # Position & spot balance exposure aggregation
    pos_by_base: dict[str, PerpPositionSnapshot] = {}
    for pos in swap_positions:
        if pos.position_base != _ZERO:
            pos_by_base[pos.base_ccy.upper()] = pos

    all_non_stable_bases: set[str] = set(pos_by_base.keys())
    paired_bases: set[str] = set(pos_by_base.keys())
    total_spot_liability_usd = _ZERO

    for ccy, bal in balances.items():
        up_ccy = ccy.upper()
        if up_ccy in _STABLECOINS:
            if bal.liability_base > _ZERO:
                total_spot_liability_usd += bal.liability_base
            continue
        all_non_stable_bases.add(up_ccy)
        if bal.liability_base > _ZERO:
            paired_bases.add(up_ccy)

    total_spot_long_usd = _ZERO
    total_perp_notional_usd = _ZERO
    total_arb_notional_usd = _ZERO
    net_delta_usd = _ZERO
    abs_net_delta_usd = _ZERO
    pos_haircut_drag_usd = _ZERO

    for base_ccy in sorted(all_non_stable_bases):
        pos = pos_by_base.get(base_ccy)
        bal = balances.get(base_ccy)

        spot_base = bal.equity_base if bal is not None else _ZERO
        spot_liab_base = bal.liability_base if bal is not None else _ZERO
        spot_eq_usd = bal.equity_usd if bal is not None else _ZERO
        perp_base = pos.position_base if pos is not None else _ZERO

        mark_price = pos.mark_price if pos is not None else _ZERO
        if mark_price <= _ZERO and fallback_prices:
            fb = fallback_prices.get(base_ccy)
            if fb is not None and fb > _ZERO:
                mark_price = fb
        if mark_price <= _ZERO and spot_base != _ZERO and spot_eq_usd != _ZERO:
            mark_price = abs(spot_eq_usd / spot_base)
        if mark_price <= _ZERO and pos is not None and pos.avg_price > _ZERO:
            mark_price = pos.avg_price

        spot_long_val = _ZERO
        if bal is not None:
            if spot_eq_usd > _ZERO:
                spot_long_val = spot_eq_usd
            elif spot_base > _ZERO and mark_price > _ZERO:
                spot_long_val = spot_base * mark_price
            total_spot_long_usd += spot_long_val

            if spot_liab_base > _ZERO:
                if mark_price > _ZERO:
                    total_spot_liability_usd += spot_liab_base * mark_price
                elif spot_eq_usd < _ZERO:
                    total_spot_liability_usd += abs(spot_eq_usd)

        perp_notional = _ZERO
        if pos is not None:
            if pos.notional_usd is not None and pos.notional_usd > _ZERO:
                perp_notional = pos.notional_usd
            elif mark_price > _ZERO:
                perp_notional = abs(perp_base) * mark_price
            total_perp_notional_usd += perp_notional

        if base_ccy in paired_bases:
            max_leg_base = max(abs(spot_base), abs(perp_base))
            arb_notional = (
                max_leg_base * mark_price
                if mark_price > _ZERO
                else max(abs(spot_eq_usd), perp_notional)
            )
            total_arb_notional_usd += arb_notional

            pair_delta = (spot_base + perp_base) * mark_price
            net_delta_usd += pair_delta
            abs_net_delta_usd += abs(pair_delta)

            if spot_base > _ZERO and perp_base < _ZERO and spot_long_val > _ZERO:
                if (
                    bal is not None
                    and bal.discount_equity_usd is not None
                    and spot_eq_usd > _ZERO
                ):
                    d_i = _clamp(bal.discount_equity_usd / spot_eq_usd, _ZERO, _ONE)
                else:
                    d_i = eff_params.spot_collateral_discount
                pos_haircut_drag_usd += spot_long_val * (_ONE - d_i)

    gross_exposure_usd = max(
        total_spot_long_usd + total_spot_liability_usd + total_perp_notional_usd,
        health.position_notional_usd or _ZERO,
    )

    if e_total > _ZERO:
        arb_leverage = total_arb_notional_usd / e_total
        gross_leverage = gross_exposure_usd / e_total
        net_delta_leverage = abs_net_delta_usd / e_total
        liability_leverage = total_spot_liability_usd / e_total
    else:
        arb_leverage = _ZERO
        gross_leverage = _ZERO
        net_delta_leverage = _ZERO
        liability_leverage = _ZERO

    # Empirical & effective MMR rates
    empirical_portfolio_mmr_pct = (
        (mmr / total_arb_notional_usd * _PCT)
        if total_arb_notional_usd > _ZERO and mmr > _ZERO
        else None
    )
    empirical_portfolio_imr_pct = (
        (imr / total_arb_notional_usd * _PCT)
        if total_arb_notional_usd > _ZERO and imr > _ZERO
        else None
    )

    perp_mmr_vals = [
        p.maintenance_margin_usd
        for p in swap_positions
        if p.maintenance_margin_usd is not None and p.maintenance_margin_usd > _ZERO
    ]
    perp_mmr_known = sum(perp_mmr_vals, _ZERO)

    inferred_perp_mmr = _DEFAULT_PERP_MMR_PCT
    inferred_margin_mmr = _DEFAULT_MARGIN_MMR_PCT
    inferred_source = "default"

    if perp_mmr_known > _ZERO and total_perp_notional_usd > _ZERO:
        inferred_perp_mmr = _clamp(
            perp_mmr_known / total_perp_notional_usd * _PCT,
            Decimal("0.5"),
            Decimal("20"),
        )
        if total_spot_liability_usd > _ZERO and mmr > perp_mmr_known:
            inferred_margin_mmr = _clamp(
                (mmr - perp_mmr_known) / total_spot_liability_usd * _PCT,
                Decimal("2.0"),
                Decimal("25"),
            )
        inferred_source = "empirical"
    elif empirical_portfolio_mmr_pct is not None and total_spot_liability_usd > _ZERO:
        inferred_perp_mmr = _DEFAULT_PERP_MMR_PCT
        inferred_margin_mmr = _clamp(
            empirical_portfolio_mmr_pct - _DEFAULT_PERP_MMR_PCT,
            Decimal("2.0"),
            Decimal("25"),
        )
        inferred_source = "empirical"

    eff_perp_mmr_pct = (
        eff_params.assumed_perp_mmr_pct
        if eff_params.assumed_perp_mmr_pct is not None
        else inferred_perp_mmr
    )
    eff_margin_mmr_pct = (
        eff_params.assumed_margin_mmr_pct
        if eff_params.assumed_margin_mmr_pct is not None
        else inferred_margin_mmr
    )
    if (
        eff_params.assumed_perp_mmr_pct is not None
        or eff_params.assumed_margin_mmr_pct is not None
    ):
        mmr_rate_source = "custom"
    else:
        mmr_rate_source = inferred_source

    m_perp = eff_perp_mmr_pct / _PCT
    m_margin = eff_margin_mmr_pct / _PCT

    # Max survivable simultaneous coin pump
    if mmr <= _ZERO:
        max_survivable_pump_pct: Decimal | None = None
    else:
        pump_denom = liq_ratio * mmr + abs_net_delta_usd + pos_haircut_drag_usd
        if pump_denom > _ZERO:
            max_survivable_pump_pct = max(
                _ZERO, (e_adj - liq_ratio * mmr) / pump_denom * _PCT
            )
        else:
            max_survivable_pump_pct = None

    # Stress scenarios
    standard_scenarios: list[tuple[Decimal, Decimal, str]] = [
        (Decimal("20"), Decimal("1"), "轻度插针 (+20% / 1%基差)"),
        (Decimal("50"), Decimal("2"), "中度异动 (+50% / 2%基差)"),
        (Decimal("100"), Decimal("4"), "极端翻倍 (+100% / 4%基差)"),
    ]
    has_custom_stress = any(
        eff_params.stress_price_move_pct == sp and eff_params.stress_basis_shock_pct == sb
        for sp, sb, _ in standard_scenarios
    )
    if not has_custom_stress and (
        eff_params.stress_price_move_pct > _ZERO or eff_params.stress_basis_shock_pct > _ZERO
    ):
        standard_scenarios.insert(
            0,
            (
                eff_params.stress_price_move_pct,
                eff_params.stress_basis_shock_pct,
                f"当前压测 (+{_fmt_dec(eff_params.stress_price_move_pct, 0)}% / {_fmt_dec(eff_params.stress_basis_shock_pct, 1)}%基差)",
            ),
        )

    stress_results: list[StressScenarioResult] = []
    for sp_pct, sb_pct, label in standard_scenarios:
        sp = sp_pct / _PCT
        sb = sb_pct / _PCT
        proj_eq = max(
            _ZERO,
            e_adj
            - sb * total_arb_notional_usd
            - sp * abs_net_delta_usd
            - sp * pos_haircut_drag_usd,
        )
        proj_mmr = mmr * (_ONE + sp)
        proj_ratio = (proj_eq / proj_mmr) if proj_mmr > _ZERO else None
        survives, status = _evaluate_stress_status(
            proj_ratio, liq_ratio, eff_params.target_margin_ratio
        )
        stress_results.append(
            StressScenarioResult(
                label=label,
                price_move_pct=sp_pct,
                basis_shock_pct=sb_pct,
                projected_adjusted_equity_usd=proj_eq,
                projected_mmr_usd=proj_mmr,
                projected_margin_ratio=proj_ratio,
                survives=survives,
                status=status,
            )
        )

    sp_active = eff_params.stress_price_move_pct / _PCT
    sb_active = eff_params.stress_basis_shock_pct / _PCT
    e_stress_0 = (
        e_adj
        - sb_active * total_arb_notional_usd
        - sp_active * abs_net_delta_usd
        - sp_active * pos_haircut_drag_usd
    )
    mmr_stress_0 = mmr * (_ONE + sp_active)
    active_stress_ratio = (
        (max(_ZERO, e_stress_0) / mmr_stress_0) if mmr_stress_0 > _ZERO else None
    )

    # Closed-form Remaining Capacity Solver
    active_rem = max(_ZERO, active_open_tasks_remaining_usdt)
    stress_floor = max(liq_ratio + Decimal("0.20"), Decimal("1.25"))

    # --- 1. Negative Arb Capacity ---
    neg_r_imr = (_ONE / eff_params.planned_perp_leverage) + (
        _ONE / eff_params.planned_margin_leverage
    )
    neg_r_mmr = m_perp + m_margin
    neg_cap_imr = deployable_margin_usd / neg_r_imr
    neg_cap_mmr = max(
        _ZERO,
        (e_adj - eff_params.target_margin_ratio * mmr)
        / (eff_params.target_margin_ratio * neg_r_mmr),
    )
    neg_stress_denom = sb_active + stress_floor * neg_r_mmr * (_ONE + sp_active)
    neg_cap_stress = (
        max(_ZERO, (e_stress_0 - stress_floor * mmr_stress_0) / neg_stress_denom)
        if neg_stress_denom > _ZERO
        else neg_cap_mmr
    )

    neg_raw_constraints: list[tuple[str, str, Decimal, str]] = [
        (
            "imr_margin",
            "可用保证金 (IMR)",
            neg_cap_imr,
            f"可支配保证金 ${_fmt_dec(deployable_margin_usd)} / 双腿IMR系数 {_fmt_dec(neg_r_imr * _PCT, 1)}%",
        ),
        (
            "target_margin_ratio",
            f"目标安全维持率 ({_fmt_dec(eff_params.target_margin_ratio, 2)}x)",
            neg_cap_mmr,
            f"按预计新增MMR {_fmt_dec(neg_r_mmr * _PCT, 2)}%/U 维持 >= {_fmt_dec(eff_params.target_margin_ratio, 2)}x",
        ),
        (
            "stress_test",
            f"极端抗压 (+{_fmt_dec(eff_params.stress_price_move_pct, 0)}% / {_fmt_dec(eff_params.stress_basis_shock_pct, 1)}%基差)",
            neg_cap_stress,
            f"压测后维持率需 >= {_fmt_dec(stress_floor, 2)}x",
        ),
    ]
    if eff_params.max_arb_leverage_cap is not None:
        neg_cap_lev = max(
            _ZERO,
            e_total * eff_params.max_arb_leverage_cap - total_arb_notional_usd,
        )
        neg_raw_constraints.append(
            (
                "leverage_cap",
                f"组合名义杠杆上限 ({_fmt_dec(eff_params.max_arb_leverage_cap, 2)}x)",
                neg_cap_lev,
                f"总权益 × {_fmt_dec(eff_params.max_arb_leverage_cap, 2)}x - 当前套利规模",
            )
        )

    neg_min_item = min(neg_raw_constraints, key=lambda x: x[2])
    neg_gross_max = neg_min_item[2]
    neg_net_max = max(_ZERO, neg_gross_max - active_rem)
    neg_proj_mmr = mmr + neg_r_mmr * neg_gross_max
    neg_proj_ratio = (e_adj / neg_proj_mmr) if neg_proj_mmr > _ZERO else None
    neg_proj_imr_pct = (
        ((imr + neg_r_imr * neg_gross_max) / e_adj * _PCT)
        if e_adj > _ZERO
        else _PCT
    )
    neg_proj_lev = (
        ((total_arb_notional_usd + neg_gross_max) / e_total)
        if e_total > _ZERO
        else _ZERO
    )
    neg_constraints = tuple(
        CapacityConstraint(
            key=k,
            label=lbl,
            max_new_notional_usdt=val,
            is_bottleneck=(k == neg_min_item[0]),
            detail=det,
        )
        for k, lbl, val, det in neg_raw_constraints
    )
    negative_capacity = DirectionCapacityEstimate(
        direction="negative",
        gross_max_new_usdt=neg_gross_max,
        net_max_new_usdt=neg_net_max,
        bottleneck_key=neg_min_item[0],
        bottleneck_label=neg_min_item[1],
        per_usdt_margin_cost=neg_r_imr,
        per_usdt_mmr_add=neg_r_mmr,
        projected_total_arb_usdt=total_arb_notional_usd + neg_gross_max,
        projected_margin_ratio=neg_proj_ratio,
        projected_imr_utilization_pct=neg_proj_imr_pct,
        projected_arb_leverage=neg_proj_lev,
        constraints=neg_constraints,
    )

    # --- 2. Positive Arb Capacity ---
    h = _ONE - eff_params.spot_collateral_discount
    pos_c_avail = h + (_ONE / eff_params.planned_perp_leverage)
    pos_r_mmr = m_perp
    pos_cap_cash = free_usdt_usd
    pos_cap_imr = deployable_margin_usd / pos_c_avail
    pos_mmr_denom = h + eff_params.target_margin_ratio * pos_r_mmr
    pos_cap_mmr = (
        max(_ZERO, (e_adj - eff_params.target_margin_ratio * mmr) / pos_mmr_denom)
        if pos_mmr_denom > _ZERO
        else pos_cap_cash
    )
    pos_stress_denom = (
        h * (_ONE + sp_active)
        + sb_active
        + stress_floor * pos_r_mmr * (_ONE + sp_active)
    )
    pos_cap_stress = (
        max(_ZERO, (e_stress_0 - stress_floor * mmr_stress_0) / pos_stress_denom)
        if pos_stress_denom > _ZERO
        else pos_cap_mmr
    )

    pos_raw_constraints: list[tuple[str, str, Decimal, str]] = [
        (
            "usdt_cash",
            "可用 USDT 现货现金",
            pos_cap_cash,
            f"现货买单需实际持有自由 USDT (${_fmt_dec(free_usdt_usd)})",
        ),
        (
            "imr_margin",
            "可用保证金 (IMR)",
            pos_cap_imr,
            f"可支配保证金 ${_fmt_dec(deployable_margin_usd)} / 折算+空单占用 {_fmt_dec(pos_c_avail * _PCT, 1)}%",
        ),
        (
            "target_margin_ratio",
            f"目标安全维持率 ({_fmt_dec(eff_params.target_margin_ratio, 2)}x)",
            pos_cap_mmr,
            f"含现货折算率 {_fmt_dec(eff_params.spot_collateral_discount, 2)} 与合约MMR {_fmt_dec(pos_r_mmr * _PCT, 2)}%",
        ),
        (
            "stress_test",
            f"极端抗压 (+{_fmt_dec(eff_params.stress_price_move_pct, 0)}% / {_fmt_dec(eff_params.stress_basis_shock_pct, 1)}%基差)",
            pos_cap_stress,
            f"含现货折价放大效应，压测维持率 >= {_fmt_dec(stress_floor, 2)}x",
        ),
    ]
    if eff_params.max_arb_leverage_cap is not None:
        pos_cap_lev = max(
            _ZERO,
            e_total * eff_params.max_arb_leverage_cap - total_arb_notional_usd,
        )
        pos_raw_constraints.append(
            (
                "leverage_cap",
                f"组合名义杠杆上限 ({_fmt_dec(eff_params.max_arb_leverage_cap, 2)}x)",
                pos_cap_lev,
                f"总权益 × {_fmt_dec(eff_params.max_arb_leverage_cap, 2)}x - 当前套利规模",
            )
        )

    pos_min_item = min(pos_raw_constraints, key=lambda x: x[2])
    pos_gross_max = pos_min_item[2]
    pos_net_max = max(_ZERO, pos_gross_max - active_rem)
    pos_proj_eq = max(_ZERO, e_adj - h * pos_gross_max)
    pos_proj_mmr = mmr + pos_r_mmr * pos_gross_max
    pos_proj_ratio = (pos_proj_eq / pos_proj_mmr) if pos_proj_mmr > _ZERO else None
    pos_proj_imr = imr + (_ONE / eff_params.planned_perp_leverage) * pos_gross_max
    pos_proj_imr_pct = (pos_proj_imr / pos_proj_eq * _PCT) if pos_proj_eq > _ZERO else _PCT
    pos_proj_lev = (
        ((total_arb_notional_usd + pos_gross_max) / e_total)
        if e_total > _ZERO
        else _ZERO
    )
    pos_constraints = tuple(
        CapacityConstraint(
            key=k,
            label=lbl,
            max_new_notional_usdt=val,
            is_bottleneck=(k == pos_min_item[0]),
            detail=det,
        )
        for k, lbl, val, det in pos_raw_constraints
    )
    positive_capacity = DirectionCapacityEstimate(
        direction="positive",
        gross_max_new_usdt=pos_gross_max,
        net_max_new_usdt=pos_net_max,
        bottleneck_key=pos_min_item[0],
        bottleneck_label=pos_min_item[1],
        per_usdt_margin_cost=pos_c_avail,
        per_usdt_mmr_add=pos_r_mmr,
        projected_total_arb_usdt=total_arb_notional_usd + pos_gross_max,
        projected_margin_ratio=pos_proj_ratio,
        projected_imr_utilization_pct=pos_proj_imr_pct,
        projected_arb_leverage=pos_proj_lev,
        constraints=pos_constraints,
    )

    # Suggested deleverage when current effective margin ratio is below target
    suggested_deleverage_usdt = _ZERO
    if mmr > _ZERO and e_adj < eff_params.target_margin_ratio * mmr:
        excess_mmr = mmr - (e_adj / eff_params.target_margin_ratio)
        if empirical_portfolio_mmr_pct is not None and empirical_portfolio_mmr_pct > _ZERO:
            unit_mmr = empirical_portfolio_mmr_pct / _PCT
        elif total_spot_liability_usd > _ZERO:
            unit_mmr = m_perp + m_margin
        else:
            unit_mmr = m_perp
        if unit_mmr > _ZERO:
            raw_delev = excess_mmr / unit_mmr
            suggested_deleverage_usdt = (
                min(raw_delev, total_arb_notional_usd)
                if total_arb_notional_usd > _ZERO
                else raw_delev
            )

    # Safety grading & diagnostic reasons
    critical_reasons: list[str] = []
    danger_reasons: list[str] = []
    warning_reasons: list[str] = []

    if eff_mgn_ratio is not None and eff_mgn_ratio < liq_ratio + Decimal("0.25"):
        critical_reasons.append(
            f"维持保证金率 {_fmt_dec(eff_mgn_ratio, 2)}x 逼近强平线 ({_fmt_dec(liq_ratio, 2)}x)"
        )
    elif eff_mgn_ratio is not None and eff_mgn_ratio < Decimal("1.60"):
        danger_reasons.append(
            f"维持保证金率 {_fmt_dec(eff_mgn_ratio, 2)}x 低于 1.60x 危险线"
        )
    elif eff_mgn_ratio is not None and eff_mgn_ratio < max(
        Decimal("2.20"), eff_params.target_margin_ratio
    ):
        warning_reasons.append(
            f"维持保证金率 {_fmt_dec(eff_mgn_ratio, 2)}x 低于安全参考线 ({_fmt_dec(max(Decimal('2.20'), eff_params.target_margin_ratio), 2)}x)"
        )

    if e_adj <= _ZERO and mmr > _ZERO:
        critical_reasons.append("有效保证金已耗尽 (<= 0 USD)，存在立即强平风险")
    elif e_adj <= _ZERO:
        warning_reasons.append("有效保证金为 0 USD，当前无法开新仓")

    if imr_util_pct >= Decimal("95"):
        critical_reasons.append(
            f"初始保证金占用达 {_fmt_dec(imr_util_pct, 1)}%，随时触发 Taker 对冲拒单 (InsufficientMargin)"
        )
    elif imr_util_pct >= Decimal("85"):
        danger_reasons.append(
            f"初始保证金占用偏高 ({_fmt_dec(imr_util_pct, 1)}%)，可用保证金缓冲不足"
        )
    elif imr_util_pct >= Decimal("75"):
        warning_reasons.append(
            f"初始保证金占用达 {_fmt_dec(imr_util_pct, 1)}%，建议保留对冲安全垫"
        )

    if active_stress_ratio is not None and active_stress_ratio <= liq_ratio:
        critical_reasons.append(
            f"在当前压测 (+{_fmt_dec(eff_params.stress_price_move_pct, 0)}% / {_fmt_dec(eff_params.stress_basis_shock_pct, 1)}%基差) 下维持率跌至 {_fmt_dec(active_stress_ratio, 2)}x，无法存活"
        )
    elif active_stress_ratio is not None and active_stress_ratio < liq_ratio + Decimal("0.20"):
        danger_reasons.append(
            f"当前压测下维持率仅余 {_fmt_dec(active_stress_ratio, 2)}x，抗插针冗余较薄"
        )

    if net_delta_leverage >= Decimal("0.30"):
        danger_reasons.append(
            f"净方向裸敞口杠杆达 {_fmt_dec(net_delta_leverage, 2)}x，请立即检查双腿对冲偏差"
        )
    elif net_delta_leverage >= Decimal("0.10"):
        warning_reasons.append(
            f"净方向裸敞口杠杆 {_fmt_dec(net_delta_leverage, 2)}x，存在一定单边敞口"
        )

    if collateral_ratio_pct is not None and collateral_ratio_pct < Decimal("80"):
        warning_reasons.append(
            f"抵押率折算后有效保证金占比仅 {_fmt_dec(collateral_ratio_pct, 1)}%（质押折扣损耗 ${_fmt_dec(collateral_haircut_usd)}）"
        )

    if arb_leverage >= Decimal("3.50"):
        warning_reasons.append(
            f"组合套利名义杠杆 {_fmt_dec(arb_leverage, 2)}x 处于高位"
        )

    if critical_reasons:
        safety_level = "critical"
        safety_label = "极危 · 立即减仓"
    elif danger_reasons:
        safety_level = "danger"
        safety_label = "高危 · 禁止加仓"
    elif warning_reasons:
        safety_level = "warning"
        safety_label = "警戒 · 谨慎扩仓"
    else:
        safety_level = "safe"
        safety_label = "安全 · 可继续套利"

    all_reasons = critical_reasons + danger_reasons + warning_reasons
    if suggested_deleverage_usdt > _ZERO:
        all_reasons.append(
            f"若要将维持保证金率拉回目标 {_fmt_dec(eff_params.target_margin_ratio, 2)}x，建议先减仓约 ${_fmt_dec(suggested_deleverage_usdt)} USDT 名义规模"
        )
    if not all_reasons:
        if eff_mgn_ratio is None:
            all_reasons.append("当前全仓无负债/合约维持保证金占用，杠杆安全度充裕")
        else:
            all_reasons.append(
                f"维持保证金率 {_fmt_dec(eff_mgn_ratio, 2)}x、IMR占用 {_fmt_dec(imr_util_pct, 1)}%、极端压测均处于安全阈值内"
            )

    return AccountCapitalSnapshot(
        venue=venue,
        account_mode=account_mode,
        account_mode_label=mode_label,
        liquidation_margin_ratio=liq_ratio,
        safety_level=safety_level,
        safety_label=safety_label,
        safety_reasons=tuple(all_reasons),
        total_equity_usd=e_total,
        adjusted_equity_usd=e_adj,
        collateral_haircut_usd=collateral_haircut_usd,
        collateral_ratio_pct=collateral_ratio_pct,
        available_margin_usd=m_avail,
        initial_margin_usd=imr,
        maintenance_margin_usd=mmr,
        order_frozen_margin_usd=order_frozen_usd,
        margin_ratio=eff_mgn_ratio,
        imr_utilization_pct=imr_util_pct,
        mmr_utilization_pct=mmr_util_pct,
        liquidation_buffer_usd=liq_buffer_usd,
        liquidation_drawdown_pct=liq_drawdown_pct,
        reserve_margin_usd=reserve_margin_usd,
        deployable_margin_usd=deployable_margin_usd,
        free_usdt_usd=free_usdt_usd,
        total_spot_long_usd=total_spot_long_usd,
        total_spot_liability_usd=total_spot_liability_usd,
        total_perp_notional_usd=total_perp_notional_usd,
        total_arb_notional_usd=total_arb_notional_usd,
        gross_exposure_usd=gross_exposure_usd,
        net_delta_usd=net_delta_usd,
        abs_net_delta_usd=abs_net_delta_usd,
        arb_leverage=arb_leverage,
        gross_leverage=gross_leverage,
        net_delta_leverage=net_delta_leverage,
        liability_leverage=liability_leverage,
        empirical_portfolio_mmr_pct=empirical_portfolio_mmr_pct,
        empirical_portfolio_imr_pct=empirical_portfolio_imr_pct,
        effective_perp_mmr_pct=eff_perp_mmr_pct,
        effective_margin_mmr_pct=eff_margin_mmr_pct,
        mmr_rate_source=mmr_rate_source,
        active_open_tasks_remaining_usdt=active_rem,
        max_survivable_pump_pct=max_survivable_pump_pct,
        suggested_deleverage_usdt=suggested_deleverage_usdt,
        negative_capacity=negative_capacity,
        positive_capacity=positive_capacity,
        stress_scenarios=tuple(stress_results),
        params=eff_params,
        ts_ms=health.ts_ms or now_ms(),
    )


def run_extreme_stress_suite(
    *,
    venue: VenueId,
    account_mode: AccountMode,
    health: AccountHealth,
    balances: dict[str, SpotBalanceSnapshot],
    swap_positions: list[PerpPositionSnapshot],
    params: CapitalSizingParams | None = None,
    current_borrow_apr_pct: Decimal = Decimal("10"),
    current_funding_daily_usd: Decimal = Decimal("0"),
    fallback_prices: dict[str, Decimal] | None = None,
) -> list[dict[str, str | bool | None]]:
    """
    Simulate the 7 mandatory extreme risk scenarios (Section IX):
    1. Price +100%
    2. Price +300%
    3. Price -80%
    4. Basis adverse expansion +10% & +20%
    5. Funding rate drops to 0 or reverses sign
    6. Borrow cost 5x spike
    7. Single-leg ADL / forced repay leaving unhedged delta
    """
    cap = analyze_account_capital(
        venue=venue,
        account_mode=account_mode,
        health=health,
        balances=balances,
        swap_positions=swap_positions,
        params=params,
        fallback_prices=fallback_prices,
    )
    liq_ratio = cap.liquidation_margin_ratio
    e_adj = cap.adjusted_equity_usd
    mmr = cap.maintenance_margin_usd
    arb_notional = cap.total_arb_notional_usd
    abs_delta = cap.abs_net_delta_usd
    haircut_drag = cap.collateral_haircut_usd
    liability_usd = cap.total_spot_liability_usd

    def _eval_scenario(
        key: str,
        label: str,
        proj_eq: Decimal,
        proj_mmr: Decimal,
        impact_desc: str,
        daily_pnl_usd: Decimal | None = None,
    ) -> dict[str, str | bool | None]:
        if proj_mmr <= _ZERO:
            proj_ratio: Decimal | None = None
            survives = True
            status = "safe"
        else:
            proj_ratio = proj_eq / proj_mmr
            survives = proj_ratio > liq_ratio
            if not survives:
                status = "liquidated"
            elif proj_ratio < liq_ratio + Decimal("0.25"):
                status = "danger"
            elif proj_ratio < cap.params.target_margin_ratio:
                status = "warning"
            else:
                status = "safe"
        return {
            "key": key,
            "label": label,
            "projected_adjusted_equity_usd": _fmt_dec(max(_ZERO, proj_eq), 2),
            "projected_mmr_usd": _fmt_dec(proj_mmr, 2),
            "projected_margin_ratio": _fmt_dec(proj_ratio, 2) if proj_ratio is not None else None,
            "survives": survives,
            "status": status,
            "daily_pnl_usd": _fmt_dec(daily_pnl_usd, 2) if daily_pnl_usd is not None else None,
            "impact_detail": impact_desc,
        }

    results: list[dict[str, str | bool | None]] = []

    # 1. Price +100%
    p100_eq = max(_ZERO, e_adj - abs_delta * Decimal("1.0") - haircut_drag * Decimal("1.0"))
    p100_mmr = mmr * Decimal("2.0")
    results.append(
        _eval_scenario(
            "price_plus_100",
            "币价极端上涨 +100%",
            p100_eq,
            p100_mmr,
            "负债与永续维持保证金需求翻倍，空腿/质押折算受损",
        )
    )

    # 2. Price +300%
    p300_eq = max(_ZERO, e_adj - abs_delta * Decimal("3.0") - haircut_drag * Decimal("3.0"))
    p300_mmr = mmr * Decimal("4.0")
    results.append(
        _eval_scenario(
            "price_plus_300",
            "币价极端上涨 +300%",
            p300_eq,
            p300_mmr,
            "名义敞口放大至 4 倍，检测反套空现货爆仓抗压边界",
        )
    )

    # 3. Price -80%
    m80_eq = max(_ZERO, e_adj - abs_delta * Decimal("0.8"))
    m80_mmr = mmr * Decimal("0.2")
    results.append(
        _eval_scenario(
            "price_minus_80",
            "币价暴跌 -80%",
            m80_eq,
            m80_mmr,
            "合约多头大幅浮亏但现货空头同步盈利，需防单边断腿/质押变化",
        )
    )

    # 4. Basis adverse shock 10% and 20%
    for shock in (Decimal("10"), Decimal("20")):
        loss = arb_notional * (shock / _PCT)
        results.append(
            _eval_scenario(
                f"basis_shock_{int(shock)}",
                f"永续-现货基差逆向扩大 {int(shock)}%",
                max(_ZERO, e_adj - loss),
                mmr,
                f"组合基差浮亏约 ${ _fmt_dec(loss, 2) } USDT",
            )
        )

    # 5. Funding drops to 0 or reverses
    borrow_daily_usd = liability_usd * (current_borrow_apr_pct / _PCT) / Decimal("365")
    reversed_daily_usd = -abs(current_funding_daily_usd) - borrow_daily_usd
    results.append(
        _eval_scenario(
            "funding_zero_or_flip",
            "资金费率归零或反向倒挂",
            max(_ZERO, e_adj + reversed_daily_usd),
            mmr,
            f"费率转负并叠加借币利息后预计日亏 ${ _fmt_dec(abs(reversed_daily_usd), 2) }/天，应触发退出检查",
            daily_pnl_usd=reversed_daily_usd,
        )
    )

    # 6. Borrow rate 5x spike
    spike_borrow_daily = borrow_daily_usd * Decimal("5")
    spike_net_daily = current_funding_daily_usd - spike_borrow_daily
    results.append(
        _eval_scenario(
            "borrow_5x_spike",
            "借币利率暴涨 5 倍",
            max(_ZERO, e_adj - spike_borrow_daily),
            mmr,
            f"5倍借币日息 ${ _fmt_dec(spike_borrow_daily, 2) }/天（净日收益 ${ _fmt_dec(spike_net_daily, 2) }）",
            daily_pnl_usd=spike_net_daily,
        )
    )

    # 7. Single-leg ADL / forced repay leaving 100% unhedged leg subject to 20% move
    adl_shock_loss = arb_notional * Decimal("0.20")
    results.append(
        _eval_scenario(
            "single_leg_adl_or_forced_repay",
            "单腿发生 ADL / 强制还币后遇 20% 波动",
            max(_ZERO, e_adj - adl_shock_loss),
            mmr,
            f"单腿被动减仓失去对冲后，20% 行情波动带来 ${ _fmt_dec(adl_shock_loss, 2) } 裸露风险",
        )
    )

    return results
