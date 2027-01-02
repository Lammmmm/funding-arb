"""OKX unified account health, paired arbitrage portfolio aggregation, scanner & risk patrol."""

import asyncio
import inspect
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from loguru import logger

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    AccountMode,
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderPurpose,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    BorrowRateSnapshot,
    FundingHistoryPoint,
    FundingSnapshot,
    FillEvent,
    OrderState,
    PersistedOrderRecord,
    TaskRecord,
    OrderBookSnapshot,
    PerpPositionSnapshot,
    PremiumHistorySeries,
    PremiumStats,
    SpotBalanceSnapshot,
    TickerPriceSnapshot,
    extract_base_ccy,
    format_perp_symbol,
    format_spot_symbol,
    now_ms,
)
from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.gateways.registry import create_gateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.monitor.push_center import PushCenter
from funding_arb.risk.exposure import (
    SINGLE_LEG_IGNORE_USDT,
    is_cleanup_candidate,
    is_ignored_single_leg,
    min_order_notional_usdt,
)
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.risk.capital import (
    AccountCapitalSnapshot,
    CapitalSizingParams,
    DirectionCapacityEstimate,
    analyze_account_capital,
    validate_capital_sizing_params,
)
from funding_arb.server.account_overview import (
    _decimal,
    _fetch_bills,
    _parse_interest_coin_cost,
)
from funding_arb.server.reverse_capacity import OkxReverseCapacity
from funding_arb.server.position_margin import tier_fields
from funding_arb.server.scan_margin import OkxScanMargin, PlanLimits, pin_top_grades
from funding_arb.server.schemas import (
    AccountCapitalMonitorResponse,
    AccountHealthResponse,
    BasisAnalyticsResponse,
    BasisStressScenarioResponse,
    BreakevenScenarioResponse,
    CapacityConstraintResponse,
    CapitalSizingParamsResponse,
    DirectionCapacityResponse,
    ExecutionCostResponse,
    FundingHistoryItemResponse,
    FundingWindowStatsResponse,
    OpportunityDetailResponse,
    PortfolioPairDetailResponse,
    PortfolioPairResponse,
    PortfolioSummaryResponse,
    PositionBillItemResponse,
    PremiumHistoryPointResponse,
    PremiumHistoryResponse,
    ScanOpportunityResponse,
    StressScenarioResponse,
    TaskParamRecommendationResponse,
    V2ScanOpportunityResponse,
    V2ScanResponse,
    dec_to_str,
    quantize_str,
)
from funding_arb.server.position_basis import position_basis_fields
from funding_arb.core.exceptions import GatewayError
from funding_arb.risk.capital import run_extreme_stress_suite
from funding_arb.risk.global_risk import GlobalRiskConfig
from funding_arb.risk.leverage_engine import plan_portfolio_leverage
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.risk.v2 import RiskPolicy
from funding_arb.strategy.delta_neutral_research import analyze_delta_neutral_strategy
from funding_arb.strategy.entry_basis import (
    compute_net_apr_pct,
    estimate_entry_basis_preview,
    serialize_entry_basis_preview,
)
from funding_arb.strategy.param_recommender import (
    recommend_task_params,
    summarize_historical_hedge_metrics,
)
from funding_arb.strategy.funding_analysis import (
    analyze_funding_dynamics,
    compute_breakeven_scenarios,
    compute_conservative_yield,
    default_fee_rates_for_venue,
    estimate_maker_taker_costs,
    summarize_funding_window,
    summarize_funding_window_hours,
)
from funding_arb.strategy.premium import (
    PREMIUM_WINDOW_SPECS,
    compute_basis_analytics,
    compute_premium_rate,
    compute_series_stats,
    fetch_premium_history,
    summarize_7d_premium,
)
from funding_arb.strategy.scanner import (
    MarketOpportunity,
    scan_funding_opportunities,
    scan_v2_okx_opportunities,
)

_STABLECOINS = frozenset({"USDT", "USDC", "USD", "FDUSD", "TUSD", "DAI"})
_PCT_MULTIPLIER = Decimal("100")
EXPOSURE_PUSH_USDT = Decimal("50")
EXPOSURE_LARGE_USDT = Decimal("500")
_BPS_MULTIPLIER = Decimal("10000")
_FUNDING_BILL, _INTEREST_BILL = "8", "7"
# 1000 rows: a full day of hourly interest on 40 coins.
_INCOME_BILL_PAGES = 10
# `/account/bills` only goes back this far.
_RECENT_BILLS_MS = 7 * 86_400_000


async def _income_bills(gw: Any, kind: str, since: int, until: int) -> list[dict[str, Any]]:
    """Every bill of one kind in the window, or an error: a partial list is never returned."""
    if until - since > _RECENT_BILLS_MS:
        raise ValueError("统计区间超过近期账单接口的 7 天范围")
    return await _fetch_bills(gw, kind, since, until, max_pages=_INCOME_BILL_PAGES)


def _income_by_ccy(
    rows: list[dict[str, Any]],
    kind: str,
    *,
    prices: dict[str, Decimal],
    managed_ccys: set[str] | None,
) -> dict[str, Decimal | None]:
    """USD total per coin. A coin with a bill that cannot be priced is None, not a smaller sum."""
    totals: dict[str, Decimal | None] = {}
    for row in rows:
        bill_ccy = str(row.get("ccy") or "").upper()
        inst_id = str(row.get("instId") or "")
        coin = extract_base_ccy(inst_id) if kind == _FUNDING_BILL and inst_id else bill_ccy
        if not coin:
            raise ValueError("账单缺少币种")
        if managed_ccys and coin not in managed_ccys:
            continue
        if kind == _FUNDING_BILL:
            pnl = row.get("pnl")
            amount = _decimal(row.get("balChg") if pnl in (None, "") else pnl)
            bill_ccy = bill_ccy or "USDT"
        else:
            amount = _parse_interest_coin_cost(row)
        price = Decimal("1") if bill_ccy in {"USDT", "USDC", "USD"} else prices.get(bill_ccy)
        known = totals.get(coin, Decimal("0"))
        if known is None or (amount and not price):
            totals[coin] = None
        else:
            totals[coin] = known + amount * (price or Decimal("0"))
    return totals


def _market_open_records(history):
    """Adapt the dedicated capture audit into the shared position-cycle accounting model."""
    tasks, orders, fills_by_order, references = [], [], {}, {}
    seen = set()
    for row in history["fills"]:
        raw = row["fill"]
        fill = FillEvent(
            **{
                k: v
                for k, v in raw.items()
                if k
                not in {
                    "venue",
                    "inst_type",
                    "leg_type",
                    "leg_role",
                    "side",
                    "fill_price",
                    "fill_qty_base",
                    "fee",
                }
            },
            venue=VenueId(raw["venue"]),
            inst_type=InstrumentType(raw["inst_type"]),
            leg_type=LegType(raw["leg_type"]),
            leg_role=LegRole(raw["leg_role"]),
            side=OrderSide(raw["side"]),
            fill_price=Decimal(raw["fill_price"]),
            fill_qty_base=Decimal(raw["fill_qty_base"]),
            fee=Decimal(raw["fee"]),
        )
        if fill.dedup_key not in seen:
            seen.add(fill.dedup_key)
            fills_by_order.setdefault(fill.client_order_id, []).append(fill)
    for raw in history["tasks"]:
        ccy = raw["request"]["ccy"]
        tasks.append(
            TaskRecord(
                task_id=raw["task_id"],
                state=TaskState.COMPLETED if raw["status"] == "completed" else TaskState.IDLE,
                metadata_json="{}",
                updated_ts_ms=raw["created_ts_ms"],
                venue=VenueId.OKX,
                spot_symbol=f"{ccy}-USDT",
                perp_symbol=f"{ccy}-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.OPEN,
                maker_leg=LegType.SPOT,
            )
        )
    incomplete = set()
    for row in history["orders"]:
        raw = row["state"]
        qty = Decimal(raw["filled_qty_base"])
        if qty <= 0:
            continue
        cid = raw["client_order_id"]
        fills = fills_by_order.get(cid, [])
        fill_qty = sum((f.fill_qty_base for f in fills), Decimal("0"))
        if fill_qty != qty or not fills:
            incomplete.add(cid)
        avg = (
            sum((f.fill_qty_base * f.fill_price for f in fills), Decimal("0")) / fill_qty
            if fill_qty == qty
            else Decimal(raw["avg_fill_price"])
        )
        inst_type = InstrumentType(raw["inst_type"])
        leg = LegType.PERP if inst_type == InstrumentType.PERP else LegType.SPOT
        role = LegRole.TAKER if leg == LegType.PERP else LegRole.MAKER
        order = OrderState(
            client_order_id=cid,
            exchange_order_id=raw["exchange_order_id"],
            venue=VenueId(raw["venue"]),
            symbol=raw["symbol"],
            inst_type=inst_type,
            side=OrderSide(raw["side"]),
            order_type=OrderType(raw["order_type"]),
            price=Decimal(raw["price"]) if raw["price"] else None,
            qty_base=Decimal(raw["qty_base"]),
            filled_qty_base=qty,
            avg_fill_price=avg,
            fee_paid=Decimal(raw["fee_paid"]),
            fee_ccy=raw["fee_ccy"],
            status=OrderStatus(raw["status"]),
            created_ts_ms=min((f.ts_ms for f in fills), default=raw["created_ts_ms"]),
            updated_ts_ms=raw["updated_ts_ms"],
        )
        orders.append(
            PersistedOrderRecord(
                row["task_id"],
                order,
                leg,
                role,
                OrderPurpose.TAKER if leg == LegType.PERP else OrderPurpose.MAKER,
            )
        )
        references[cid] = Decimal(row["reference_price"]) if row.get("reference_price") else None
    return tasks, orders, fills_by_order, references, incomplete


def _orders_from_local_cycles(
    tasks: list[TaskRecord],
    by_task: dict[str, list[PersistedOrderRecord]],
) -> list[PersistedOrderRecord]:
    """Fallback for venues without a position creation timestamp."""
    def start(t: TaskRecord) -> tuple[int, int]:
        first = min((r.order.created_ts_ms for r in by_task.get(t.task_id, [])), default=t.updated_ts_ms)
        return first, t.updated_ts_ms

    active: list[PersistedOrderRecord] = []
    opened = closed = Decimal("0")
    for task in sorted(tasks, key=start):
        records = by_task.get(task.task_id, [])
        spot = perp = Decimal("0")
        for rec in records:
            if rec.order.inst_type == InstrumentType.PERP:
                perp += rec.order.filled_qty_base
            else:
                spot += rec.order.filled_qty_base
        if task.action == ArbAction.CLOSE:
            closed += max(spot, perp)
            if task.state == TaskState.COMPLETED or (opened and closed >= opened * Decimal("0.95")):
                active.clear()
                opened = closed = Decimal("0")
        elif task.action == ArbAction.OPEN and records:
            if task.baseline_perp_base == 0 and task.baseline_captured_ts_ms:
                active.clear()
                opened = closed = Decimal("0")
            active.extend(records)
            opened += max(spot, perp)
    return active


def _orders_for_live_position(
    orders: list[PersistedOrderRecord],
    opened_ms: int,
    first_fill: dict[str, int],
) -> list[PersistedOrderRecord]:
    """Restrict both legs to this exchange position, even without a local CLOSE."""
    # An order may rest before the first fill or be cancelled long after it.
    def executed(rec: PersistedOrderRecord) -> int:
        return first_fill.get(rec.order.client_order_id, rec.order.created_ts_ms)

    # OKX can timestamp the first swap trade 1 ms before position creation.
    # Only that opening hedge may bring its preceding spot maker into scope.
    perps = [rec for rec in orders if rec.order.inst_type == InstrumentType.PERP]
    opening = [rec for rec in perps if executed(rec) == opened_ms]
    if not opening:
        opening = [
            rec for rec in perps
            if executed(rec) == opened_ms - 1 and rec.order.updated_ts_ms >= opened_ms
        ]
    if not opening:
        # Without individual fills, require the opening order to span creation.
        opening = [
            rec for rec in perps
            if rec.order.client_order_id not in first_fill
            and rec.order.created_ts_ms <= opened_ms <= rec.order.updated_ts_ms
        ]
    opening_tasks = {rec.task_id for rec in opening}
    opening_ids = {rec.order.client_order_id for rec in opening}
    prior_swap = max(
        (executed(rec) for rec in perps
         if executed(rec) < opened_ms and rec.order.client_order_id not in opening_ids),
        default=0,
    )
    return [
        rec for rec in orders
        if executed(rec) >= opened_ms
        or rec.order.client_order_id in opening_ids
        or (
            rec.order.inst_type != InstrumentType.PERP
            and rec.task_id in opening_tasks
            and executed(rec) > prior_swap
            and executed(rec) >= opened_ms - 60_000
        )
    ]


def _serialize_premium_fields(stats: PremiumStats | None) -> dict[str, str | None]:
    if stats is None:
        return {
            "spot_price": None,
            "perp_price": None,
            "premium_pct": None,
            "premium_bps": None,
            "premium_24h_avg_pct": None,
            "premium_7d_avg_pct": None,
            "premium_7d_min_pct": None,
            "premium_7d_max_pct": None,
            "premium_7d_percentile": None,
        }
    return {
        "spot_price": dec_to_str(stats.spot_price),
        "perp_price": dec_to_str(stats.perp_price),
        "premium_pct": quantize_str(stats.current_premium_pct, 4),
        "premium_bps": quantize_str(stats.current_premium_bps, 2),
        "premium_24h_avg_pct": quantize_str(stats.avg_24h_pct, 4),
        "premium_7d_avg_pct": quantize_str(stats.avg_7d_pct, 4),
        "premium_7d_min_pct": quantize_str(stats.min_7d_pct, 4),
        "premium_7d_max_pct": quantize_str(stats.max_7d_pct, 4),
        "premium_7d_percentile": quantize_str(stats.percentile_7d, 1),
    }


def _serialize_account_health(
    venue: VenueId,
    health: AccountHealth | None,
    *,
    credentials_configured: bool,
    error: str | None = None,
) -> AccountHealthResponse:
    if health is None:
        return AccountHealthResponse(
            venue=venue.value,
            credentials_configured=credentials_configured,
            error=error,
        )
    return AccountHealthResponse(
        venue=venue.value,
        total_equity_usd=quantize_str(health.total_equity_usd, 2),
        available_margin_usd=quantize_str(health.available_margin_usd, 2),
        maintenance_margin_usd=quantize_str(health.maintenance_margin_usd, 2),
        margin_ratio=(
            quantize_str(health.margin_ratio, 4)
            if health.margin_ratio is not None
            else None
        ),
        adjusted_equity_usd=quantize_str(health.adjusted_equity_usd, 2),
        initial_margin_usd=quantize_str(health.initial_margin_usd, 2),
        order_frozen_margin_usd=quantize_str(health.order_frozen_margin_usd, 2),
        position_notional_usd=quantize_str(health.position_notional_usd, 2),
        unrealized_pnl_usd=quantize_str(health.unrealized_pnl_usd, 2),
        isolated_equity_usd=quantize_str(health.isolated_equity_usd, 2),
        credentials_configured=credentials_configured,
        ts_ms=health.ts_ms,
    )


def _serialize_direction_capacity(cap: DirectionCapacityEstimate) -> DirectionCapacityResponse:
    return DirectionCapacityResponse(
        direction=cap.direction,
        gross_max_new_usdt=quantize_str(cap.gross_max_new_usdt, 2) or "0.00",
        net_max_new_usdt=quantize_str(cap.net_max_new_usdt, 2) or "0.00",
        bottleneck_key=cap.bottleneck_key,
        bottleneck_label=cap.bottleneck_label,
        per_usdt_margin_cost=quantize_str(cap.per_usdt_margin_cost, 4) or "0.0000",
        per_usdt_mmr_add=quantize_str(cap.per_usdt_mmr_add, 4) or "0.0000",
        projected_total_arb_usdt=quantize_str(cap.projected_total_arb_usdt, 2) or "0.00",
        projected_margin_ratio=quantize_str(cap.projected_margin_ratio, 2),
        projected_imr_utilization_pct=quantize_str(cap.projected_imr_utilization_pct, 1)
        or "0.0",
        projected_arb_leverage=quantize_str(cap.projected_arb_leverage, 2) or "0.00",
        constraints=[
            CapacityConstraintResponse(
                key=c.key,
                label=c.label,
                max_new_notional_usdt=quantize_str(c.max_new_notional_usdt, 2) or "0.00",
                is_bottleneck=c.is_bottleneck,
                detail=c.detail,
            )
            for c in cap.constraints
        ],
    )


def _serialize_capital_params(params: CapitalSizingParams) -> CapitalSizingParamsResponse:
    return CapitalSizingParamsResponse(
        target_margin_ratio=quantize_str(params.target_margin_ratio, 2) or "2.00",
        planned_perp_leverage=dec_to_str(params.planned_perp_leverage) or "3",
        planned_margin_leverage=dec_to_str(params.planned_margin_leverage) or "3",
        reserve_margin_pct=dec_to_str(params.reserve_margin_pct) or "10",
        spot_collateral_discount=dec_to_str(params.spot_collateral_discount) or "0.85",
        assumed_perp_mmr_pct=dec_to_str(params.assumed_perp_mmr_pct),
        assumed_margin_mmr_pct=dec_to_str(params.assumed_margin_mmr_pct),
        stress_price_move_pct=dec_to_str(params.stress_price_move_pct) or "30",
        stress_basis_shock_pct=dec_to_str(params.stress_basis_shock_pct) or "2",
        max_arb_leverage_cap=dec_to_str(params.max_arb_leverage_cap),
    )


def serialize_account_capital_monitor(
    snapshot: AccountCapitalSnapshot,
    *,
    env: Environment,
    simulated: bool,
    warning: str | None = None,
) -> AccountCapitalMonitorResponse:
    """Serialize pure-Decimal `AccountCapitalSnapshot` into JSON-safe string response."""
    return AccountCapitalMonitorResponse(
        venue=snapshot.venue.value,
        env=env.value,
        simulated=simulated,
        credentials_configured=True,
        account_mode=snapshot.account_mode.value,
        account_mode_label=snapshot.account_mode_label,
        liquidation_margin_ratio=quantize_str(snapshot.liquidation_margin_ratio, 2) or "1.00",
        safety_level=snapshot.safety_level,
        safety_label=snapshot.safety_label,
        safety_reasons=list(snapshot.safety_reasons),
        total_equity_usd=quantize_str(snapshot.total_equity_usd, 2),
        adjusted_equity_usd=quantize_str(snapshot.adjusted_equity_usd, 2),
        collateral_haircut_usd=quantize_str(snapshot.collateral_haircut_usd, 2),
        collateral_ratio_pct=quantize_str(snapshot.collateral_ratio_pct, 1),
        available_margin_usd=quantize_str(snapshot.available_margin_usd, 2),
        initial_margin_usd=quantize_str(snapshot.initial_margin_usd, 2),
        maintenance_margin_usd=quantize_str(snapshot.maintenance_margin_usd, 2),
        order_frozen_margin_usd=quantize_str(snapshot.order_frozen_margin_usd, 2),
        margin_ratio=quantize_str(snapshot.margin_ratio, 2),
        imr_utilization_pct=quantize_str(snapshot.imr_utilization_pct, 1),
        mmr_utilization_pct=quantize_str(snapshot.mmr_utilization_pct, 1),
        liquidation_buffer_usd=quantize_str(snapshot.liquidation_buffer_usd, 2),
        liquidation_drawdown_pct=quantize_str(snapshot.liquidation_drawdown_pct, 1),
        reserve_margin_usd=quantize_str(snapshot.reserve_margin_usd, 2),
        deployable_margin_usd=quantize_str(snapshot.deployable_margin_usd, 2),
        free_usdt_usd=quantize_str(snapshot.free_usdt_usd, 2),
        total_spot_long_usd=quantize_str(snapshot.total_spot_long_usd, 2),
        total_spot_liability_usd=quantize_str(snapshot.total_spot_liability_usd, 2),
        total_perp_notional_usd=quantize_str(snapshot.total_perp_notional_usd, 2),
        total_arb_notional_usd=quantize_str(snapshot.total_arb_notional_usd, 2),
        gross_exposure_usd=quantize_str(snapshot.gross_exposure_usd, 2),
        net_delta_usd=quantize_str(snapshot.net_delta_usd, 2),
        abs_net_delta_usd=quantize_str(snapshot.abs_net_delta_usd, 2),
        arb_leverage=quantize_str(snapshot.arb_leverage, 2),
        gross_leverage=quantize_str(snapshot.gross_leverage, 2),
        net_delta_leverage=quantize_str(snapshot.net_delta_leverage, 2),
        liability_leverage=quantize_str(snapshot.liability_leverage, 2),
        empirical_portfolio_mmr_pct=quantize_str(snapshot.empirical_portfolio_mmr_pct, 2),
        empirical_portfolio_imr_pct=quantize_str(snapshot.empirical_portfolio_imr_pct, 2),
        effective_perp_mmr_pct=quantize_str(snapshot.effective_perp_mmr_pct, 2),
        effective_margin_mmr_pct=quantize_str(snapshot.effective_margin_mmr_pct, 2),
        mmr_rate_source=snapshot.mmr_rate_source,
        active_open_tasks_remaining_usdt=quantize_str(
            snapshot.active_open_tasks_remaining_usdt, 2
        )
        or "0.00",
        max_survivable_pump_pct=quantize_str(snapshot.max_survivable_pump_pct, 1),
        suggested_deleverage_usdt=quantize_str(snapshot.suggested_deleverage_usdt, 2) or "0.00",
        negative_capacity=_serialize_direction_capacity(snapshot.negative_capacity),
        positive_capacity=_serialize_direction_capacity(snapshot.positive_capacity),
        stress_scenarios=[
            StressScenarioResponse(
                label=s.label,
                price_move_pct=dec_to_str(s.price_move_pct) or "0",
                basis_shock_pct=dec_to_str(s.basis_shock_pct) or "0",
                projected_adjusted_equity_usd=quantize_str(
                    s.projected_adjusted_equity_usd, 2
                )
                or "0.00",
                projected_mmr_usd=quantize_str(s.projected_mmr_usd, 2) or "0.00",
                projected_margin_ratio=quantize_str(s.projected_margin_ratio, 2),
                survives=s.survives,
                status=s.status,
            )
            for s in snapshot.stress_scenarios
        ],
        params=_serialize_capital_params(snapshot.params),
        ts_ms=snapshot.ts_ms,
        warning=warning,
    )


def unconfigured_account_capital_monitor(
    *,
    venue: VenueId,
    account_mode: AccountMode,
    env: Environment,
    simulated: bool,
    params: CapitalSizingParams | None = None,
    error: str | None = None,
    credentials_configured: bool = False,
) -> AccountCapitalMonitorResponse:
    """Return an empty/error capital monitor response when credentials or health are unavailable."""
    mode_label = (
        "统一账户 PAPI"
        if venue == VenueId.BINANCE and account_mode == AccountMode.PORTFOLIO_MARGIN
        else "经典分仓 Classic"
        if venue == VenueId.BINANCE
        else "组合保证金"
        if account_mode == AccountMode.PORTFOLIO_MARGIN
        else "单币种全仓"
        if account_mode == AccountMode.UNIFIED_SINGLE_CCY
        else "跨币种全仓"
    )
    eff_params = params or CapitalSizingParams()
    return AccountCapitalMonitorResponse(
        venue=venue.value,
        env=env.value,
        simulated=simulated,
        credentials_configured=credentials_configured,
        account_mode=account_mode.value,
        account_mode_label=mode_label,
        liquidation_margin_ratio=(
            "1.05"
            if venue == VenueId.BINANCE and account_mode == AccountMode.PORTFOLIO_MARGIN
            else "1.00"
        ),
        safety_level="unknown",
        safety_label="未连接" if not credentials_configured else "读取失败",
        safety_reasons=[error] if error else [],
        params=_serialize_capital_params(eff_params),
        ts_ms=now_ms(),
        error=error,
    )


def aggregate_arb_portfolio(
    *,
    venue: VenueId = VenueId.OKX,
    env: Environment,
    simulated: bool,
    health: AccountHealth | None,
    balances: dict[str, SpotBalanceSnapshot],
    swap_positions: list[PerpPositionSnapshot],
    funding_map: dict[str, FundingSnapshot],
    borrow_map: dict[str, BorrowRateSnapshot],
    fallback_prices: dict[str, Decimal] | None = None,
    premium_map: dict[str, PremiumStats] | None = None,
    delta_warning_usdt: Decimal = Decimal("500"),
    credentials_configured: bool = True,
    risk_monitor_enabled: bool = False,
    warning: str | None = None,
    ts_ms: int | None = None,
    account_mode: AccountMode | None = None,
    active_open_tasks_remaining_usdt: Decimal = Decimal("0"),
    instrument_min_usdt_map: dict[str, tuple[Decimal, Decimal]] | None = None,
) -> PortfolioSummaryResponse:
    """Pair single-venue Spot/Margin balances with USDT perp positions and evaluate delta & APR."""
    pos_by_base: dict[str, PerpPositionSnapshot] = {}
    for pos in swap_positions:
        if pos.position_base != Decimal("0"):
            pos_by_base[pos.base_ccy.upper()] = pos

    target_bases: set[str] = set(pos_by_base.keys())
    for ccy, bal in balances.items():
        up_ccy = ccy.upper()
        if up_ccy in _STABLECOINS:
            continue
        if bal.liability_base > Decimal("0") or bal.equity_base != Decimal("0"):
            target_bases.add(up_ccy)

    pairs: list[PortfolioPairResponse] = []
    cleanup_assets: list[str] = []
    total_arb_notional = Decimal("0")
    total_net_delta_usdt = Decimal("0")
    total_abs_net_delta_usdt = Decimal("0")
    weighted_apr_numer = Decimal("0")
    weighted_apr_denom = Decimal("0")

    for base_ccy in sorted(target_bases):
        pos = pos_by_base.get(base_ccy)
        bal = balances.get(base_ccy)
        spot_symbol = format_spot_symbol(venue, base_ccy)
        perp_symbol = pos.symbol if pos is not None else format_perp_symbol(venue, base_ccy)

        spot_base = bal.equity_base if bal is not None else Decimal("0")
        spot_cash_base = bal.cash_balance_base if bal is not None else Decimal("0")
        spot_liability_base = bal.liability_base if bal is not None else Decimal("0")
        spot_equity_usd = bal.equity_usd if bal is not None else Decimal("0")

        perp_base = pos.position_base if pos is not None else Decimal("0")
        perp_avg_price = pos.avg_price if pos is not None else Decimal("0")
        perp_upl = pos.unrealized_pnl_usd if pos is not None else Decimal("0")

        funding = funding_map.get(perp_symbol)
        borrow = borrow_map.get(base_ccy)

        mark_price = pos.mark_price if pos is not None else Decimal("0")
        if mark_price <= Decimal("0") and funding is not None:
            if funding.mark_price is not None and funding.mark_price > Decimal("0"):
                mark_price = funding.mark_price
            elif funding.index_price is not None and funding.index_price > Decimal("0"):
                mark_price = funding.index_price
        if mark_price <= Decimal("0") and fallback_prices:
            fb = fallback_prices.get(base_ccy)
            if fb is not None and fb > Decimal("0"):
                mark_price = fb
        if (
            mark_price <= Decimal("0")
            and spot_base != Decimal("0")
            and spot_equity_usd != Decimal("0")
        ):
            mark_price = abs(spot_equity_usd / spot_base)
        if mark_price <= Decimal("0") and perp_avg_price > Decimal("0"):
            mark_price = perp_avg_price

        net_delta_base = spot_base + perp_base
        net_delta_usdt = net_delta_base * mark_price
        abs_net_delta_usdt = abs(net_delta_usdt)
        delta_warning = abs_net_delta_usdt > delta_warning_usdt or (mark_price <= 0 and net_delta_base != 0)
        position_status = (
            "single_leg" if (spot_base == 0) != (perp_base == 0)
            else "same_direction" if spot_base * perp_base > 0 else "paired"
        )
        position_warning = None
        if position_status != "paired":
            # A missing price cannot prove the position is immaterial.
            threshold = SINGLE_LEG_IGNORE_USDT if position_status == "single_leg" else Decimal("1")
            delta_warning = abs_net_delta_usdt >= threshold or mark_price <= 0
            position_warning = (
                f"{base_ccy} {'单腿余仓，未对冲' if position_status == 'single_leg' else '双腿同向，未对冲'}："
                f"现货 {spot_base}，永续 {perp_base}，净敞口 {net_delta_base} 币"
                + (f"（{abs_net_delta_usdt:.2f} U）" if mark_price > 0 else "（价格未知，待核验）")
            )
        elif delta_warning:
            valuation = f"{abs_net_delta_usdt:.2f} U" if mark_price > 0 else "价格未知，待核验"
            position_warning = f"{base_ccy} 双腿数量不匹配，净敞口 {net_delta_base} 币（{valuation}）"

        if perp_base < Decimal("0") or (perp_base == Decimal("0") and spot_base >= Decimal("0")):
            direction = "positive"
        else:
            direction = "negative"

        funding_rate_pct = funding.funding_rate * _PCT_MULTIPLIER if funding is not None else None
        predicted_rate_pct = (
            funding.predicted_rate * _PCT_MULTIPLIER
            if funding is not None and funding.predicted_rate is not None
            else None
        )

        if funding is not None and perp_base != 0:
            funding_apr = (
                funding.annualized_apr_pct
                if direction == "positive"
                else -funding.annualized_apr_pct
            )
        else:
            funding_apr = None

        if borrow is not None and (direction == "negative" or spot_liability_base > Decimal("0")):
            borrow_apr = borrow.annualized_apr_pct
        else:
            borrow_apr = Decimal("0")

        net_apr = (funding_apr - borrow_apr) if funding_apr is not None else None
        is_rate_inverted = net_apr is not None and net_apr < Decimal("0")

        max_leg_base = max(abs(spot_base), abs(perp_base))
        arb_notional = (
            max_leg_base * mark_price if mark_price > Decimal("0") else abs(spot_equity_usd)
        )
        if spot_base * perp_base < Decimal("0"):
            close_qty = min(abs(spot_base), abs(perp_base))
        else:
            close_qty = Decimal("0")

        total_arb_notional += arb_notional
        total_net_delta_usdt += net_delta_usdt
        total_abs_net_delta_usdt += abs_net_delta_usdt
        if venue == VenueId.OKX:
            min_bounds = (
                instrument_min_usdt_map.get(base_ccy)
                if instrument_min_usdt_map is not None
                else None
            )
            spot_min_u = min_bounds[0] if min_bounds is not None else None
            perp_min_u = min_bounds[1] if min_bounds is not None else None
            if is_cleanup_candidate(
                spot_base,
                spot_liability_base,
                perp_base,
                mark_price,
                spot_min_usdt=spot_min_u,
                perp_min_usdt=perp_min_u,
            ):
                cleanup_assets.append(base_ccy)
        # Keep actual account totals, but omit immaterial single-leg rows and patrol alarms.
        if is_ignored_single_leg(spot_base, perp_base, mark_price):
            continue
        if net_apr is not None and arb_notional > Decimal("0"):
            weighted_apr_numer += arb_notional * net_apr
            weighted_apr_denom += arb_notional

        prem_fields = _serialize_premium_fields(
            premium_map.get(base_ccy) if premium_map is not None else None
        )
        pairs.append(
            PortfolioPairResponse(
                base_ccy=base_ccy,
                spot_symbol=spot_symbol,
                perp_symbol=perp_symbol,
                direction=direction,
                spot_base=dec_to_str(spot_base) or "0",
                spot_cash_base=dec_to_str(spot_cash_base) or "0",
                spot_liability_base=dec_to_str(spot_liability_base) or "0",
                spot_equity_usd=quantize_str(spot_equity_usd, 2) or "0.00",
                spot_notional_usdt=(quantize_str(spot_base * mark_price, 2)
                                    if mark_price > 0 else "0.00" if spot_base == 0 else None),
                spot_liability_usdt=(quantize_str(spot_liability_base * mark_price, 2)
                                     if mark_price > 0 else "0.00" if spot_liability_base == 0 else None),
                perp_notional_usdt=(quantize_str(perp_base * mark_price, 2)
                                    if mark_price > 0 else "0.00" if perp_base == 0 else None),
                perp_base=dec_to_str(perp_base) or "0",
                perp_avg_price=dec_to_str(perp_avg_price) or "0",
                mark_price=dec_to_str(mark_price) or "0",
                perp_unrealized_pnl_usd=quantize_str(perp_upl, 2) or "0.00",
                net_delta_base=dec_to_str(net_delta_base) or "0",
                net_delta_usdt=quantize_str(net_delta_usdt, 2) or "0.00",
                abs_net_delta_usdt=quantize_str(abs_net_delta_usdt, 2) or "0.00",
                delta_warning=delta_warning,
                position_status=position_status,
                position_warning=position_warning,
                funding_rate=dec_to_str(funding.funding_rate) if funding is not None else None,
                funding_rate_pct=quantize_str(funding_rate_pct, 4),
                predicted_rate=(
                    dec_to_str(funding.predicted_rate)
                    if funding is not None and funding.predicted_rate is not None
                    else None
                ),
                predicted_rate_pct=quantize_str(predicted_rate_pct, 4),
                interval_hours=dec_to_str(funding.interval_hours) if funding is not None else None,
                next_funding_ts_ms=funding.next_funding_ts_ms if funding is not None else None,
                borrow_apr_pct=quantize_str(borrow_apr, 2) or "0.00",
                funding_apr_pct=quantize_str(funding_apr, 2),
                net_apr_pct=quantize_str(net_apr, 2),
                is_rate_inverted=is_rate_inverted,
                arb_notional_usdt=quantize_str(arb_notional, 2) or "0.00",
                recommended_close_qty_base=dec_to_str(close_qty) or "0",
                paired_annual_income_usdt=(
                    dec_to_str(close_qty * mark_price * net_apr / 100)
                    if close_qty > 0 and mark_price > 0 and net_apr is not None
                    and (not spot_liability_base or (borrow is not None and borrow.rate_confirmed))
                    else None
                ),
                position_created_ts_ms=(pos.created_ts_ms if pos is not None else None),
                **prem_fields,
            )
        )

    weighted_net_apr = (
        weighted_apr_numer / weighted_apr_denom if weighted_apr_denom > Decimal("0") else None
    )

    health_resp = _serialize_account_health(
        venue,
        health,
        credentials_configured=credentials_configured,
        error=warning,
    )
    eff_mode = account_mode or (
        AccountMode.PORTFOLIO_MARGIN
        if venue == VenueId.BINANCE
        else AccountMode.UNIFIED_MULTI_CCY
    )
    capital_resp: AccountCapitalMonitorResponse | None = None
    if health is not None:
        cap_snap = analyze_account_capital(
            venue=venue,
            account_mode=eff_mode,
            health=health,
            balances=balances,
            swap_positions=swap_positions,
            params=CapitalSizingParams(),
            active_open_tasks_remaining_usdt=active_open_tasks_remaining_usdt,
            fallback_prices=fallback_prices,
        )
        capital_resp = serialize_account_capital_monitor(
            cap_snap,
            env=env,
            simulated=simulated,
            warning=warning,
        )

    return PortfolioSummaryResponse(
        venue=venue.value,
        env=env.value,
        simulated=simulated,
        account_health=health_resp,
        capital_monitor=capital_resp,
        pairs=pairs,
        cleanup_assets=cleanup_assets,
        total_arb_notional_usdt=quantize_str(total_arb_notional, 2) or "0.00",
        total_net_delta_usdt=quantize_str(total_net_delta_usdt, 2) or "0.00",
        total_abs_net_delta_usdt=quantize_str(total_abs_net_delta_usdt, 2) or "0.00",
        weighted_net_apr_pct=quantize_str(weighted_net_apr, 2),
        risk_monitor_enabled=risk_monitor_enabled,
        ts_ms=ts_ms if ts_ms is not None else now_ms(),
        warning=warning,
    )


@dataclass(frozen=True, slots=True)
class PortfolioInputs:
    """Everything the last full read used, so live prices can be applied without reading again."""

    ts_ms: int  # when the account read started
    health: AccountHealth
    balances: dict[str, SpotBalanceSnapshot]
    positions: list[PerpPositionSnapshot]
    funding: dict[str, FundingSnapshot]
    borrow: dict[str, BorrowRateSnapshot]
    fallback_prices: dict[str, Decimal]
    premium: dict[str, PremiumStats]
    minimums: dict[str, tuple[Decimal, Decimal]]
    entry_orders: dict[tuple[str, str], list[PersistedOrderRecord] | Exception]
    open_tasks_usdt: Decimal


VenueGateway = OkxExchangeGateway | BinanceExchangeGateway


class VenuePortfolioService:
    """Single-venue account health, portfolio pairing, scanner, and risk patrol service."""

    def __init__(
        self,
        *,
        venue: VenueId = VenueId.OKX,
        account_mode: AccountMode | None = None,
        env: Environment,
        simulated: bool,
        credentials_provider: Callable[[], ExchangeCredentials],
        notifier: BaseNotifier | None = None,
        gateway_factory: Callable[
            [ExchangeConfig, ExchangeCredentials, AsyncEventBus], Any
        ]
        | None = None,
        risk_alert_enabled: bool = False,
        risk_check_interval_sec: float = 60.0,
        min_margin_ratio_alert: Decimal = Decimal("1.60"),
        inverted_rate_checks_threshold: int = 3,
        alert_cooldown_sec: float = 900.0,
        cache_ttl_sec: float = 5.0,
        premium_history_cache_ttl_sec: float = 60.0,
        rate_limiter: OkxRateLimiter | None = None,
        state_store: SqliteStateStore | None = None,
        market_snipe_store: MarketSnipeStore | None = None,
    ) -> None:
        self.venue = venue
        self.account_mode = account_mode or (
            AccountMode.PORTFOLIO_MARGIN
            if venue == VenueId.BINANCE
            else AccountMode.UNIFIED_MULTI_CCY
        )
        self.env = env
        self.simulated = simulated
        self._credentials_provider = credentials_provider
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self.push = notifier if isinstance(notifier, PushCenter) else PushCenter(notifier)
        # Set by the app: squares interest drift, and reports what a running task may leave open.
        self.drift_handler: Callable[[Any, Decimal | None], Awaitable[str]] | None = None
        self.exposure_allowances: Callable[[], dict[str, Any]] = dict
        # Whether a borrow task is about to buy the hedge this coin lacks.
        self.hedges_by_itself: Callable[[str], bool] = lambda ccy: False
        self._gateway_factory = gateway_factory or create_gateway
        self.rate_limiter = rate_limiter
        self.state_store = state_store
        self.market_snipe_store = market_snipe_store
        self.risk_alert_enabled = risk_alert_enabled
        self.risk_check_interval_sec = risk_check_interval_sec
        self.min_margin_ratio_alert = min_margin_ratio_alert
        self.inverted_rate_checks_threshold = max(1, inverted_rate_checks_threshold)
        self.alert_cooldown_sec = alert_cooldown_sec
        self.cache_ttl_sec = cache_ttl_sec
        self.premium_history_cache_ttl_sec = premium_history_cache_ttl_sec

        self._bus = AsyncEventBus()
        self._gateway: VenueGateway | None = None
        self._market_gateway: VenueGateway | None = None
        self._gateway_lock = asyncio.Lock()
        self._market_gateway_lock = asyncio.Lock()
        self._monitor_task: asyncio.Task[None] | None = None
        self._exposure_monitor_task: asyncio.Task[None] | None = None

        self._reverse_capacity = OkxReverseCapacity()
        self._scan_margin = OkxScanMargin()
        self._portfolio_account = None
        self.live_inputs: PortfolioInputs | None = None
        # Set by the app: recorded account bills, so details need not page through the exchange.
        self.ledger: Any = None
        self._cached_portfolio: PortfolioSummaryResponse | None = None
        self._cached_portfolio_mono: float = 0.0
        self._cached_portfolio_has_snipe_store: bool = False
        self._cached_health: AccountHealthResponse | None = None
        self._cached_health_mono: float = 0.0
        self._cached_raw_account: (
            tuple[
                float,
                AccountHealth,
                dict[str, SpotBalanceSnapshot],
                list[PerpPositionSnapshot],
            ]
            | None
        ) = None
        self._cached_borrow_map: dict[str, BorrowRateSnapshot] = {}
        self.capital_cache_ttl_sec: float = 3.0
        self._premium_history_cache: dict[
            tuple[str, str, str], tuple[float, PremiumHistorySeries]
        ] = {}
        self._funding_history_cache: dict[str, tuple[float, list[FundingHistoryPoint]]] = {}
        self._account_fee_cache: tuple[float, AccountFeeRates] | None = None
        self.funding_history_cache_ttl_sec: float = 60.0
        self.account_fee_cache_ttl_sec: float = 300.0

        self._inverted_streaks: dict[str, int] = {}
        self._last_alert_mono: dict[str, float] = {}

    def _has_credentials(self) -> bool:
        creds = self._credentials_provider()
        if self.venue == VenueId.BINANCE:
            return bool(creds.api_key and creds.api_secret)
        return bool(creds.api_key and creds.api_secret and creds.passphrase)

    def _invoke_gateway_factory(
        self, cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> Any:
        if self.rate_limiter is not None:
            try:
                sig = inspect.signature(self._gateway_factory)
                if "rate_limiter" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    return self._gateway_factory(cfg, creds, bus, rate_limiter=self.rate_limiter)
            except (TypeError, ValueError):
                pass
        return self._gateway_factory(cfg, creds, bus)

    async def _get_gateway(self) -> VenueGateway:
        if self._gateway is None:
            creds = self._credentials_provider()
            cfg = ExchangeConfig(venue=self.venue, account_mode=self.account_mode)
            self._gateway = self._invoke_gateway_factory(cfg, creds, self._bus)
            await self._gateway.connect()
        return self._gateway

    async def _get_market_gateway(self) -> VenueGateway:
        """Public live data never inherits trading keys or testnet/simulated flags."""
        if self._market_gateway is None:
            async with self._market_gateway_lock:
                if self._market_gateway is None:
                    gateway = self._invoke_gateway_factory(
                        ExchangeConfig(venue=self.venue, account_mode=self.account_mode),
                        ExchangeCredentials("", "", simulated=False),
                        AsyncEventBus(),
                    )
                    await gateway.connect()
                    self._market_gateway = gateway
        return self._market_gateway

    async def _get_7d_stats_cached(
        self,
        market: VenueGateway,
        spot_symbol: str,
        perp_symbol: str,
        spot_price: Decimal | None,
        perp_price: Decimal | None,
    ) -> PremiumStats | None:
        key = (spot_symbol.upper(), perp_symbol.upper(), "7d")
        now_mono = time.monotonic()
        cached = self._premium_history_cache.get(key)
        if cached is not None and (now_mono - cached[0]) < self.premium_history_cache_ttl_sec:
            return summarize_7d_premium(
                cached[1].points,
                spot_price=spot_price,
                perp_price=perp_price,
            )

        series = await fetch_premium_history(
            market,
            spot_symbol=key[0],
            perp_symbol=key[1],
            window="7d",
            spot_price=spot_price,
            perp_price=perp_price,
        )
        self._premium_history_cache[key] = (time.monotonic(), series)
        return summarize_7d_premium(
            series.points,
            spot_price=spot_price,
            perp_price=perp_price,
        )

    async def start(self) -> None:
        if self._exposure_monitor_task is None or self._exposure_monitor_task.done():
            self._exposure_monitor_task = asyncio.create_task(
                self._exposure_monitor_loop(), name=f"{self.venue.value}-exposure-monitor",
            )
        if self.risk_alert_enabled and (self._monitor_task is None or self._monitor_task.done()):
            self._monitor_task = asyncio.create_task(
                self._risk_monitor_loop(),
                name=f"{self.venue.value}-portfolio-risk-monitor",
            )

    async def close(self) -> None:
        if self._exposure_monitor_task is not None:
            self._exposure_monitor_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._exposure_monitor_task
            self._exposure_monitor_task = None
        if self._monitor_task is not None and not self._monitor_task.done():
            self._monitor_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._monitor_task
        self._monitor_task = None
        if self._gateway is not None:
            with suppress(Exception):
                await self._gateway.close()
            self._gateway = None
        if self._market_gateway is not None:
            await self._market_gateway.close()
            self._market_gateway = None

    def set_risk_monitor(self, enabled: bool) -> bool:
        self.risk_alert_enabled = enabled
        if enabled:
            if self._monitor_task is None or self._monitor_task.done():
                self._monitor_task = asyncio.create_task(
                    self._risk_monitor_loop(), name="okx-portfolio-risk-monitor"
                )
        elif self._monitor_task is not None and not self._monitor_task.done():
            self._monitor_task.cancel()
            self._monitor_task = None
        return self.risk_alert_enabled

    async def get_account_health(self, *, force_refresh: bool = False) -> AccountHealthResponse:
        venue_label = self.venue.value.upper()
        if not self._has_credentials():
            return AccountHealthResponse(
                venue=self.venue.value,
                credentials_configured=False,
                error=f"{venue_label} API credentials are not configured in .env",
            )
        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._cached_health is not None
            and (now_mono - self._cached_health_mono) < self.cache_ttl_sec
        ):
            return self._cached_health

        async with self._gateway_lock:
            gw = await self._get_gateway()
            try:
                health = await gw.get_account_health()
                resp = _serialize_account_health(
                    self.venue,
                    health,
                    credentials_configured=True,
                )
            except Exception as exc:
                logger.warning(f"Failed fetching {venue_label} account health: {exc}")
                resp = AccountHealthResponse(
                    venue=self.venue.value,
                    credentials_configured=True,
                    error=str(exc),
                )
            self._cached_health = resp
            self._cached_health_mono = time.monotonic()
            return resp

    async def get_account_capital_snapshot(
        self,
        *,
        params: CapitalSizingParams | None = None,
        active_open_tasks_remaining_usdt: Decimal = Decimal("0"),
        force_refresh: bool = True,
    ) -> AccountCapitalMonitorResponse:
        eff_params = validate_capital_sizing_params(params or CapitalSizingParams())
        venue_label = self.venue.value.upper()
        if not self._has_credentials():
            return unconfigured_account_capital_monitor(
                venue=self.venue,
                account_mode=self.account_mode,
                env=self.env,
                simulated=self.simulated,
                params=eff_params,
                credentials_configured=False,
                error=f"{venue_label} API credentials are not configured in .env",
            )

        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._cached_raw_account is not None
            and (now_mono - self._cached_raw_account[0])
            < max(self.cache_ttl_sec, self.capital_cache_ttl_sec)
        ):
            _, health, balances, swap_positions = self._cached_raw_account
        else:
            async with self._gateway_lock:
                gw = await self._get_gateway()
                get_hb = getattr(gw, "get_account_health_and_balances", None)
                get_pos = getattr(gw, "get_all_swap_positions", None)
                if callable(get_hb) and callable(get_pos):
                    (health, balances), swap_positions = await asyncio.gather(
                        get_hb(),
                        get_pos(),
                    )
                else:
                    health = await gw.get_account_health()
                    balances = {}
                    swap_positions = []
                fetched_mono = time.monotonic()
                self._cached_raw_account = (fetched_mono, health, balances, swap_positions)
                self._cached_health = _serialize_account_health(
                    self.venue,
                    health,
                    credentials_configured=True,
                )
                self._cached_health_mono = fetched_mono

        cap_snap = analyze_account_capital(
            venue=self.venue,
            account_mode=self.account_mode,
            health=health,
            balances=balances,
            swap_positions=swap_positions,
            params=eff_params,
            active_open_tasks_remaining_usdt=active_open_tasks_remaining_usdt,
        )
        return serialize_account_capital_monitor(
            cap_snap,
            env=self.env,
            simulated=self.simulated,
        )

    async def get_portfolio_snapshot(
        self,
        *,
        force_refresh: bool = True,
        active_open_tasks_remaining_usdt: Decimal = Decimal("0"),
        state_store: SqliteStateStore | None = None,
        market_snipe_store: MarketSnipeStore | None = None,
    ) -> PortfolioSummaryResponse:
        venue_label = self.venue.value.upper()
        if not self._has_credentials():
            return aggregate_arb_portfolio(
                venue=self.venue,
                env=self.env,
                simulated=self.simulated,
                health=None,
                balances={},
                swap_positions=[],
                funding_map={},
                borrow_map={},
                credentials_configured=False,
                risk_monitor_enabled=self.risk_alert_enabled,
                warning=f"{venue_label} API credentials are not configured in .env",
            )

        eff_market_store = market_snipe_store or self.market_snipe_store
        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._cached_portfolio is not None
            and (now_mono - self._cached_portfolio_mono) < self.cache_ttl_sec
            and not (eff_market_store is not None and not self._cached_portfolio_has_snipe_store)
        ):
            return self._cached_portfolio

        async with self._gateway_lock:
            gw = await self._get_gateway()
            read_ts = now_ms()
            (health, balances), swap_positions = await asyncio.gather(
                gw.get_account_health_and_balances(),
                gw.get_all_swap_positions(),
            )
            self._cached_raw_account = (
                time.monotonic(),
                health,
                balances,
                swap_positions,
            )

            target_bases: set[str] = {p.base_ccy.upper() for p in swap_positions}
            for ccy, bal in balances.items():
                up_ccy = ccy.upper()
                if up_ccy not in _STABLECOINS and (bal.liability_base > 0 or bal.equity_base != 0):
                    target_bases.add(up_ccy)

            perp_symbols = sorted(
                {p.symbol for p in swap_positions}
                | {format_perp_symbol(self.venue, base) for base in target_bases}
            )
            funding_map: dict[str, FundingSnapshot] = {}
            borrow_map: dict[str, BorrowRateSnapshot] = {}
            fallback_prices: dict[str, Decimal] = {}
            premium_map: dict[str, PremiumStats] = {}

            if perp_symbols:
                market = await self._get_market_gateway()

                async def _safe_tickers(inst_type: InstrumentType) -> dict[str, TickerPriceSnapshot]:
                    with suppress(GatewayError):
                        return await market.get_tickers(inst_type)
                    return {}

                async def _safe_borrow_map() -> dict[str, BorrowRateSnapshot]:
                    with suppress(Exception):
                        if self.venue == VenueId.BINANCE:
                            return await gw.get_all_borrow_rates(assets=sorted(target_bases))  # type: ignore[call-arg]
                        return await gw.get_all_borrow_rates()
                    return {}

                funding_map, borrow_map, spot_tickers, swap_tickers = await asyncio.gather(
                    market.get_all_funding_snapshots(symbols=perp_symbols),
                    _safe_borrow_map(),
                    _safe_tickers(InstrumentType.SPOT),
                    _safe_tickers(InstrumentType.PERP),
                )
                self._cached_borrow_map = dict(borrow_map)

                pos_bases = {p.base_ccy.upper() for p in swap_positions}
                for base in target_bases - pos_bases:
                    spot_sym = format_spot_symbol(self.venue, base)
                    spot_tick = spot_tickers.get(spot_sym)
                    if spot_tick is not None and spot_tick.ref_price is not None:
                        fallback_prices[base] = spot_tick.ref_price
                        continue
                    with suppress(Exception):
                        book = await gw.get_orderbook(spot_sym, InstrumentType.SPOT, depth=1)
                        if book.mid_price is not None:
                            fallback_prices[base] = book.mid_price

                sem = asyncio.Semaphore(4)

                async def _enrich_pair_premium(base_ccy: str) -> None:
                    pos = next((p for p in swap_positions if p.base_ccy.upper() == base_ccy), None)
                    spot_symbol = format_spot_symbol(self.venue, base_ccy)
                    perp_symbol = (
                        pos.symbol if pos is not None else format_perp_symbol(self.venue, base_ccy)
                    )
                    spot_tick = spot_tickers.get(spot_symbol)
                    swap_tick = swap_tickers.get(perp_symbol)
                    spot_px = spot_tick.ref_price if spot_tick is not None else None
                    perp_px = swap_tick.ref_price if swap_tick is not None else None

                    stats: PremiumStats | None = None
                    if spot_symbol in spot_tickers:
                        async with sem:
                            with suppress(GatewayError):
                                stats = await self._get_7d_stats_cached(
                                    market, spot_symbol, perp_symbol, spot_px, perp_px
                                )
                    if stats is None and (spot_px is not None or perp_px is not None):
                        stats = summarize_7d_premium((), spot_price=spot_px, perp_price=perp_px)
                    if stats is not None:
                        premium_map[base_ccy] = stats

                await asyncio.gather(*(_enrich_pair_premium(base) for base in target_bases))

            instrument_min_usdt_map: dict[str, tuple[Decimal, Decimal]] = {}
            if self.venue == VenueId.OKX and target_bases:
                sem_meta = asyncio.Semaphore(4)

                async def _fetch_min_usdt(base_ccy: str) -> None:
                    spot_sym = format_spot_symbol(self.venue, base_ccy)
                    perp_sym = format_perp_symbol(self.venue, base_ccy)
                    pos_i = next((p for p in swap_positions if p.base_ccy.upper() == base_ccy), None)
                    bal_i = balances.get(base_ccy)
                    px_i = pos_i.mark_price if pos_i is not None and pos_i.mark_price > 0 else Decimal("0")
                    if px_i <= 0:
                        fb = fallback_prices.get(base_ccy)
                        if fb is not None and fb > 0:
                            px_i = fb
                    if px_i <= 0 and base_ccy in premium_map and premium_map[base_ccy].spot_price:
                        px_i = premium_map[base_ccy].spot_price or Decimal("0")
                    if px_i <= 0:
                        return
                    max_leg = max(
                        abs(bal_i.equity_base) if bal_i is not None else Decimal("0"),
                        bal_i.liability_base if bal_i is not None else Decimal("0"),
                        abs(pos_i.position_base) if pos_i is not None else Decimal("0"),
                    )
                    if max_leg * px_i > Decimal("50"):
                        return
                    async with sem_meta:
                        spot_m = perp_m = None
                        with suppress(Exception):
                            spot_m = await gw.get_instrument_meta(spot_sym, InstrumentType.SPOT)
                        with suppress(Exception):
                            perp_m = await gw.get_instrument_meta(perp_sym, InstrumentType.PERP)
                        instrument_min_usdt_map[base_ccy] = (
                            min_order_notional_usdt(spot_m, px_i),
                            min_order_notional_usdt(perp_m, px_i),
                        )

                await asyncio.gather(*(_fetch_min_usdt(base) for base in target_bases))

            summary = aggregate_arb_portfolio(
                venue=self.venue,
                env=self.env,
                simulated=self.simulated,
                health=health,
                balances=balances,
                swap_positions=swap_positions,
                funding_map=funding_map,
                borrow_map=borrow_map,
                fallback_prices=fallback_prices,
                premium_map=premium_map,
                credentials_configured=True,
                risk_monitor_enabled=self.risk_alert_enabled,
                account_mode=self.account_mode,
                active_open_tasks_remaining_usdt=active_open_tasks_remaining_usdt,
                instrument_min_usdt_map=instrument_min_usdt_map,
            )
            await self._enrich_portfolio_borrow_inventory(summary, gw)
            entry_orders = await self._load_entry_orders(
                summary,
                state_store=state_store or self.state_store,
                market_snipe_store=eff_market_store,
            )
            self.apply_entry_basis(summary, entry_orders)
            self.live_inputs = PortfolioInputs(
                ts_ms=read_ts, health=health, balances=balances, positions=swap_positions,
                funding={s: funding_map[s] for s in perp_symbols if s in funding_map},
                borrow={b: borrow_map[b] for b in target_bases if b in borrow_map},
                fallback_prices=fallback_prices, premium=premium_map,
                minimums=instrument_min_usdt_map, entry_orders=entry_orders,
                open_tasks_usdt=active_open_tasks_remaining_usdt,
            )
            self._portfolio_account = (health, balances, swap_positions)
            self._cached_portfolio = summary
            self._cached_portfolio_has_snipe_store = eff_market_store is not None
            summary.external_alerts_configured = self.push.configured
            self._cached_portfolio_mono = time.monotonic()
            self._cached_health = summary.account_health
            self._cached_health_mono = self._cached_portfolio_mono
            return summary

    async def portfolio_dashboard(self, summary, execution_policy, active_remaining):
        # Capture the exact unrounded portfolio inputs before any await. The
        # capital tab can refresh the raw account cache independently.
        account = self._portfolio_account if summary is self._cached_portfolio else None
        # Do not attach per-request projections to snapshots shared with the risk patrol.
        return await self._reverse_capacity.dashboard(
            self._gateway, summary.model_copy(deep=True), account, execution_policy, active_remaining
        )

    async def _load_entry_orders(
        self,
        summary: PortfolioSummaryResponse,
        *,
        state_store: SqliteStateStore | None,
        market_snipe_store: MarketSnipeStore | None,
    ) -> dict[tuple[str, str], list[PersistedOrderRecord] | Exception]:
        """Batch-load the audited entry orders of every pair once (zero N+1)."""
        found: dict[tuple[str, str], list[PersistedOrderRecord] | Exception] = {}
        pairs = summary.pairs
        if not pairs or (state_store is None and market_snipe_store is None):
            return found
        all_symbols = {s for p in pairs for s in (p.spot_symbol, p.perp_symbol)}
        all_ccys = {p.base_ccy.upper() for p in pairs}
        base_tasks: list[TaskRecord] = []
        base_orders: list[PersistedOrderRecord] = []
        base_fills: dict[str, int] = {}
        snipe_histories: dict[str, dict[str, Any]] = {}
        history_error: str | None = None

        try:
            if state_store is not None:
                base_tasks, base_orders, base_fills = await asyncio.gather(
                    state_store.list_task_records(limit=10001),
                    state_store.load_all_managed_orders(symbols=all_symbols, limit=10001),
                    state_store.first_fill_times(all_symbols),
                )
                if len(base_tasks) >= 10001 or len(base_orders) >= 10001:
                    raise ValueError("历史成交超过读取上限，开仓成本待核对")
            if market_snipe_store is not None:
                snipe_histories = await market_snipe_store.load_pairs_history(all_ccys)
        except Exception as exc:
            history_error = f"开仓账本读取失败：{exc}"

        for p in pairs:
            try:
                if history_error:
                    raise ValueError(history_error)
                pair_tasks = list(base_tasks)
                pair_orders = {r.order.client_order_id: r for r in base_orders}
                first_fill = base_fills
                snipe_hist = snipe_histories.get(p.base_ccy.upper())
                if snipe_hist:
                    mt, mo, fills, _, _ = _market_open_records(snipe_hist)
                    first_fill = base_fills | {cid: min(f.ts_ms for f in fs) for cid, fs in fills.items()}
                    pair_tasks.extend(mt)
                    pair_orders.update({r.order.client_order_id: r for r in mo})
                direction = ArbDirection(p.direction)
                symbols = {p.spot_symbol, p.perp_symbol}
                task_ids = {
                    t.task_id
                    for t in pair_tasks
                    if (t.spot_symbol in symbols or t.perp_symbol in symbols)
                    and t.direction in (None, direction)
                }
                records = [
                    r for r in pair_orders.values()
                    if r.task_id in task_ids and r.order.symbol in symbols and r.order.filled_qty_base
                ]
                if p.position_created_ts_ms:
                    records = _orders_for_live_position(records, p.position_created_ts_ms, first_fill)
                found[(p.perp_symbol, p.direction)] = records
            except Exception as exc:
                found[(p.perp_symbol, p.direction)] = exc
        return found

    @staticmethod
    def apply_entry_basis(
        summary: PortfolioSummaryResponse,
        entry_orders: dict[tuple[str, str], list[PersistedOrderRecord] | Exception],
    ) -> None:
        """Value each pair against its entry orders at the pair's current prices."""
        for p in summary.pairs:
            records = entry_orders.get((p.perp_symbol, p.direction))
            if records is None:
                continue
            try:
                if isinstance(records, Exception):
                    raise records
                fields = position_basis_fields(
                    orders=records,
                    direction=ArbDirection(p.direction),
                    spot_qty=Decimal(p.spot_base),
                    perp_qty=Decimal(p.perp_base),
                    spot_price=Decimal(p.spot_price) if p.spot_price else None,
                    perp_price=Decimal(p.perp_price) if p.perp_price else None,
                )
            except Exception as exc:
                fields = {
                    "entry_spot_vwap": None,
                    "entry_perp_vwap": None,
                    "entry_premium_pct": None,
                    "entry_premium_bps": None,
                    "entry_basis_pnl_usdt": None,
                    "basis_floating_pnl_usd": None,
                    "basis_pnl_scope": "unavailable",
                    "basis_coverage_pct": None,
                    "basis_pnl_note": f"开仓成本待核对：{exc}",
                }
            p.entry_spot_vwap = fields.get("entry_spot_vwap")
            p.entry_perp_vwap = fields.get("entry_perp_vwap")
            p.entry_premium_pct = fields.get("entry_premium_pct")
            p.entry_premium_bps = fields.get("entry_premium_bps")
            p.entry_basis_pnl_usdt = fields.get("entry_basis_pnl_usdt")
            p.basis_floating_pnl_usd = fields.get("basis_floating_pnl_usd")
            p.basis_pnl_scope = str(fields.get("basis_pnl_scope") or "unavailable")
            p.basis_coverage_pct = fields.get("basis_coverage_pct")
            p.basis_pnl_note = str(fields.get("basis_pnl_note") or "")

    async def _enrich_portfolio_borrow_inventory(self, summary, gateway):
        """Read account max-loan once for the displayed holdings, separately from debt.

        This is account capacity, affected by liquidity/margin/limits; it is not a
        measurement of the exchange's entire lending pool. Missing evidence stays null.
        """
        pairs = summary.pairs
        if not pairs:
            return
        if self.venue != VenueId.OKX:
            for pair in pairs:
                pair.borrow_inventory_status = "unavailable"
                pair.borrow_inventory_note = "该交易所暂未接入账户当前可借额度"
            return
        getter = getattr(gateway, "get_max_loan_detailed", None)
        if not callable(getter):
            return
        try:
            loans, errors = await getter([p.spot_symbol for p in pairs])
        except Exception as exc:
            logger.warning("持仓当前可借额度查询失败: {}", type(exc).__name__)
            for pair in pairs:
                pair.borrow_inventory_note = "账户可借额度查询失败，未核实；请稍后刷新"
            return
        checked = now_ms()
        for pair in pairs:
            qty = loans.get(pair.spot_symbol) if pair.spot_symbol not in errors else None
            if qty is None or not qty.is_finite() or qty < Decimal("0"):
                pair.borrow_inventory_note = "账户可借额度未核实，不能视为库存为 0"
                continue
            pair.borrow_available_base = dec_to_str(qty)
            pair.borrow_inventory_status = "zero" if qty == Decimal("0") else "available"
            pair.borrow_inventory_checked_ts_ms = checked
            pair.borrow_inventory_note = (
                "OKX 当前账户可借额度；受借币池流动性、账户保证金和限额影响，非平台借币池总库存"
            )
            price = Decimal(pair.spot_price or pair.mark_price or "0")
            if qty == Decimal("0"):
                pair.borrow_available_usdt = "0.00"
            elif price.is_finite() and price > Decimal("0"):
                value = qty * price
                pair.borrow_available_usdt = (
                    dec_to_str(value) if value < Decimal("0.01") else quantize_str(value, 2)
                )

    async def scan_opportunities(
        self,
        *,
        top: int = 15,
        min_volume: Decimal = Decimal("5000000"),
        direction: str = "all",
        holding_days: Decimal = Decimal("7"),
        only_borrowable: bool = False,
        min_borrow_usdt: Decimal | None = None,
        check_borrow_availability: bool = False,
        positive_collateral: str = "all",
        borrow_filter: str = "all",
        margin_context=None,
        plan_limits: PlanLimits = PlanLimits(),
        pin_grades: bool = False,
    ) -> list[ScanOpportunityResponse]:
        """``pin_grades`` lists every coin of grade A or better first, past ``top`` as well.
        Coins that lost the grade in the past 10 minutes follow them.

        Off by default: the automatic sniper starts its tasks in the order of these rows.
        """
        gw = await self._get_market_gateway()
        want_borrow_check = bool(
            only_borrowable
            or check_borrow_availability
            or (min_borrow_usdt is not None and min_borrow_usdt > Decimal("0"))
        )
        auth_gw: VenueGateway | None = None
        if (want_borrow_check or self.venue == VenueId.OKX) and not self.simulated and self._has_credentials():
            with suppress(Exception):
                auth_gw = await self._get_gateway()

        rank_margin = margin_context is not None and auth_gw is not None and self.venue == VenueId.OKX
        # Coins already held stay visible however thin their volume or low their place.
        held = await self._scan_margin.held_symbols(auth_gw) if rank_margin else frozenset()
        items = await scan_funding_opportunities(
            gw,
            venue=self.venue,
            min_volume_24h_usdt=min_volume,
            direction_filter=direction,
            top_n=None if rank_margin else top,
            round_trip_fee_bps=Decimal("0"),
            holding_days_assumption=holding_days,
            include_premium_history=margin_context is None,
            history_fetcher=lambda spot_sym, perp_sym, spot_px, perp_px: (
                self._get_7d_stats_cached(gw, spot_sym, perp_sym, spot_px, perp_px)
            ),
            only_borrowable=only_borrowable,
            min_borrow_usdt=min_borrow_usdt,
            check_borrow_availability=check_borrow_availability,
            auth_gateway=auth_gw,
            positive_collateral=positive_collateral,
            borrow_filter=borrow_filter,
            keep_symbols=held,
        )

        results: list[ScanOpportunityResponse] = []
        if rank_margin:
            ranked = await self._scan_margin.rank(items, gw, auth_gw, margin_context, plan_limits)
            if pin_grades:
                ranked = pin_top_grades(ranked)
        else:
            ranked = [None] * len(items)
        for idx, (row, item) in enumerate(zip(ranked, items), start=1):
            # A plan is only readable with every coin it adds to on the page.
            pinned = pin_grades and row is not None and row.pinned
            if idx > top and not pinned and (
                    row is None or (row.item.symbol not in held and not row.addition)):
                continue
            estimate = expected = step = outlook = rating = catch = None
            tiers = {}
            if row is not None:
                item, estimate, expected, step = row.item, row.estimate, row.expected, row.addition
                outlook, rating, catch = row.outlook, row.rating, row.catch
                if row.tier:
                    tiers = tier_fields(
                        row.tier, row.unit_usdt,
                        reverse=item.score.recommended_direction == ArbDirection.NEGATIVE)
            rate_pct = item.funding_rate * _PCT_MULTIPLIER
            pred_pct = (
                item.predicted_rate * _PCT_MULTIPLIER if item.predicted_rate is not None else None
            )
            prem_fields = _serialize_premium_fields(item.premium)
            results.append(
                ScanOpportunityResponse(
                    rank=idx,
                    maintenance_pct=(quantize_str((estimate.loan_rate + estimate.swap_rate) * 100)
                                     if estimate and estimate.loan_rate is not None and estimate.swap_rate is not None else None),
                    loan_mm_pct=(quantize_str(estimate.loan_rate * 100)
                                 if estimate and estimate.loan_rate is not None else None),
                    swap_mm_pct=(quantize_str(estimate.swap_rate * 100)
                                 if estimate and estimate.swap_rate is not None else None),
                    estimated_add_usdt=quantize_str(estimate.amount) if estimate else None,
                    annual_income_usdt=quantize_str(estimate.income) if estimate else None,
                    combined_apr_pct=quantize_str(estimate.combined, 3) if estimate else None,
                    margin_note=estimate.note if estimate else "",
                    rank_state=row.state if row else None,
                    room_usdt=quantize_str(row.room) if row else None,
                    loan_room_usdt=quantize_str(item.loan_room_usdt),
                    daily_net_bps=quantize_str(expected.net_bps, 1) if expected else None,
                    daily_funding_bps=quantize_str(expected.funding_bps, 1) if expected else None,
                    daily_borrow_bps=quantize_str(expected.borrow_bps, 1) if expected else None,
                    round_trip_cost_bps=quantize_str(expected.cost_bps, 1) if expected else None,
                    day_funding_apr_pct=quantize_str(expected.day_funding_apr_pct) if expected else None,
                    rate_note=expected.rate_note if expected else None,
                    held=item.symbol in held,
                    trade_carry_bps=quantize_str(outlook.carry_bps, 1) if outlook else None,
                    trade_basis_bps=quantize_str(outlook.basis_bps, 1) if outlook else None,
                    trade_profit_bps=quantize_str(outlook.profit_bps, 1) if outlook else None,
                    plan_step=step.order if step else None,
                    plan_add_usdt=quantize_str(step.amount) if step else None,
                    plan_margin_usd=quantize_str(step.margin_usd) if step else None,
                    plan_rate_pct=quantize_str(step.rate * 100) if step else None,
                    plan_mm_pct=quantize_str(step.mm * 100) if step else None,
                    plan_profit_usdt=quantize_str(step.profit) if step else None,
                    plan_note=row.plan_note if row else "",
                    rating=rating.grade if rating else None,
                    rating_profit_bps=quantize_str(rating.profit_bps, 1) if rating else None,
                    rating_notes=list(rating.notes) if rating else [],
                    rating_turns_to=rating.turns_to if rating else None,
                    rating_turns_at_bps=quantize_str(rating.turns_at_bps, 1) if rating else None,
                    catch_rating=catch.grade if catch else None,
                    pinned=pinned,
                    pinned_from=row.was if pinned else None,
                    **tiers,
                    perp_symbol=item.symbol,
                    spot_symbol=format_spot_symbol(self.venue, item.base_ccy),
                    base_ccy=item.base_ccy,
                    direction=item.score.recommended_direction.value,
                    funding_rate=dec_to_str(item.funding_rate) or "0",
                    funding_rate_pct=quantize_str(rate_pct, 4) or "0.0000",
                    predicted_rate=dec_to_str(item.predicted_rate),
                    predicted_rate_pct=quantize_str(pred_pct, 4),
                    interval_hours=dec_to_str(item.interval_hours) or "8",
                    gross_funding_apr_pct=quantize_str(item.score.gross_funding_apr_pct, 2)
                    or "0.00",
                    borrow_cost_apr_pct=quantize_str(item.score.borrow_cost_apr_pct, 2) or "0.00",
                    borrow_available_base=dec_to_str(item.borrow_available_base),
                    borrow_available_usdt=(
                        (dec_to_str(item.borrow_available_usdt)
                         if 0 < item.borrow_available_usdt < Decimal("0.01")
                         else quantize_str(item.borrow_available_usdt, 2))
                        if item.borrow_available_usdt is not None
                        else None
                    ),
                    borrow_quota_source=item.borrow_quota_source,
                    borrow_supported=item.borrow_supported,
                    borrow_availability_status=item.borrow_availability_status,
                    borrow_status_reason=item.borrow_status_reason,
                    borrow_checked_ts_ms=item.last_borrow_check_ts_ms,
                    spot_collateral_eligible=item.spot_collateral_eligible,
                    spot_collateral_discount_rate=dec_to_str(item.spot_collateral_discount_rate),
                    spot_collateral_reason=item.spot_collateral_reason,
                    net_apr_pct=quantize_str(item.score.net_apr_pct, 2) or "0.00",
                    # Only margin ranking estimates a round-trip cost. Without one, zero
                    # days would imply a free round trip.
                    breakeven_days=quantize_str(expected.breakeven_days, 1) if expected else None,
                    volume_24h_usdt=quantize_str(item.volume_24h_usdt, 0) or "0",
                    **prem_fields,
                )
            )
        return results

    async def get_premium_history(
        self,
        *,
        spot_symbol: str,
        perp_symbol: str,
        window: str = "7d",
        force_refresh: bool = False,
    ) -> PremiumHistoryResponse:
        window_norm = window.strip().lower()
        if window_norm not in PREMIUM_WINDOW_SPECS:
            raise ValueError(
                f"Unsupported window {window!r}; expected one of: {', '.join(PREMIUM_WINDOW_SPECS)}"
            )
        spot_sym = spot_symbol.strip().upper()
        perp_sym = perp_symbol.strip().upper()
        if not spot_sym or not perp_sym:
            raise ValueError("spot_symbol and perp_symbol are required")

        market = await self._get_market_gateway()
        key = (spot_sym, perp_sym, window_norm)
        now_mono = time.monotonic()
        cached = self._premium_history_cache.get(key)

        if (
            not force_refresh
            and cached is not None
            and (now_mono - cached[0]) < self.premium_history_cache_ttl_sec
        ):
            base_series = cached[1]

            async def _safe_tick(symbol: str, inst_type: InstrumentType) -> TickerPriceSnapshot | None:
                with suppress(GatewayError):
                    return await market.get_ticker(symbol, inst_type=inst_type)
                return None

            spot_tick, perp_tick = await asyncio.gather(
                _safe_tick(spot_sym, InstrumentType.SPOT),
                _safe_tick(perp_sym, InstrumentType.PERP),
            )
            eff_spot = (
                spot_tick.ref_price
                if spot_tick is not None and spot_tick.ref_price is not None
                else base_series.current_spot_price
            )
            eff_perp = (
                perp_tick.ref_price
                if perp_tick is not None and perp_tick.ref_price is not None
                else base_series.current_perp_price
            )
            current_rate = compute_premium_rate(eff_spot, eff_perp)
            avg_rate, median_rate, min_rate, max_rate, percentile = compute_series_stats(
                base_series.points, current_rate
            )
            series = PremiumHistorySeries(
                spot_symbol=base_series.spot_symbol,
                perp_symbol=base_series.perp_symbol,
                window=base_series.window,
                bar=base_series.bar,
                current_spot_price=eff_spot,
                current_perp_price=eff_perp,
                current_premium_rate=current_rate,
                avg_rate=avg_rate,
                median_rate=median_rate,
                min_rate=min_rate,
                max_rate=max_rate,
                percentile=percentile,
                points=base_series.points,
            )
        else:
            series = await fetch_premium_history(
                market,
                spot_symbol=spot_sym,
                perp_symbol=perp_sym,
                window=window_norm,
            )
            self._premium_history_cache[key] = (time.monotonic(), series)

        def _pct(rate: Decimal | None) -> str | None:
            return quantize_str(rate * _PCT_MULTIPLIER, 4) if rate is not None else None

        def _bps(rate: Decimal | None) -> str | None:
            return quantize_str(rate * _BPS_MULTIPLIER, 2) if rate is not None else None

        return PremiumHistoryResponse(
            spot_symbol=series.spot_symbol,
            perp_symbol=series.perp_symbol,
            window=series.window,
            bar=series.bar,
            current_spot_price=dec_to_str(series.current_spot_price),
            current_perp_price=dec_to_str(series.current_perp_price),
            current_premium_pct=_pct(series.current_premium_rate),
            current_premium_bps=_bps(series.current_premium_rate),
            avg_premium_pct=_pct(series.avg_rate),
            avg_premium_bps=_bps(series.avg_rate),
            median_premium_pct=_pct(series.median_rate),
            median_premium_bps=_bps(series.median_rate),
            min_premium_pct=_pct(series.min_rate),
            min_premium_bps=_bps(series.min_rate),
            max_premium_pct=_pct(series.max_rate),
            max_premium_bps=_bps(series.max_rate),
            current_percentile=quantize_str(series.percentile, 1),
            sample_count=len(series.points),
            points=[
                PremiumHistoryPointResponse(
                    ts_ms=pt.ts_ms,
                    spot_price=dec_to_str(pt.spot_price) or "0",
                    perp_price=dec_to_str(pt.perp_price) or "0",
                    premium_pct=quantize_str(pt.premium_pct, 4) or "0.0000",
                    premium_bps=quantize_str(pt.premium_bps, 2) or "0.00",
                )
                for pt in series.points
            ],
            ts_ms=now_ms(),
        )

    async def _get_effective_fee_rates(
        self, *, use_account_fees: bool, symbol: str = "BTCUSDT"
    ) -> AccountFeeRates:
        defaults = default_fee_rates_for_venue(self.venue)
        if not use_account_fees:
            return defaults
        now_mono = time.monotonic()
        if (
            self._account_fee_cache is not None
            and (now_mono - self._account_fee_cache[0]) < self.account_fee_cache_ttl_sec
        ):
            return self._account_fee_cache[1]
        if not self._has_credentials():
            return defaults
        async with self._gateway_lock:
            gw = await self._get_gateway()
            try:
                if self.venue == VenueId.BINANCE:
                    rates = await gw.get_account_trade_fee_rates(symbol=symbol)  # type: ignore[call-arg]
                else:
                    rates = await gw.get_account_trade_fee_rates()
            except Exception as exc:
                logger.warning(
                    f"Failed fetching {self.venue.value.upper()} account trade fees, using defaults: {exc}"
                )
                return defaults
        self._account_fee_cache = (time.monotonic(), rates)
        return rates

    async def get_coin_fee_rates(
        self, *, use_account_fees: bool, spot_symbol: str, perp_symbol: str
    ) -> AccountFeeRates:
        """What the account pays for this coin, by its fee groups."""
        rates = await self._get_effective_fee_rates(
            use_account_fees=use_account_fees, symbol=perp_symbol
        )
        if not (rates.spot_group_taker_bps or rates.swap_group_taker_bps):
            return rates
        market = await self._get_market_gateway()

        async def group(symbol: str, inst_type: InstrumentType) -> str:
            with suppress(Exception):
                return (await market.get_instrument_meta(symbol, inst_type)).fee_group_id
            return ""

        return rates.for_groups(*await asyncio.gather(
            group(spot_symbol, InstrumentType.SPOT), group(perp_symbol, InstrumentType.PERP)))

    async def get_opportunity_detail(
        self,
        *,
        perp_symbol: str,
        spot_symbol: str | None = None,
        direction: ArbDirection | None = None,
        maker_leg: LegType = LegType.SPOT,
        notional_usdt: Decimal = Decimal("2000"),
        slice_usdt: Decimal = Decimal("500"),
        maker_fee_bps: Decimal | None = None,
        taker_fee_bps: Decimal | None = None,
        use_account_fees: bool = True,
        force_refresh: bool = False,
    ) -> OpportunityDetailResponse:
        perp_sym = perp_symbol.strip().upper()
        if not perp_sym:
            raise ValueError("perp_symbol is required")
        base_ccy = extract_base_ccy(perp_sym)
        spot_sym = (
            spot_symbol.strip().upper()
            if spot_symbol and spot_symbol.strip()
            else format_spot_symbol(self.venue, base_ccy)
        )
        if notional_usdt <= Decimal("0") or slice_usdt <= Decimal("0"):
            raise ValueError("notional_usdt and slice_usdt must be > 0")

        market = await self._get_market_gateway()
        ref_now = now_ms()
        since_7d_ms = ref_now - 7 * 24 * 3600 * 1000

        async def _load_history() -> list[FundingHistoryPoint]:
            now_mono = time.monotonic()
            cached = self._funding_history_cache.get(perp_sym)
            if (
                not force_refresh
                and cached is not None
                and (now_mono - cached[0]) < self.funding_history_cache_ttl_sec
            ):
                return cached[1]
            pts = await market.get_funding_rate_history(perp_sym, since_ts_ms=since_7d_ms)
            self._funding_history_cache[perp_sym] = (time.monotonic(), pts)
            return pts

        async def _safe_borrow_rates() -> dict[str, BorrowRateSnapshot]:
            with suppress(Exception):
                if self.venue == VenueId.BINANCE:
                    if use_account_fees and self._has_credentials():
                        async with self._gateway_lock:
                            gw = await self._get_gateway()
                            return await gw.get_all_borrow_rates(assets=[base_ccy])  # type: ignore[call-arg]
                    return {}
                return await market.get_all_borrow_rates()
            return {}

        async def _safe_spot_book() -> OrderBookSnapshot | None:
            with suppress(GatewayError):
                return await market.get_orderbook(spot_sym, InstrumentType.SPOT, depth=20)
            return None

        async def _safe_perp_book() -> OrderBookSnapshot | None:
            with suppress(GatewayError):
                return await market.get_orderbook(perp_sym, InstrumentType.PERP, depth=20)
            return None

        need_account_fees = use_account_fees and not (
            maker_fee_bps is not None and taker_fee_bps is not None
        )
        funding_snap, history_pts, borrow_rates, spot_book, perp_book, fee_rates = (
            await asyncio.gather(
                market.get_funding_snapshot(perp_sym),
                _load_history(),
                _safe_borrow_rates(),
                _safe_spot_book(),
                _safe_perp_book(),
                self.get_coin_fee_rates(
                    use_account_fees=need_account_fees, spot_symbol=spot_sym, perp_symbol=perp_sym
                ),
            )
        )

        recommended_dir = (
            ArbDirection.POSITIVE
            if funding_snap.funding_rate >= Decimal("0")
            else ArbDirection.NEGATIVE
        )
        eff_dir = direction if direction is not None else recommended_dir

        borrow_snap = borrow_rates.get(base_ccy)
        borrow_rate_confirmed = borrow_snap is not None and getattr(borrow_snap, "rate_confirmed", True)
        raw_borrow_apr = borrow_snap.annualized_apr_pct if borrow_snap is not None else Decimal("0")
        eff_borrow_apr = raw_borrow_apr if eff_dir == ArbDirection.NEGATIVE else Decimal("0")

        win_6h = summarize_funding_window_hours(
            history_pts,
            window="6h",
            window_hours=Decimal("6"),
            direction=eff_dir,
            borrow_apr_pct=raw_borrow_apr,
            default_interval_hours=funding_snap.interval_hours,
            ref_ts_ms=ref_now,
        )
        windows = [
            summarize_funding_window(
                history_pts,
                window=win_label,
                window_days=win_days,
                direction=eff_dir,
                borrow_apr_pct=raw_borrow_apr,
                default_interval_hours=funding_snap.interval_hours,
                ref_ts_ms=ref_now,
            )
            for win_label, win_days in (("1d", 1), ("3d", 3), ("7d", 7))
        ]

        cost_est = estimate_maker_taker_costs(
            direction=eff_dir,
            maker_leg=maker_leg,
            notional_usdt=notional_usdt,
            slice_usdt=slice_usdt,
            spot_book=spot_book,
            perp_book=perp_book,
            fee_rates=fee_rates,
            venue=self.venue,
            maker_fee_bps_override=maker_fee_bps,
            taker_fee_bps_override=taker_fee_bps,
        )
        eff_fee_rates_preview = AccountFeeRates(
            spot_maker_bps=cost_est.maker_fee_bps if maker_leg == LegType.SPOT else fee_rates.spot_maker_bps,
            spot_taker_bps=cost_est.taker_fee_bps if maker_leg == LegType.PERP else fee_rates.spot_taker_bps,
            swap_maker_bps=cost_est.maker_fee_bps if maker_leg == LegType.PERP else fee_rates.swap_maker_bps,
            swap_taker_bps=cost_est.taker_fee_bps if maker_leg == LegType.SPOT else fee_rates.swap_taker_bps,
            source=cost_est.fee_source,
        )
        instant_net_apr = compute_net_apr_pct(funding_snap, borrow_snap, eff_dir)
        entry_preview = serialize_entry_basis_preview(
            estimate_entry_basis_preview(
                direction=eff_dir,
                action=ArbAction.OPEN,
                notional_usdt=notional_usdt,
                clip_usdt=cost_est.clip_usdt,
                spot_book=spot_book,
                perp_book=perp_book,
                fee_rates=eff_fee_rates_preview,
                mode="maker_taker",
                maker_leg=maker_leg,
                net_apr_pct=instant_net_apr,
            )
        )

        scenarios = compute_breakeven_scenarios(
            current_funding_rate=funding_snap.funding_rate,
            interval_hours=funding_snap.interval_hours,
            direction=eff_dir,
            borrow_apr_pct=raw_borrow_apr,
            windows=windows,
            cost_estimate=cost_est,
        )

        dynamics = analyze_funding_dynamics(history_pts, direction=eff_dir)
        yld = compute_conservative_yield(
            current_funding_rate=funding_snap.funding_rate,
            interval_hours=funding_snap.interval_hours,
            direction=eff_dir,
            borrow_apr_pct=(
                raw_borrow_apr
                if (eff_dir == ArbDirection.NEGATIVE and borrow_rate_confirmed)
                else (Decimal("0") if eff_dir == ArbDirection.POSITIVE else None)
            ),
            borrow_rate_confirmed=(borrow_rate_confirmed or eff_dir == ArbDirection.POSITIVE),
            windows=windows,
            open_fee_bps=cost_est.open_fee_bps,
            close_fee_bps=cost_est.open_fee_bps,
            open_slippage_bps=cost_est.open_taker_slippage_bps,
            close_slippage_bps=cost_est.close_taker_slippage_bps,
        )

        basis_resp: BasisAnalyticsResponse | None = None
        if cost_est.has_spot_market:
            with suppress(Exception):
                prem_series = await fetch_premium_history(
                    market,
                    spot_symbol=spot_sym,
                    perp_symbol=perp_sym,
                    window="7d",
                )
                daily_net_usd = (
                    notional_usdt * yld.conservative_daily_net_rate
                    if yld.conservative_daily_net_rate is not None
                    else Decimal("0")
                )
                b_analytics = compute_basis_analytics(
                    prem_series.points,
                    current_rate=prem_series.current_premium_rate,
                    notional_usdt=notional_usdt,
                    direction=eff_dir,
                    daily_net_profit_usdt=daily_net_usd,
                    exit_cost_bps=cost_est.open_fee_bps + cost_est.close_taker_slippage_bps,
                )
                basis_resp = BasisAnalyticsResponse(
                    percentile_24h=quantize_str(b_analytics.percentile_24h, 1),
                    percentile_7d=quantize_str(b_analytics.percentile_7d, 1),
                    max_discount_pct=quantize_str(b_analytics.max_discount_pct, 4),
                    std_dev_pct=quantize_str(b_analytics.std_dev_pct, 4),
                    velocity_bps_per_hour=quantize_str(b_analytics.velocity_bps_per_hour, 2),
                    max_adverse_1m_pct=quantize_str(b_analytics.max_adverse_1m_pct, 4),
                    max_adverse_5m_pct=quantize_str(b_analytics.max_adverse_5m_pct, 4),
                    max_adverse_1h_pct=quantize_str(b_analytics.max_adverse_1h_pct, 4),
                    estimated_exit_cost_bps=quantize_str(b_analytics.estimated_exit_cost_bps, 2) or "0.00",
                    stress_scenarios=[
                        BasisStressScenarioResponse(
                            shock_pct=dec_to_str(s.shock_pct) or "0",
                            estimated_loss_usdt=quantize_str(s.estimated_loss_usdt, 2) or "0.00",
                            projected_margin_ratio=quantize_str(s.projected_margin_ratio, 2),
                            recovery_days=quantize_str(s.recovery_days, 2),
                            survives=s.survives,
                            status=s.status,
                        )
                        for s in b_analytics.stress_scenarios
                    ],
                )

        pred_pct = (
            funding_snap.predicted_rate * _PCT_MULTIPLIER
            if funding_snap.predicted_rate is not None
            else None
        )

        return OpportunityDetailResponse(
            spot_symbol=spot_sym,
            perp_symbol=perp_sym,
            base_ccy=base_ccy,
            direction=eff_dir.value,
            recommended_direction=recommended_dir.value,
            has_spot_market=cost_est.has_spot_market,
            current_funding_rate_pct=quantize_str(
                funding_snap.funding_rate * _PCT_MULTIPLIER, 4
            )
            or "0.0000",
            predicted_funding_rate_pct=quantize_str(pred_pct, 4),
            interval_hours=dec_to_str(funding_snap.interval_hours) or "8",
            next_funding_ts_ms=funding_snap.next_funding_ts_ms,
            borrow_apr_pct=quantize_str(eff_borrow_apr, 2) or "0.00",
            fee_rates_spot_maker_bps=dec_to_str(fee_rates.spot_maker_bps) or "8",
            fee_rates_spot_taker_bps=dec_to_str(fee_rates.spot_taker_bps) or "10",
            fee_rates_swap_maker_bps=dec_to_str(fee_rates.swap_maker_bps) or "2",
            fee_rates_swap_taker_bps=dec_to_str(fee_rates.swap_taker_bps) or "5",
            fee_source=cost_est.fee_source,
            windows=[
                FundingWindowStatsResponse(
                    window=w.window,
                    window_days=w.window_days,
                    settlement_count=w.settlement_count,
                    covered_days=quantize_str(w.covered_days, 2) or "0.00",
                    cumulative_rate_pct=quantize_str(w.cumulative_rate * _PCT_MULTIPLIER, 4)
                    or "0.0000",
                    directional_cumulative_rate_pct=quantize_str(
                        w.directional_cumulative_rate * _PCT_MULTIPLIER, 4
                    )
                    or "0.0000",
                    avg_rate_pct=quantize_str(w.avg_rate * _PCT_MULTIPLIER, 4) or "0.0000",
                    min_rate_pct=quantize_str(w.min_rate * _PCT_MULTIPLIER, 4) or "0.0000",
                    max_rate_pct=quantize_str(w.max_rate * _PCT_MULTIPLIER, 4) or "0.0000",
                    positive_count=w.positive_count,
                    negative_count=w.negative_count,
                    favorable_count=w.favorable_count,
                    consistency_pct=quantize_str(w.consistency_pct, 1) or "0.0",
                    daily_net_rate_pct=quantize_str(w.daily_net_rate * _PCT_MULTIPLIER, 4)
                    or "0.0000",
                    daily_net_bps=quantize_str(w.daily_net_rate * _BPS_MULTIPLIER, 2)
                    or "0.00",
                    daily_net_profit_usdt=quantize_str(
                        notional_usdt * w.daily_net_rate, 2
                    )
                    or "0.00",
                    gross_apr_pct=quantize_str(w.gross_apr_pct, 2) or "0.00",
                    net_apr_pct=quantize_str(w.net_apr_pct, 2) or "0.00",
                )
                for w in windows
            ],
            cost_estimate=ExecutionCostResponse(
                direction=cost_est.direction.value,
                maker_leg=cost_est.maker_leg.value,
                notional_usdt=dec_to_str(cost_est.notional_usdt) or "0",
                slice_usdt=dec_to_str(cost_est.slice_usdt) or "0",
                clip_usdt=dec_to_str(cost_est.clip_usdt) or "0",
                has_spot_market=cost_est.has_spot_market,
                fee_source=cost_est.fee_source,
                maker_fee_bps=quantize_str(cost_est.maker_fee_bps, 2) or "0.00",
                taker_fee_bps=quantize_str(cost_est.taker_fee_bps, 2) or "0.00",
                open_fee_bps=quantize_str(cost_est.open_fee_bps, 2) or "0.00",
                open_fee_usdt=quantize_str(cost_est.open_fee_usdt, 2) or "0.00",
                spot_best_bid=dec_to_str(cost_est.spot_best_bid),
                spot_best_ask=dec_to_str(cost_est.spot_best_ask),
                spot_spread_bps=quantize_str(cost_est.spot_spread_bps, 2),
                perp_best_bid=dec_to_str(cost_est.perp_best_bid),
                perp_best_ask=dec_to_str(cost_est.perp_best_ask),
                perp_spread_bps=quantize_str(cost_est.perp_spread_bps, 2),
                maker_quote_price=dec_to_str(cost_est.maker_quote_price),
                taker_vwap_price=dec_to_str(cost_est.taker_vwap_price),
                taker_depth_sufficient=cost_est.taker_depth_sufficient,
                taker_half_spread_bps=quantize_str(cost_est.taker_half_spread_bps, 2)
                or "0.00",
                taker_depth_slippage_bps=quantize_str(cost_est.taker_depth_slippage_bps, 2)
                or "0.00",
                open_taker_slippage_bps=quantize_str(cost_est.open_taker_slippage_bps, 2)
                or "0.00",
                open_taker_slippage_usdt=quantize_str(cost_est.open_taker_slippage_usdt, 2)
                or "0.00",
                close_taker_slippage_bps=quantize_str(cost_est.close_taker_slippage_bps, 2)
                or "0.00",
                open_friction_cost_bps=quantize_str(cost_est.open_friction_cost_bps, 2)
                or "0.00",
                open_friction_cost_usdt=quantize_str(cost_est.open_friction_cost_usdt, 2)
                or "0.00",
                mid_premium_bps=quantize_str(cost_est.mid_premium_bps, 2),
                entry_basis_bps=quantize_str(cost_est.entry_basis_bps, 2),
                open_net_with_basis_bps=quantize_str(cost_est.open_net_with_basis_bps, 2),
                open_net_with_basis_usdt=quantize_str(cost_est.open_net_with_basis_usdt, 2),
                round_trip_fee_bps=quantize_str(cost_est.round_trip_fee_bps, 2) or "0.00",
                round_trip_friction_cost_bps=quantize_str(
                    cost_est.round_trip_friction_cost_bps, 2
                )
                or "0.00",
                round_trip_friction_cost_usdt=quantize_str(
                    cost_est.round_trip_friction_cost_usdt, 2
                )
                or "0.00",
                round_trip_with_basis_bps=quantize_str(
                    cost_est.round_trip_with_basis_bps, 2
                ),
                round_trip_with_basis_usdt=quantize_str(
                    cost_est.round_trip_with_basis_usdt, 2
                ),
                warning=cost_est.warning,
                **entry_preview,
            ),
            breakeven_scenarios=[
                BreakevenScenarioResponse(
                    basis=s.basis,
                    label=s.label,
                    daily_net_rate_pct=quantize_str(s.daily_net_rate * _PCT_MULTIPLIER, 4)
                    or "0.0000",
                    daily_net_bps=quantize_str(s.daily_net_rate * _BPS_MULTIPLIER, 2)
                    or "0.00",
                    daily_net_profit_usdt=quantize_str(s.daily_net_profit_usdt, 2)
                    or "0.00",
                    net_apr_pct=quantize_str(s.net_apr_pct, 2) or "0.00",
                    open_breakeven_days=quantize_str(s.open_breakeven_days, 2),
                    open_breakeven_hours=quantize_str(s.open_breakeven_hours, 1),
                    open_breakeven_periods=quantize_str(s.open_breakeven_periods, 1),
                    open_with_basis_breakeven_days=quantize_str(
                        s.open_with_basis_breakeven_days, 2
                    ),
                    round_trip_breakeven_days=quantize_str(s.round_trip_breakeven_days, 2),
                    round_trip_breakeven_hours=quantize_str(
                        s.round_trip_breakeven_hours, 1
                    ),
                    round_trip_breakeven_periods=quantize_str(
                        s.round_trip_breakeven_periods, 1
                    ),
                    pure_funding_breakeven_days=quantize_str(s.pure_funding_breakeven_days, 2),
                    basis_unchanged_breakeven_days=quantize_str(
                        s.basis_unchanged_breakeven_days, 2
                    ),
                    basis_converge_projected_days=quantize_str(
                        s.basis_converge_projected_days, 2
                    ),
                    basis_stress_breakeven_days=quantize_str(s.basis_stress_breakeven_days, 2),
                    basis_converge_note=s.basis_converge_note,
                )
                for s in scenarios
            ],
            history_points=[
                FundingHistoryItemResponse(
                    ts_ms=pt.funding_ts_ms,
                    funding_rate=dec_to_str(pt.funding_rate) or "0",
                    funding_rate_pct=quantize_str(pt.funding_rate * _PCT_MULTIPLIER, 4)
                    or "0.0000",
                    realized_rate=dec_to_str(pt.realized_rate) or "0",
                    realized_rate_pct=quantize_str(pt.realized_rate * _PCT_MULTIPLIER, 4)
                    or "0.0000",
                )
                for pt in history_pts
            ],
            ts_ms=ref_now,
            window_6h=FundingWindowStatsResponse(
                window=win_6h.window,
                window_days=win_6h.window_days,
                settlement_count=win_6h.settlement_count,
                covered_days=quantize_str(win_6h.covered_days, 2) or "0.00",
                cumulative_rate_pct=quantize_str(win_6h.cumulative_rate * _PCT_MULTIPLIER, 4)
                or "0.0000",
                directional_cumulative_rate_pct=quantize_str(
                    win_6h.directional_cumulative_rate * _PCT_MULTIPLIER, 4
                )
                or "0.0000",
                avg_rate_pct=quantize_str(win_6h.avg_rate * _PCT_MULTIPLIER, 4) or "0.0000",
                min_rate_pct=quantize_str(win_6h.min_rate * _PCT_MULTIPLIER, 4) or "0.0000",
                max_rate_pct=quantize_str(win_6h.max_rate * _PCT_MULTIPLIER, 4) or "0.0000",
                positive_count=win_6h.positive_count,
                negative_count=win_6h.negative_count,
                favorable_count=win_6h.favorable_count,
                consistency_pct=quantize_str(win_6h.consistency_pct, 1) or "0.0",
                daily_net_rate_pct=quantize_str(win_6h.daily_net_rate * _PCT_MULTIPLIER, 4)
                or "0.0000",
                daily_net_bps=quantize_str(win_6h.daily_net_rate * _BPS_MULTIPLIER, 2)
                or "0.00",
                daily_net_profit_usdt=quantize_str(
                    notional_usdt * win_6h.daily_net_rate, 2
                )
                or "0.00",
                gross_apr_pct=quantize_str(win_6h.gross_apr_pct, 2) or "0.00",
                net_apr_pct=quantize_str(win_6h.net_apr_pct, 2) or "0.00",
            ),
            instant_net_apr_pct=quantize_str(yld.instant_net_apr_pct, 2),
            historical_net_apr_pct=quantize_str(yld.historical_net_apr_pct, 2),
            conservative_net_apr_pct=quantize_str(yld.conservative_net_apr_pct, 2),
            capital_roe_pct=quantize_str(yld.capital_roe_pct, 2),
            borrow_rate_confirmed=yld.borrow_rate_confirmed,
            history_coverage_hours=quantize_str(dynamics.history_coverage_hours, 1),
            meets_min_coverage=dynamics.meets_min_coverage,
            decay_rate_pct_per_day=quantize_str(dynamics.decay_rate_pct_per_day, 2),
            basis_analytics=basis_resp,
        )

    async def recommend_task_params(
        self,
        *,
        perp_symbol: str,
        spot_symbol: str | None = None,
        direction: ArbDirection = ArbDirection.POSITIVE,
        action: ArbAction = ArbAction.OPEN,
        maker_leg: LegType = LegType.SPOT,
        target_notional_usdt: Decimal | None = None,
        target_base_qty: Decimal | None = None,
        state_store: SqliteStateStore | None = None,
        risk_policy: RiskPolicy | None = None,
    ) -> TaskParamRecommendationResponse:
        perp_sym = perp_symbol.strip().upper()
        if not perp_sym:
            raise ValueError("perp_symbol is required")
        base_ccy = extract_base_ccy(perp_sym)
        spot_sym = (
            spot_symbol.strip().upper()
            if spot_symbol and spot_symbol.strip()
            else format_spot_symbol(self.venue, base_ccy)
        )
        spot_inst_type = (
            InstrumentType.MARGIN if direction == ArbDirection.NEGATIVE else InstrumentType.SPOT
        )
        taker_symbol = perp_sym if maker_leg == LegType.SPOT else spot_sym

        market = await self._get_market_gateway()

        async def _safe_book(symbol: str, inst_type: InstrumentType) -> OrderBookSnapshot | None:
            with suppress(Exception):
                return await market.get_orderbook(symbol, inst_type, depth=20)
            return None

        async def _safe_meta(symbol: str, inst_type: InstrumentType) -> Any:
            with suppress(Exception):
                return await market.get_instrument_meta(symbol, inst_type)
            return None

        async def _safe_hist() -> list[Any]:
            if state_store is None:
                return []
            with suppress(Exception):
                since_ms = now_ms() - 30 * 86400 * 1000
                return await state_store.query_hedge_metrics_for_symbol(
                    taker_symbol, since_ts_ms=since_ms, limit=300
                )
            return []

        async def _safe_funding() -> FundingSnapshot | None:
            with suppress(Exception):
                fn = getattr(market, "get_funding_snapshot", None)
                if callable(fn):
                    return await fn(perp_sym)
            return None

        async def _safe_borrow() -> BorrowRateSnapshot | None:
            if direction != ArbDirection.NEGATIVE:
                return None
            cached_b = self._cached_borrow_map.get(base_ccy)
            if cached_b is not None:
                return cached_b
            with suppress(Exception):
                if self.venue == VenueId.BINANCE:
                    if self._has_credentials():
                        async with self._gateway_lock:
                            gw = await self._get_gateway()
                            bmap = await gw.get_all_borrow_rates(assets=[base_ccy])  # type: ignore[call-arg]
                            return bmap.get(base_ccy)
                    return None
                fn = getattr(market, "get_all_borrow_rates", None)
                if callable(fn):
                    bmap = await fn()
                    return bmap.get(base_ccy)
            return None

        spot_book, perp_book, spot_meta, perp_meta, hist_samples, funding_snap, borrow_snap, fee_rates = await asyncio.gather(
            _safe_book(spot_sym, spot_inst_type),
            _safe_book(perp_sym, InstrumentType.PERP),
            _safe_meta(spot_sym, spot_inst_type),
            _safe_meta(perp_sym, InstrumentType.PERP),
            _safe_hist(),
            _safe_funding(),
            _safe_borrow(),
            self.get_coin_fee_rates(
                use_account_fees=True, spot_symbol=spot_sym, perp_symbol=perp_sym
            ),
        )
        if spot_book is None and spot_inst_type == InstrumentType.MARGIN:
            spot_book = await _safe_book(spot_sym, InstrumentType.SPOT)
        if spot_meta is None and spot_inst_type == InstrumentType.MARGIN:
            spot_meta = await _safe_meta(spot_sym, InstrumentType.SPOT)

        hist_stats = summarize_historical_hedge_metrics(
            hist_samples, symbol=taker_symbol, now_ts_ms=now_ms()
        )

        ref_price: Decimal | None = None
        if perp_book is not None and perp_book.mid_price is not None and perp_book.mid_price > Decimal("0"):
            ref_price = perp_book.mid_price
        elif spot_book is not None and spot_book.mid_price is not None and spot_book.mid_price > Decimal("0"):
            ref_price = spot_book.mid_price

        tier_perp_lev: int | None = None
        tier_margin_lev: int | None = None
        if (
            self.venue == VenueId.OKX
            and self._has_credentials()
            and action == ArbAction.OPEN
            and ref_price is not None
            and ref_price > Decimal("0")
        ):
            eff_target_usdt = (
                target_notional_usdt
                if target_notional_usdt is not None and target_notional_usdt > Decimal("0")
                else (
                    target_base_qty * ref_price
                    if target_base_qty is not None and target_base_qty > Decimal("0")
                    else Decimal("500")
                )
            )
            planned_base = eff_target_usdt / ref_price
            with suppress(Exception):
                async def _fit_tier() -> tuple[int | None, int | None]:
                    async with self._gateway_lock:
                        gw = await self._get_gateway()
                        frame, usd = await read_frame(gw, base_ccy, direction, Decimal("20"))
                    plan = plan_portfolio_leverage(
                        frame=frame,
                        policy=risk_policy or RiskPolicy(),
                        target_symbol=base_ccy,
                        target_direction=direction,
                        planned_remaining_base=planned_base,
                        planned_remaining_usd=eff_target_usdt * usd,
                        allow_increase=True,
                        allow_decrease=True,
                    )
                    p_lev: int | None = None
                    m_lev: int | None = None
                    for item in plan.legs:
                        if item.symbol.upper() != base_ccy.upper():
                            continue
                        val = int(item.optimal_leverage)
                        if item.leg == "perp" and val >= 1:
                            p_lev = min(10, val)
                        elif item.leg == "borrow" and val >= 1:
                            m_lev = min(10, val)
                    return p_lev, m_lev

                tier_perp_lev, tier_margin_lev = await asyncio.wait_for(_fit_tier(), timeout=2.5)

        rec = recommend_task_params(
            direction=direction,
            action=action,
            maker_leg=maker_leg,
            target_notional_usdt=target_notional_usdt,
            target_base_qty=target_base_qty,
            spot_book=spot_book,
            perp_book=perp_book,
            spot_meta=spot_meta,
            perp_meta=perp_meta,
            historical_stats=hist_stats,
            tier_perp_leverage=tier_perp_lev,
            tier_margin_leverage=tier_margin_lev,
        )
        net_apr_pct = compute_net_apr_pct(funding_snap, borrow_snap, direction)
        entry_preview = serialize_entry_basis_preview(
            estimate_entry_basis_preview(
                direction=direction,
                action=action,
                notional_usdt=rec.target_notional_usdt,
                clip_usdt=rec.single_slice_usdt,
                spot_book=spot_book,
                perp_book=perp_book,
                fee_rates=fee_rates,
                mode="maker_taker",
                maker_leg=rec.maker_leg,
                net_apr_pct=net_apr_pct,
            )
        )
        return TaskParamRecommendationResponse(
            spot_symbol=spot_sym,
            perp_symbol=perp_sym,
            direction=direction.value,
            action=action.value,
            maker_leg=rec.maker_leg.value,
            target_notional_usdt=quantize_str(rec.target_notional_usdt, 2) or "0",
            ref_price=dec_to_str(rec.ref_price),
            hard_max_unhedged_usdt=dec_to_str(rec.hard_max_unhedged_usdt) or "150",
            single_slice_usdt=dec_to_str(rec.single_slice_usdt) or "50",
            hedge_threshold_usdt=dec_to_str(rec.hedge_threshold_usdt) or "20",
            max_unhedged_sec=rec.max_unhedged_sec,
            adverse_move_bps=quantize_str(rec.adverse_move_bps, 1) or "12.0",
            min_acceptable_basis_bps=quantize_str(rec.min_acceptable_basis_bps, 1) or "-5.0",
            taker_order_type=rec.taker_order_type.value,
            max_slippage_bps=quantize_str(rec.max_slippage_bps, 1) or "20.0",
            leverage=rec.leverage,
            margin_leverage=rec.margin_leverage,
            liquidity_tier=rec.liquidity_tier,
            estimated_slices=rec.estimated_slices,
            taker_depth_5bps_usdt=quantize_str(rec.taker_depth_5bps_usdt, 2),
            taker_depth_10bps_usdt=quantize_str(rec.taker_depth_10bps_usdt, 2),
            taker_spread_bps=quantize_str(rec.taker_spread_bps, 2),
            live_basis_bps=quantize_str(rec.live_basis_bps, 2),
            est_slice_slippage_bps=quantize_str(rec.est_slice_slippage_bps, 2),
            history_sample_count=rec.history_sample_count,
            history_p90_slippage_bps=quantize_str(rec.history_p90_slippage_bps, 2),
            history_timeout_rate_pct=quantize_str(rec.history_timeout_rate_pct, 1),
            tier_leverage_applied=rec.tier_leverage_applied,
            basis_warning=rec.basis_warning,
            summary_notes=rec.summary_notes,
            **entry_preview,
        )

    async def scan_v2_opportunities(
        self,
        *,
        top: int = 30,
        min_volume: Decimal = Decimal("5000000"),
        direction: str = "all",
        fee_bps: Decimal = Decimal("12"),
        holding_days: Decimal = Decimal("7"),
        risk_config: GlobalRiskConfig | None = None,
        target_notional_usdt: Decimal = Decimal("2000"),
        snipe_active_ccys: set[str] | None = None,
    ) -> V2ScanResponse:
        gw = await self._get_market_gateway()
        auth_gw: VenueGateway | None = None
        if self._has_credentials():
            with suppress(Exception):
                auth_gw = await self._get_gateway()

        cfg = risk_config or GlobalRiskConfig()
        fee_rates = await self._get_effective_fee_rates(use_account_fees=auth_gw is not None)
        raw = await scan_v2_okx_opportunities(
            gw,  # type: ignore[arg-type]
            auth_gateway=auth_gw,  # type: ignore[arg-type]
            min_volume_24h_usdt=min_volume,
            direction_filter=direction,
            top_n=top,
            round_trip_fee_bps=fee_bps,
            holding_days_assumption=holding_days,
            persistence_discount=cfg.persistence_discount,
            min_conservative_apr_pct=cfg.min_conservative_net_apr_pct,
            min_history_coverage_hours=cfg.min_history_coverage_hours,
            min_24h_consistency_pct=cfg.min_24h_consistency_pct,
            max_borrow_apr_enabled=cfg.max_borrow_apr_enabled,
            max_borrow_apr_pct=cfg.max_borrow_apr_pct,
            fee_rates=fee_rates,
            planned_perp_leverage=Decimal(str(cfg.planned_perp_leverage)),
            planned_margin_leverage=Decimal(str(cfg.planned_margin_leverage)),
            target_notional_usdt=target_notional_usdt,
            single_exec_max_usdt=cfg.single_exec_max_usdt,
            snipe_active_ccys=snipe_active_ccys,
            include_premium_history=True,
            history_fetcher=lambda spot_sym, perp_sym, spot_px, perp_px: (
                self._get_7d_stats_cached(gw, spot_sym, perp_sym, spot_px, perp_px)
            ),
        )

        def _ser(items: list[MarketOpportunity]) -> list[V2ScanOpportunityResponse]:
            out: list[V2ScanOpportunityResponse] = []
            for idx, item in enumerate(items, start=1):
                rate_pct = item.funding_rate * _PCT_MULTIPLIER
                pred_pct = (
                    item.predicted_rate * _PCT_MULTIPLIER if item.predicted_rate is not None else None
                )
                prem = item.premium
                out.append(
                    V2ScanOpportunityResponse(
                        rank=idx,
                        zone=item.zone,
                        perp_symbol=item.symbol,
                        spot_symbol=item.spot_symbol or format_spot_symbol(self.venue, item.base_ccy),
                        base_ccy=item.base_ccy,
                        direction=item.score.recommended_direction.value,
                        funding_rate=dec_to_str(item.funding_rate) or "0",
                        funding_rate_pct=quantize_str(rate_pct, 4) or "0.0000",
                        predicted_rate_pct=quantize_str(pred_pct, 4),
                        interval_hours=dec_to_str(item.interval_hours) or "8",
                        supports_borrow=item.supports_borrow,
                        borrow_status=item.borrow_status.value,
                        borrow_status_reason=item.borrow_status_reason,
                        borrow_available_base=dec_to_str(item.borrow_available_base),
                        borrow_available_usdt=quantize_str(item.borrow_available_usdt, 2),
                        account_loan_quota=dec_to_str(item.account_loan_quota),
                        account_surplus_limit=dec_to_str(item.account_surplus_limit),
                        account_used_limit=dec_to_str(item.account_used_limit),
                        borrow_rate_confirmed=item.borrow_rate_confirmed,
                        actual_borrow_apr_pct=quantize_str(item.actual_borrow_apr_pct, 2),
                        instant_net_apr_pct=quantize_str(item.instant_net_apr_pct, 2),
                        historical_net_apr_pct=quantize_str(item.historical_net_apr_pct, 2),
                        conservative_net_apr_pct=quantize_str(item.conservative_net_apr_pct, 2),
                        capital_roe_pct=quantize_str(item.capital_roe_pct, 2),
                        executable_scale_usdt=quantize_str(item.executable_scale_usdt, 2) or "0.00",
                        expected_daily_net_profit_usdt=quantize_str(
                            item.expected_daily_net_profit_usdt, 2
                        )
                        or "0.00",
                        premium_pct=quantize_str(prem.current_premium_pct, 4) if prem else None,
                        premium_bps=quantize_str(prem.current_premium_bps, 2) if prem else None,
                        last_borrow_check_ts_ms=item.last_borrow_check_ts_ms,
                        in_snipe_queue=item.in_snipe_queue,
                        risk_level=item.risk_level,
                        volume_24h_usdt=quantize_str(item.volume_24h_usdt, 0) or "0",
                    )
                )
            return out

        prof = raw.get("account_profile")
        return V2ScanResponse(
            executable=_ser(raw["executable"]),  # type: ignore[arg-type]
            waiting_borrow=_ser(raw["waiting_borrow"]),  # type: ignore[arg-type]
            non_executable=_ser(raw["non_executable"]),  # type: ignore[arg-type]
            checked_ts_ms=int(raw["checked_ts_ms"]),  # type: ignore[arg-type]
            account_mode_label=getattr(prof, "account_mode_label", None),
            acct_lv=getattr(prof, "acct_lv", None),
            stgy_type=getattr(prof, "stgy_type", None),
        )

    async def get_delta_neutral_research(self) -> dict[str, Any]:
        market = await self._get_market_gateway()
        auth_gw: VenueGateway | None = None
        if self._has_credentials():
            with suppress(Exception):
                auth_gw = await self._get_gateway()
        report = await analyze_delta_neutral_strategy(market, auth_gateway=auth_gw)
        return {
            "current_stgy_type": report.current_stgy_type,
            "current_acct_lv": report.current_acct_lv,
            "current_vip_level": report.current_vip_level,
            "precheck_eligible": report.precheck_eligible,
            "precheck_raw": report.precheck_raw,
            "precheck_reason": report.precheck_reason,
            "independent_quota_ccys": list(report.independent_quota_ccys),
            "comparisons": [
                {
                    "ccy": c.ccy,
                    "general_quota": dec_to_str(c.general_quota),
                    "delta_neutral_quota": dec_to_str(c.delta_neutral_quota),
                    "vip_level": c.vip_level,
                    "has_independent_quota": c.has_independent_quota,
                    "delta_vs_general": dec_to_str(c.delta_vs_general),
                }
                for c in report.comparisons
            ],
            "pool_caveat_note": report.pool_caveat_note,
            "checked_ts_ms": report.checked_ts_ms,
        }

    async def get_extreme_stress_report(self) -> list[dict[str, Any]]:
        if not self._has_credentials():
            return []
        async with self._gateway_lock:
            gw = await self._get_gateway()
            (health, balances), swap_positions = await asyncio.gather(
                gw.get_account_health_and_balances(),
                gw.get_all_swap_positions(),
            )
        return run_extreme_stress_suite(
            venue=self.venue,
            account_mode=self.account_mode,
            health=health,
            balances=balances,
            swap_positions=swap_positions,
        )

    async def fetch_realized_pnl_data(
        self,
        *,
        state_store: SqliteStateStore | None = None,
        since_ts_ms: int | None = None,
        managed_ccys: set[str] | None = None,
        spot_prices: dict[str, Decimal] | None = None,
    ) -> dict[str, Any]:
        """
        Fetch realized funding bills (`type="8"`), borrow interest bills (`type="7"`),
        trading fees, and OPEN fill entry basis prices since `since_ts_ms`
        (default: the last 24 hours). Fees come from the recorded account bills where they
        are kept: local fills miss the sniper's trades and any made outside this program.
        Explicitly returns `None` (never `0` or a partial sum) when a data source is missing,
        the query fails, or the bills cannot be proven to cover the whole window.
        """
        eff_store = state_store or self.state_store
        eff_since = since_ts_ms if since_ts_ms is not None else max(0, now_ms() - 24 * 3600 * 1000)
        prices = dict(spot_prices or {})

        fees_available = False
        funding_by_ccy: dict[str, Decimal | None] | None = None
        interest_by_ccy: dict[str, Decimal | None] | None = None
        fees_by_ccy: dict[str, Decimal | None] = {}
        entry_basis_by_ccy: dict[str, tuple[Decimal, Decimal]] = {}
        notes: list[str] = []

        if self._has_credentials():
            until = now_ms() + 1
            # Read side by side: the risk patrol waits for this before it checks positions.
            async with self._gateway_lock:
                gw = await self._get_gateway()
                results = await asyncio.gather(
                    _income_bills(gw, _FUNDING_BILL, eff_since, until),
                    _income_bills(gw, _INTEREST_BILL, eff_since, until),
                    return_exceptions=True,
                )
            totals: list[dict[str, Decimal | None] | None] = []
            for name, kind, found in zip(
                ("资金费", "计息"), (_FUNDING_BILL, _INTEREST_BILL), results, strict=True
            ):
                try:
                    if isinstance(found, BaseException):
                        raise found
                    by_ccy = _income_by_ccy(
                        found, kind, prices=prices, managed_ccys=managed_ccys
                    )
                except Exception as exc:
                    notes.append(f"{name}账单未完整获取：{exc}")
                    totals.append(None)
                    continue
                if unpriced := sorted(c for c, value in by_ccy.items() if value is None):
                    notes.append(f"{name}账单缺少折算价：{'、'.join(unpriced)}")
                totals.append(by_ccy)
            funding_by_ccy, interest_by_ccy = totals

        if eff_store is not None:
            try:
                all_fills = await eff_store.load_fills_since(eff_since, limit=5000)
                fees_available = self.ledger is None
                spot_fills_acc: dict[str, list[tuple[Decimal, Decimal]]] = {}
                perp_fills_acc: dict[str, list[tuple[Decimal, Decimal]]] = {}
                for _, fill in all_fills:
                    ccy = extract_base_ccy(fill.symbol)
                    if managed_ccys and ccy not in managed_ccys:
                        continue
                    if fill.fill_price > Decimal("0") and ccy not in prices:
                        prices[ccy] = fill.fill_price
                    if self.ledger is None:
                        fee_abs = abs(fill.fee)
                        fee_ccy = fill.fee_ccy.upper()
                        if fee_ccy in {"USDT", "USDC", "USD"}:
                            fee_usd = fee_abs
                        elif fee_ccy == ccy:
                            fee_usd = fee_abs * (fill.fill_price or prices.get(ccy) or Decimal("0"))
                        else:
                            fee_usd = fee_abs * (prices.get(fee_ccy) or Decimal("0"))
                        fees_by_ccy[ccy] = (fees_by_ccy.get(ccy) or Decimal("0")) + fee_usd
                    if fill.leg_type == LegType.SPOT and fill.fill_price > Decimal("0"):
                        spot_fills_acc.setdefault(ccy, []).append(
                            (fill.fill_price, fill.fill_qty_base)
                        )
                    elif fill.leg_type == LegType.PERP and fill.fill_price > Decimal("0"):
                        perp_fills_acc.setdefault(ccy, []).append(
                            (fill.fill_price, fill.fill_qty_base)
                        )
                for ccy, sp_list in spot_fills_acc.items():
                    pp_list = perp_fills_acc.get(ccy)
                    if not pp_list:
                        continue
                    sp_qty = sum((q for _, q in sp_list), Decimal("0"))
                    pp_qty = sum((q for _, q in pp_list), Decimal("0"))
                    if sp_qty > Decimal("0") and pp_qty > Decimal("0"):
                        sp_vwap = sum((p * q for p, q in sp_list), Decimal("0")) / sp_qty
                        pp_vwap = sum((p * q for p, q in pp_list), Decimal("0")) / pp_qty
                        entry_basis_by_ccy[ccy] = (sp_vwap, pp_vwap)
            except Exception as exc:
                notes.append(f"成交手续费账本读取失败: {exc}")

        if self.ledger is not None:
            try:
                recorded = await self.ledger.fees_since(eff_since)
                if recorded is None:
                    raise ValueError("账单尚未同步到最新")
                fees_available = True
                fees_by_ccy = {
                    ccy: fee for ccy, fee in recorded.items()
                    if not managed_ccys or ccy in managed_ccys
                }
                if unpriced := sorted(c for c, fee in fees_by_ccy.items() if fee is None):
                    notes.append(f"手续费缺少折算价：{'、'.join(unpriced)}")
            except Exception as exc:
                notes.append(f"手续费未获取：{exc}")

        if managed_ccys:
            for ccy in managed_ccys:
                if funding_by_ccy is not None:
                    funding_by_ccy.setdefault(ccy, Decimal("0"))
                if interest_by_ccy is not None:
                    interest_by_ccy.setdefault(ccy, Decimal("0"))
                if fees_available:
                    fees_by_ccy.setdefault(ccy, Decimal("0"))

        def _total(by_ccy: dict[str, Decimal | None] | None) -> Decimal | None:
            values = list(by_ccy.values()) if by_ccy is not None else [None]
            return None if None in values else sum(values, Decimal("0"))

        total_fees = _total(fees_by_ccy if fees_available else None)
        return {
            "funding_available": funding_by_ccy is not None,
            "interest_available": interest_by_ccy is not None,
            "fees_available": fees_available,
            "realized_funding_by_ccy": funding_by_ccy,
            "realized_interest_by_ccy": interest_by_ccy,
            "realized_fees_by_ccy": fees_by_ccy if fees_available else None,
            "entry_basis_by_ccy": entry_basis_by_ccy,
            "total_realized_funding_usd": _total(funding_by_ccy),
            "total_realized_interest_usd": _total(interest_by_ccy),
            "total_trading_cost_usd": total_fees,
            "note": "；".join(notes),
        }

    async def _recorded_bills(
        self, coin: str, bill_type: str, since_ts: int
    ) -> list[dict[str, Any]] | None:
        return await self.ledger.bills(coin, bill_type, since_ts) if self.ledger else None

    async def _fetch_paginated_bills(
        self,
        gw: Any,
        *,
        bill_type: str,
        since_ts_ms: int | None = None,
        ccy: str | None = None,
        inst_type: str | None = None,
        max_pages: int = 6,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Fetch recent (and >7d archive if needed) OKX bills filtered safely by `since_ts_ms`."""
        bills_fn = getattr(gw, "get_account_bills", None)
        if not callable(bills_fn):
            raise RuntimeError("网关不支持账户账单接口")

        sig = inspect.signature(bills_fn)
        params = sig.parameters
        supports_ccy = "ccy" in params
        supports_inst_type = "inst_type" in params
        supports_after = "after" in params
        supports_archive = "archive" in params

        seen_ids: set[str] = set()
        collected: list[dict[str, Any]] = []

        async def _collect_endpoint(*, use_archive: bool) -> None:
            after_cursor: str | None = None
            for _ in range(max_pages):
                kwargs: dict[str, Any] = {"limit": limit}
                if supports_ccy and ccy:
                    kwargs["ccy"] = ccy
                if supports_inst_type and inst_type:
                    kwargs["inst_type"] = inst_type
                if supports_after and after_cursor:
                    kwargs["after"] = after_cursor
                if supports_archive:
                    kwargs["archive"] = use_archive
                rows = await bills_fn(bill_type, **kwargs)
                if not rows:
                    break
                oldest_ts_in_page: int | None = None
                last_bill_id: str | None = None
                for row in rows:
                    raw_id = str(row.get("billId") or "")
                    if raw_id:
                        last_bill_id = raw_id
                        if raw_id in seen_ids:
                            continue
                        seen_ids.add(raw_id)
                    ts_val = int(row.get("ts") or 0)
                    if ts_val > 0 and (oldest_ts_in_page is None or ts_val < oldest_ts_in_page):
                        oldest_ts_in_page = ts_val
                    if since_ts_ms is not None and ts_val and ts_val < since_ts_ms:
                        continue
                    collected.append(row)
                if not supports_after or len(rows) < limit or not last_bill_id:
                    break
                if (
                    since_ts_ms is not None
                    and oldest_ts_in_page is not None
                    and oldest_ts_in_page < since_ts_ms
                ):
                    break
                if last_bill_id == after_cursor:
                    break
                after_cursor = last_bill_id

        await _collect_endpoint(use_archive=False)
        if (
            supports_archive
            and since_ts_ms is not None
            and (now_ms() - since_ts_ms) > 561_600_000
        ):
            with suppress(Exception):
                await _collect_endpoint(use_archive=True)

        collected.sort(key=lambda r: int(r.get("ts") or 0), reverse=True)
        return collected

    async def get_portfolio_pair_detail(
        self,
        *,
        perp_symbol: str,
        spot_symbol: str | None = None,
        direction: ArbDirection | None = None,
        state_store: SqliteStateStore | None = None,
        market_snipe_store: MarketSnipeStore | None = None,
        force_refresh: bool = False,
    ) -> PortfolioPairDetailResponse:
        """Build realized borrow interest, open fee/slippage, and funding detail for a held pair."""
        perp_clean = perp_symbol.strip().upper()
        base_ccy = extract_base_ccy(perp_clean)
        spot_clean = (
            spot_symbol.strip().upper()
            if spot_symbol and spot_symbol.strip()
            else format_spot_symbol(self.venue, base_ccy)
        )
        now_ts = now_ms()
        warnings: list[str] = []

        summary = await self.get_portfolio_snapshot(force_refresh=force_refresh)
        matched_pair = next(
            (
                p
                for p in summary.pairs
                if p.perp_symbol.upper() == perp_clean or p.base_ccy.upper() == base_ccy
            ),
            None,
        )

        eff_dir = direction or (
            ArbDirection(matched_pair.direction)
            if matched_pair is not None and matched_pair.direction in {"positive", "negative"}
            else ArbDirection.NEGATIVE
        )

        spot_pos_base = Decimal(matched_pair.spot_base) if matched_pair else Decimal("0")
        spot_liab_base = Decimal(matched_pair.spot_liability_base) if matched_pair else Decimal("0")
        perp_pos_base = Decimal(matched_pair.perp_base) if matched_pair else Decimal("0")
        arb_notional_usdt = Decimal(matched_pair.arb_notional_usdt) if matched_pair else Decimal("0")

        accrued_interest_base = Decimal("0")
        if self._cached_raw_account is not None:
            cached_bal = self._cached_raw_account[2].get(base_ccy)
            if cached_bal is not None:
                accrued_interest_base = abs(cached_bal.interest_base)

        ref_price = Decimal("0")
        if matched_pair is not None:
            for cand in (matched_pair.mark_price, matched_pair.perp_price, matched_pair.spot_price):
                if cand is not None and Decimal(cand) > Decimal("0"):
                    ref_price = Decimal(cand)
                    break

        funding_snap: FundingSnapshot | None = None
        try:
            market = await self._get_market_gateway()
            funding_snap = await market.get_funding_snapshot(perp_clean)
            if ref_price <= Decimal("0"):
                for cand in (funding_snap.mark_price, funding_snap.index_price):
                    if cand is not None and cand > Decimal("0"):
                        ref_price = cand
                        break
        except Exception as exc:
            warnings.append(f"实时资金费率查询失败: {exc}")

        borrow_snap: BorrowRateSnapshot | None = None
        if self._has_credentials():
            async with self._gateway_lock:
                gw = await self._get_gateway()
                with suppress(Exception):
                    borrow_snap = await gw.get_borrow_rate(base_ccy)

        if borrow_snap is not None:
            borrow_hourly_rate = borrow_snap.hourly_rate
            borrow_apr_pct = borrow_snap.annualized_apr_pct
        elif matched_pair is not None and Decimal(matched_pair.borrow_apr_pct) > Decimal("0"):
            borrow_apr_pct = Decimal(matched_pair.borrow_apr_pct)
            borrow_hourly_rate = borrow_apr_pct / Decimal("876000")
        else:
            borrow_apr_pct = Decimal("0")
            borrow_hourly_rate = Decimal("0")

        borrow_hourly_rate_pct = borrow_hourly_rate * _PCT_MULTIPLIER
        hourly_interest_est_base = spot_liab_base * borrow_hourly_rate
        hourly_interest_est_usdt = hourly_interest_est_base * ref_price
        accrued_interest_usdt = accrued_interest_base * ref_price

        # 2. Local SQLite open orders, fees, VWAPs & slippage
        eff_store = state_store or self.state_store
        # The exchange position lifetime wins over local task state. Manual
        # closes may be missing locally, and partial closes may be COMPLETED.
        position_start = matched_pair.position_created_ts_ms if matched_pair else None
        opened_since_ts_ms = (
            position_start
            if position_start and 0 < position_start <= now_ts and perp_pos_base
            else None
        )
        open_orders_found = False
        open_spot_order_count = 0
        open_perp_order_count = 0
        open_spot_qty_base = Decimal("0")
        open_perp_qty_base = Decimal("0")
        open_spot_notional_usdt = Decimal("0")
        open_perp_notional_usdt = Decimal("0")
        open_spot_fee_usdt: Decimal | None = None
        open_perp_fee_usdt: Decimal | None = None
        open_total_fee_usdt: Decimal | None = None
        open_slippage_usdt: Decimal | None = None
        open_slippage_bps: Decimal | None = None
        open_slippage_source = "unavailable"
        measured_slippage_notional = Decimal("0")
        spot_open_vwap: Decimal | None = None
        perp_open_vwap: Decimal | None = None
        entry_basis_pnl_usdt: Decimal | None = None
        entry_basis_bps: Decimal | None = None

        if eff_store is not None or market_snipe_store is not None:
            try:
                all_tasks = await eff_store.list_task_records(limit=500) if eff_store else []
                all_orders = await eff_store.load_all_managed_orders(
                    symbols={spot_clean, perp_clean}, limit=5000
                ) if eff_store else []
                market_fills, market_refs, incomplete_market = {}, {}, set()
                if market_snipe_store is not None:
                    mt, mo, market_fills, market_refs, incomplete_market = _market_open_records(
                        await market_snipe_store.load_pair_history(base_ccy)
                    )
                    all_tasks.extend(mt)
                    # The same native order must never be charged twice across stores.
                    merged_orders = {r.order.client_order_id: r for r in all_orders}
                    merged_orders.update({r.order.client_order_id: r for r in mo})
                    all_orders = list(merged_orders.values())
                pair_tasks = [
                    t
                    for t in {t.task_id: t for t in all_tasks}.values()
                    if (t.perp_symbol.upper() == perp_clean or t.spot_symbol.upper() == spot_clean)
                    and (t.direction is None or t.direction == eff_dir)
                ]
                task_by_id = {t.task_id: t for t in pair_tasks}
                filled_orders_by_task: dict[str, list[PersistedOrderRecord]] = {}
                for rec in all_orders:
                    if (rec.task_id in task_by_id and rec.order.symbol in {spot_clean, perp_clean}
                            and rec.order.filled_qty_base > Decimal("0")):
                        filled_orders_by_task.setdefault(rec.task_id, []).append(rec)

                if matched_pair and matched_pair.direction != eff_dir.value:
                    open_orders = []
                elif opened_since_ts_ms is not None:
                    first_fill = await eff_store.first_fill_times({spot_clean, perp_clean}) if eff_store else {}
                    first_fill.update({cid: min(f.ts_ms for f in fs) for cid, fs in market_fills.items()})
                    open_orders = _orders_for_live_position(
                        [rec for tid, records in filled_orders_by_task.items()
                         if task_by_id[tid].action == ArbAction.OPEN for rec in records],
                        opened_since_ts_ms, first_fill,
                    )
                else:
                    open_orders = _orders_from_local_cycles(pair_tasks, filled_orders_by_task)
                open_task_set = {rec.task_id for rec in open_orders}
                if open_orders:
                    open_orders_found = True
                    if opened_since_ts_ms is None:
                        opened_since_ts_ms = min(r.order.created_ts_ms for r in open_orders)
                    spot_fee_acc = Decimal("0")
                    perp_fee_acc = Decimal("0")
                    fees_known = True
                    for rec in open_orders:
                        ord_obj = rec.order
                        qty = ord_obj.filled_qty_base
                        avg_px = ord_obj.avg_fill_price if ord_obj.avg_fill_price > Decimal("0") else ref_price
                        notional = qty * avg_px
                        fee_abs = abs(ord_obj.fee_paid)
                        fee_ccy = ord_obj.fee_ccy.upper()
                        if fee_ccy in {"USDT", "USDC", "USD", ""}:
                            fee_usd = fee_abs
                        elif fee_ccy == base_ccy:
                            fee_usd = fee_abs * (avg_px if avg_px > Decimal("0") else ref_price)
                        else:
                            fee_usd = Decimal("0")
                            fees_known = False
                            warnings.append(f"存在非 USDT/基础币手续费币种 {fee_ccy}，未折算计入")

                        cid = ord_obj.client_order_id
                        if cid in market_fills and cid not in incomplete_market:
                            # Individual fills preserve exact fees, rebates and fee currency.
                            fee_usd = sum((
                                f.fee if f.fee_ccy.upper() in {"USDT", "USDC", "USD", ""}
                                else f.fee * f.fill_price if f.fee_ccy.upper() == base_ccy
                                else Decimal("0")
                                for f in market_fills[cid]
                            ), Decimal("0"))
                            if any(f.fee_ccy.upper() not in {"USDT", "USDC", "USD", "", base_ccy}
                                   for f in market_fills[cid]):
                                fees_known = False

                        if ord_obj.inst_type == InstrumentType.PERP:
                            open_perp_order_count += 1
                            open_perp_qty_base += qty
                            open_perp_notional_usdt += notional
                            perp_fee_acc += fee_usd
                        else:
                            open_spot_order_count += 1
                            open_spot_qty_base += qty
                            open_spot_notional_usdt += notional
                            spot_fee_acc += fee_usd

                    open_spot_fee_usdt = spot_fee_acc if fees_known else None
                    open_perp_fee_usdt = perp_fee_acc if fees_known else None
                    open_total_fee_usdt = spot_fee_acc + perp_fee_acc if fees_known else None
                    if ref_price <= Decimal("0") and open_perp_qty_base > Decimal("0"):
                        ref_price = open_perp_notional_usdt / open_perp_qty_base
                    if open_spot_qty_base > Decimal("0"):
                        spot_open_vwap = open_spot_notional_usdt / open_spot_qty_base
                    if open_perp_qty_base > Decimal("0"):
                        perp_open_vwap = open_perp_notional_usdt / open_perp_qty_base
                    if spot_open_vwap and perp_open_vwap and spot_open_vwap > Decimal("0"):
                        paired_open_qty = min(open_spot_qty_base, open_perp_qty_base)
                        entry_basis_bps = (
                            (perp_open_vwap - spot_open_vwap) / spot_open_vwap * _BPS_MULTIPLIER
                        )
                        if eff_dir == ArbDirection.NEGATIVE:
                            entry_basis_pnl_usdt = (spot_open_vwap - perp_open_vwap) * paired_open_qty
                        else:
                            entry_basis_pnl_usdt = (perp_open_vwap - spot_open_vwap) * paired_open_qty

                    # Slippage: prefer persisted hedge_metrics if present, otherwise taker fills sweep slippage.
                    hm_samples = [
                        s
                        for s in (await eff_store.query_hedge_metrics(limit=2000) if eff_store else [])
                        if s.task_id in open_task_set and s.succeeded
                        and (s.taker_done_ts_ms or s.taker_submit_ts_ms) >= opened_since_ts_ms
                    ]
                    if hm_samples:
                        slip_acc = sum(
                            (s.unhedged_usdt * s.slippage_bps / _BPS_MULTIPLIER for s in hm_samples),
                            Decimal("0"),
                        )
                        denom = sum((s.unhedged_usdt for s in hm_samples), Decimal("0"))
                        measured_slippage_notional = denom
                        open_slippage_usdt = slip_acc
                        open_slippage_bps = (
                            (slip_acc / denom * _BPS_MULTIPLIER) if denom > Decimal("0") else Decimal("0")
                        )
                        open_slippage_source = "hedge_metrics"
                    else:
                        fills_by_order: dict[str, list[Any]] = {}
                        current_ids = {r.order.client_order_id for r in open_orders}
                        for tid in open_task_set:
                            for f in (await eff_store.load_task_fills(tid) if eff_store else []):
                                if f.client_order_id in current_ids and f.client_order_id not in market_refs and (
                                    f.leg_role == LegRole.TAKER or f.inst_type == InstrumentType.PERP
                                ):
                                    fills_by_order.setdefault(f.client_order_id, []).append(f)
                        if fills_by_order:
                            sweep_cost = Decimal("0")
                            sweep_notional = Decimal("0")
                            for ord_fills in fills_by_order.values():
                                prices = [f.fill_price for f in ord_fills if f.fill_price > Decimal("0")]
                                if not prices:
                                    continue
                                is_buy = ord_fills[0].side == OrderSide.BUY
                                best_px = min(prices) if is_buy else max(prices)
                                for f in ord_fills:
                                    sweep_notional += f.fill_price * f.fill_qty_base
                                    diff = (f.fill_price - best_px) if is_buy else (best_px - f.fill_price)
                                    sweep_cost += diff * f.fill_qty_base
                            open_slippage_usdt = sweep_cost
                            measured_slippage_notional = sweep_notional
                            open_slippage_bps = (
                                (sweep_cost / sweep_notional * _BPS_MULTIPLIER)
                                if sweep_notional > Decimal("0")
                                else Decimal("0")
                            )
                            open_slippage_source = "taker_fills_sweep"
                        elif open_perp_order_count > 0:
                            warnings.append("本地成交明细缺失，无法精确计算吃单滑点")

                    market_orders = [r for r in open_orders if r.order.client_order_id in market_refs]
                    if market_orders:
                        market_slip = Decimal("0")
                        market_notional = Decimal("0")
                        market_slip_known = (len(market_orders) == len(open_orders)
                                             or open_slippage_usdt is not None)
                        for rec in market_orders:
                            cid = rec.order.client_order_id
                            reference = market_refs[cid]
                            if cid in incomplete_market or reference is None or reference <= 0:
                                market_slip_known = False
                                continue
                            for f in market_fills[cid]:
                                diff = f.fill_price - reference if f.side == OrderSide.BUY else reference - f.fill_price
                                market_slip += diff * f.fill_qty_base
                                market_notional += reference * f.fill_qty_base
                        if market_slip_known:
                            # Add both market legs to the legacy strategy's measured slippage.
                            legacy_cost = open_slippage_usdt or Decimal("0")
                            open_slippage_usdt = legacy_cost + market_slip
                            denom = measured_slippage_notional + market_notional
                            open_slippage_bps = open_slippage_usdt / denom * _BPS_MULTIPLIER if denom else None
                            open_slippage_source = "order_reference" if len(market_orders) == len(open_orders) else "mixed"
                        else:
                            open_slippage_usdt = open_slippage_bps = None
                            warnings.append("成交明细或下单参考价尚未完整，执行滑点暂不计算")
                        if any(r.order.client_order_id in incomplete_market for r in market_orders):
                            open_spot_fee_usdt = open_perp_fee_usdt = open_total_fee_usdt = None
                            warnings.append("成交明细尚未完整，开仓净成本暂不计算")
                        if len(market_orders) == len(open_orders):
                            warnings = [w for w in warnings if w != "本地成交明细缺失，无法精确计算吃单滑点"]
                else:
                    warnings.append("本地任务数据库未找到该品种本轮的开仓成交记录")
            except Exception as exc:
                open_spot_fee_usdt = open_perp_fee_usdt = open_total_fee_usdt = None
                open_slippage_usdt = open_slippage_bps = None
                warnings.append(f"本地开仓成交读取失败: {exc}")
        else:
            warnings.append("未连接本地状态库，无法读取开仓手续费与滑点")

        open_total_cost_usdt: Decimal | None = None
        open_total_cost_bps: Decimal | None = None
        # Entry VWAPs already include the execution slippage of both legs.
        # Charge fees minus the directional entry spread, rather than charging
        # reference-price slippage again and losing the sell-high/buy-low benefit.
        # Missing reference prices only affect the execution diagnostic; missing
        # fills still prevent a reliable entry-cost calculation.
        if open_total_fee_usdt is not None and entry_basis_pnl_usdt is not None:
            open_total_cost_usdt = open_total_fee_usdt - entry_basis_pnl_usdt
            denom_notional = max(open_spot_notional_usdt, open_perp_notional_usdt)
            if denom_notional > Decimal("0"):
                open_total_cost_bps = open_total_cost_usdt / denom_notional * _BPS_MULTIPLIER

        # 3. Realized interest bills & funding bills from exchange
        bill_since_ts_ms = (
            max(0, opened_since_ts_ms)
            if opened_since_ts_ms is not None
            else max(0, now_ts - 7 * 86_400_000)
        )
        bill_scope_label = (
            "本次持仓周期（自开仓时间起）"
            if opened_since_ts_ms is not None
            else "近 7 天账户账单（无本地开仓时间戳）"
        )

        paid_interest_base: Decimal | None = None
        paid_interest_usdt: Decimal | None = None
        latest_interest_bill_base: Decimal | None = None
        latest_interest_bill_usdt: Decimal | None = None
        latest_interest_bill_ts_ms: int | None = None
        interest_bill_count = 0
        interest_bills_resp: list[PositionBillItemResponse] = []

        realized_funding_usdt: Decimal | None = None
        funding_bill_count = 0
        funding_bills_resp: list[PositionBillItemResponse] = []

        if self._has_credentials():
            async with self._gateway_lock:
                gw = await self._get_gateway()
                try:
                    raw_int_rows = await self._recorded_bills(base_ccy, "7", bill_since_ts_ms)
                    if raw_int_rows is None:
                        raw_int_rows = await self._fetch_paginated_bills(
                            gw,
                            bill_type="7",
                            since_ts_ms=bill_since_ts_ms,
                            ccy=base_ccy,
                        )
                    int_rows = [
                        r
                        for r in raw_int_rows
                        if str(r.get("ccy") or "").upper() == base_ccy
                        and int(r.get("ts") or 0) >= bill_since_ts_ms
                    ]
                    paid_int_acc = Decimal("0")
                    for idx, r in enumerate(int_rows):
                        raw_amt = r.get("interest")
                        if raw_amt in (None, "", "0"):
                            raw_amt = r.get("balChg")
                        amt_coin = abs(Decimal(str(raw_amt or "0")))
                        amt_usd = amt_coin * ref_price
                        paid_int_acc += amt_coin
                        ts_item = int(r.get("ts") or 0)
                        if idx == 0:
                            latest_interest_bill_base = amt_coin
                            latest_interest_bill_usdt = amt_usd
                            latest_interest_bill_ts_ms = ts_item
                        if len(interest_bills_resp) < 30:
                            interest_bills_resp.append(
                                PositionBillItemResponse(
                                    bill_id=str(r.get("billId") or f"int-{ts_item}-{idx}"),
                                    ts_ms=ts_item,
                                    ccy=base_ccy,
                                    amount_base=quantize_str(amt_coin, 8),
                                    amount_usdt=quantize_str(amt_usd, 6) or "0.000000",
                                )
                            )
                    interest_bill_count = len(int_rows)
                    paid_interest_base = paid_int_acc
                    paid_interest_usdt = paid_int_acc * ref_price
                except Exception as exc:
                    warnings.append(f"借币扣息账单查询失败: {exc}")

                try:
                    raw_fund_rows = await self._recorded_bills(base_ccy, "8", bill_since_ts_ms)
                    if raw_fund_rows is None:
                        raw_fund_rows = await self._fetch_paginated_bills(
                            gw,
                            bill_type="8",
                            since_ts_ms=bill_since_ts_ms,
                            inst_type="SWAP",
                        )
                    fund_rows = [
                        r
                        for r in raw_fund_rows
                        if str(r.get("instId") or "").upper() == perp_clean
                        and int(r.get("ts") or 0) >= bill_since_ts_ms
                    ]
                    fund_acc = Decimal("0")
                    for idx, r in enumerate(fund_rows):
                        raw_amt = r.get("pnl")
                        if raw_amt in (None, ""):
                            raw_amt = r.get("balChg")
                        amt = Decimal(str(raw_amt or "0"))
                        bill_ccy = str(r.get("ccy") or "USDT").upper()
                        amt_usd = (
                            amt
                            if bill_ccy in {"USDT", "USDC", "USD"}
                            else amt * ref_price
                        )
                        fund_acc += amt_usd
                        ts_item = int(r.get("ts") or 0)
                        if len(funding_bills_resp) < 30:
                            funding_bills_resp.append(
                                PositionBillItemResponse(
                                    bill_id=str(r.get("billId") or f"fund-{ts_item}-{idx}"),
                                    ts_ms=ts_item,
                                    ccy=bill_ccy,
                                    amount_base=None,
                                    amount_usdt=quantize_str(amt_usd, 6) or "0.000000",
                                    price=dec_to_str(Decimal(str(r["px"]))) if r.get("px") else None,
                                )
                            )
                    funding_bill_count = len(fund_rows)
                    realized_funding_usdt = fund_acc
                except Exception as exc:
                    warnings.append(f"资金费账单查询失败: {exc}")
        else:
            warnings.append("未配置账户 API 凭据，无法查询实盘账单")

        current_funding_rate_pct: Decimal | None = None
        predicted_funding_rate_pct: Decimal | None = None
        funding_interval_hours: int | None = None
        next_funding_ts_ms: int | None = None
        estimated_next_funding_usdt: Decimal | None = None

        if funding_snap is not None:
            current_funding_rate_pct = funding_snap.funding_rate * _PCT_MULTIPLIER
            if funding_snap.predicted_rate is not None:
                predicted_funding_rate_pct = funding_snap.predicted_rate * _PCT_MULTIPLIER
            funding_interval_hours = (
                int(funding_snap.interval_hours)
                if funding_snap.interval_hours is not None
                else None
            )
            next_funding_ts_ms = funding_snap.next_funding_ts_ms
            if perp_pos_base != Decimal("0") and ref_price > Decimal("0"):
                estimated_next_funding_usdt = -perp_pos_base * ref_price * funding_snap.funding_rate
        elif matched_pair is not None:
            if matched_pair.funding_rate_pct is not None:
                current_funding_rate_pct = Decimal(matched_pair.funding_rate_pct)
            if matched_pair.predicted_rate_pct is not None:
                predicted_funding_rate_pct = Decimal(matched_pair.predicted_rate_pct)
            if matched_pair.interval_hours is not None:
                funding_interval_hours = int(Decimal(matched_pair.interval_hours))
            next_funding_ts_ms = matched_pair.next_funding_ts_ms

        holding_hours: Decimal | None = None
        if opened_since_ts_ms is not None and now_ts >= opened_since_ts_ms:
            holding_hours = Decimal(now_ts - opened_since_ts_ms) / Decimal("3600000")

        eff_interest_for_net = paid_interest_usdt
        if (
            eff_interest_for_net is None
            and eff_dir == ArbDirection.POSITIVE
            and spot_liab_base == Decimal("0")
        ):
            eff_interest_for_net = Decimal("0")

        net_realized_carry_usdt: Decimal | None = None
        if (realized_funding_usdt is not None and eff_interest_for_net is not None
                and open_total_cost_usdt is not None):
            net_realized_carry_usdt = (
                realized_funding_usdt
                - eff_interest_for_net
                - open_total_cost_usdt
            )
        # Local fills can miss trades; the recorded bills cannot. Same figure as the table.
        carry = self.ledger.open_positions.get(base_ccy) if self.ledger else None
        booked = carry.value(ref_price) if carry is not None and carry.complete else None
        if booked is not None and carry.perp_base == perp_pos_base:
            net_realized_carry_usdt = booked["net_usdt"]
            open_total_cost_usdt = -(booked["fees_usdt"] + booked["spread_usdt"])
            open_total_fee_usdt = -booked["fees_usdt"]
            entry_basis_pnl_usdt = booked["spread_usdt"]
            size = abs(carry.perp_base) * carry.avg_price
            open_total_cost_bps = open_total_cost_usdt / size * _BPS_MULTIPLIER if size else None

        return PortfolioPairDetailResponse(
            venue=self.venue.value,
            base_ccy=base_ccy,
            spot_symbol=spot_clean,
            perp_symbol=perp_clean,
            direction=eff_dir.value,
            spot_position_base=dec_to_str(spot_pos_base) or "0",
            spot_liability_base=dec_to_str(spot_liab_base) or "0",
            perp_position_base=dec_to_str(perp_pos_base) or "0",
            arb_notional_usdt=quantize_str(arb_notional_usdt, 2) or "0.00",
            ref_price=dec_to_str(ref_price) or "0",
            opened_since_ts_ms=opened_since_ts_ms,
            holding_hours=quantize_str(holding_hours, 2),
            bill_scope_label=bill_scope_label,
            warnings=warnings,
            ts_ms=now_ts,
            borrow_apr_pct=quantize_str(borrow_apr_pct, 2) or "0.00",
            borrow_hourly_rate_pct=quantize_str(borrow_hourly_rate_pct, 6) or "0.000000",
            hourly_interest_est_base=quantize_str(hourly_interest_est_base, 8) or "0.00000000",
            hourly_interest_est_usdt=quantize_str(hourly_interest_est_usdt, 6) or "0.000000",
            latest_interest_bill_base=quantize_str(latest_interest_bill_base, 8),
            latest_interest_bill_usdt=quantize_str(latest_interest_bill_usdt, 6),
            latest_interest_bill_ts_ms=latest_interest_bill_ts_ms,
            paid_interest_base=quantize_str(paid_interest_base, 8),
            paid_interest_usdt=quantize_str(paid_interest_usdt, 6),
            accrued_interest_base=quantize_str(accrued_interest_base, 8) or "0.00000000",
            accrued_interest_usdt=quantize_str(accrued_interest_usdt, 6) or "0.000000",
            interest_bill_count=interest_bill_count,
            interest_bills=interest_bills_resp,
            open_orders_found=open_orders_found,
            open_spot_order_count=open_spot_order_count,
            open_perp_order_count=open_perp_order_count,
            open_spot_qty_base=dec_to_str(open_spot_qty_base) or "0",
            open_perp_qty_base=dec_to_str(open_perp_qty_base) or "0",
            open_spot_notional_usdt=quantize_str(open_spot_notional_usdt, 2) or "0.00",
            open_perp_notional_usdt=quantize_str(open_perp_notional_usdt, 2) or "0.00",
            open_spot_fee_usdt=quantize_str(open_spot_fee_usdt, 6),
            open_perp_fee_usdt=quantize_str(open_perp_fee_usdt, 6),
            open_total_fee_usdt=quantize_str(open_total_fee_usdt, 6),
            open_slippage_usdt=quantize_str(open_slippage_usdt, 6),
            open_slippage_bps=quantize_str(open_slippage_bps, 2),
            open_slippage_source=open_slippage_source,
            open_total_cost_usdt=quantize_str(open_total_cost_usdt, 6),
            open_total_cost_bps=quantize_str(open_total_cost_bps, 2),
            spot_open_vwap=quantize_str(spot_open_vwap, 6),
            perp_open_vwap=quantize_str(perp_open_vwap, 6),
            entry_basis_pnl_usdt=quantize_str(entry_basis_pnl_usdt, 4),
            entry_basis_bps=quantize_str(entry_basis_bps, 2),
            realized_funding_usdt=quantize_str(realized_funding_usdt, 6),
            funding_bill_count=funding_bill_count,
            funding_bills=funding_bills_resp,
            current_funding_rate_pct=quantize_str(current_funding_rate_pct, 4),
            predicted_funding_rate_pct=quantize_str(predicted_funding_rate_pct, 4),
            funding_interval_hours=funding_interval_hours,
            next_funding_ts_ms=next_funding_ts_ms,
            estimated_next_funding_usdt=quantize_str(estimated_next_funding_usdt, 4),
            net_realized_carry_usdt=quantize_str(net_realized_carry_usdt, 4),
        )

    async def get_managed_positions(
        self,
        *,
        position_manager: PositionRiskManager,
        managed_ccys: set[str] | None = None,
        state_store: SqliteStateStore | None = None,
        market_snipe_store: MarketSnipeStore | None = None,
    ) -> list[dict[str, Any]]:
        if not self._has_credentials():
            return []
        async with self._gateway_lock:
            gw = await self._get_gateway()
            (health, balances), swap_positions = await asyncio.gather(
                gw.get_account_health_and_balances(),
                gw.get_all_swap_positions(),
            )
            risk_state: dict[str, Any] = {}
            risk_fn = getattr(gw, "get_account_risk_state", None)
            if callable(risk_fn):
                with suppress(Exception):
                    risk_state = await risk_fn()

        spot_prices = {
            p.base_ccy.upper(): p.mark_price
            for p in swap_positions
            if p.mark_price > Decimal("0")
        }
        active_ccys = {
            p.base_ccy.upper() for p in swap_positions if p.position_base != Decimal("0")
        }
        if managed_ccys is not None:
            active_ccys &= {c.upper() for c in managed_ccys}
        pnl_data = await self.fetch_realized_pnl_data(
            state_store=state_store,
            managed_ccys=active_ccys or managed_ccys,
            spot_prices=spot_prices,
        )

        reports = position_manager.evaluate_positions(
            health=health,
            balances=balances,
            swap_positions=swap_positions,
            realized_funding_by_ccy=pnl_data.get("realized_funding_by_ccy"),
            realized_interest_by_ccy=pnl_data.get("realized_interest_by_ccy"),
            realized_fees_by_ccy=pnl_data.get("realized_fees_by_ccy"),
            entry_basis_by_ccy=pnl_data.get("entry_basis_by_ccy"),
            risk_state=risk_state,
            spot_prices=spot_prices,
            managed_ccys=managed_ccys,
        )
        rows = [
            {
                "base_ccy": r.base_ccy,
                "spot_symbol": r.spot_symbol,
                "perp_symbol": r.perp_symbol,
                "direction": r.direction.value,
                "spot_net_base": dec_to_str(r.spot_net_base) or "0",
                "spot_cash_base": dec_to_str(r.spot_cash_base) or "0",
                "spot_liability_base": dec_to_str(r.spot_liability_base) or "0",
                "spot_accrued_interest_base": dec_to_str(r.spot_accrued_interest_base) or "0",
                "perp_base": dec_to_str(r.perp_base) or "0",
                "perp_unrealized_pnl_usd": quantize_str(r.perp_unrealized_pnl_usd, 2) or "0.00",
                "net_delta_base": dec_to_str(r.net_delta_base) or "0",
                "net_delta_usdt": quantize_str(r.net_delta_usdt, 2) or "0.00",
                "mark_price": dec_to_str(r.mark_price) or "0",
                "realized_funding_usd": quantize_str(r.realized_funding_usd, 4),
                "realized_borrow_interest_usd": quantize_str(r.realized_borrow_interest_usd, 4),
                "realized_trading_fee_usd": quantize_str(r.realized_trading_fee_usd, 4),
                "basis_floating_pnl_usd": quantize_str(r.basis_floating_pnl_usd, 4),
                "estimated_exit_cost_usd": quantize_str(r.estimated_exit_cost_usd, 2) or "0.00",
                "estimated_net_exit_pnl_usd": quantize_str(r.estimated_net_exit_pnl_usd, 2),
                "adverse_basis_pct": quantize_str(r.adverse_basis_pct, 4),
                "margin_ratio": quantize_str(r.margin_ratio, 2),
                "forced_repay_risk": r.forced_repay_risk,
                "adl_level": r.adl_level,
                "passive_reduction_detected": r.passive_reduction_detected,
                "passive_reduction_detail": r.passive_reduction_detail,
                "exit_signal": r.exit_signal,
                "exit_reason": r.exit_reason,
                "data_completeness_note": r.data_completeness_note,
                "action_taken": r.action_taken,
                "ts_ms": r.ts_ms,
            }
            for r in reports
        ]
        if not rows:
            return rows

        # Display accounting reads the full local audit, independently of the
        # patrol's 24h income window and entry-basis cache. No risk actions change.
        eff_store = state_store or self.state_store
        tasks, all_orders = [], []
        history_error = None
        try:
            if eff_store is not None:
                tasks = await eff_store.list_task_records(limit=10001)
                all_orders = await eff_store.load_all_managed_orders(
                    symbols={s for row in rows for s in (row["spot_symbol"], row["perp_symbol"])},
                    limit=10001,
                )
                if len(tasks) >= 10001 or len(all_orders) >= 10001:
                    raise ValueError("历史成交超过读取上限，开仓成本待核对")
        except Exception as exc:
            history_error = f"开仓账本读取失败：{exc}"

        spot_ticks, perp_ticks = {}, {}
        try:
            market = await self._get_market_gateway()
            ticks = await asyncio.gather(
                market.get_tickers(InstrumentType.SPOT),
                market.get_tickers(InstrumentType.PERP),
                return_exceptions=True,
            )
            spot_ticks = ticks[0] if isinstance(ticks[0], dict) else {}
            perp_ticks = ticks[1] if isinstance(ticks[1], dict) else {}
        except Exception as exc:
            logger.warning(f"持仓基差实时报价读取失败：{exc}")

        for row in rows:
            try:
                if history_error:
                    raise ValueError(history_error)
                pair_tasks = list(tasks)
                # Prefer the dedicated audit's fill-derived VWAP for duplicates.
                pair_orders = {r.order.client_order_id: r for r in all_orders}
                if market_snipe_store is not None:
                    mt, mo, _, _, _ = _market_open_records(
                        await market_snipe_store.load_pair_history(row["base_ccy"])
                    )
                    pair_tasks.extend(mt)
                    pair_orders.update({r.order.client_order_id: r for r in mo})
                direction = ArbDirection(row["direction"])
                symbols = {row["spot_symbol"], row["perp_symbol"]}
                task_ids = {
                    t.task_id for t in pair_tasks
                    if (t.spot_symbol in symbols or t.perp_symbol in symbols)
                    and t.direction in (None, direction)
                }
                spot_tick, perp_tick = (
                    spot_ticks.get(row["spot_symbol"]), perp_ticks.get(row["perp_symbol"]),
                )
                fields = position_basis_fields(
                    orders=[r for r in pair_orders.values()
                            if r.task_id in task_ids and r.order.symbol in symbols],
                    direction=direction,
                    spot_qty=Decimal(row["spot_net_base"]), perp_qty=Decimal(row["perp_base"]),
                    spot_price=spot_tick.ref_price if spot_tick else None,
                    perp_price=perp_tick.ref_price if perp_tick else None,
                )
            except Exception as exc:
                fields = {
                    "basis_floating_pnl_usd": None, "basis_pnl_scope": "unavailable",
                    "basis_pnl_note": f"开仓成本待核对：{exc}",
                }
            row.update(fields)
            notes = [n for n in row["data_completeness_note"].split("；")
                     if n and n != "开仓基差未获取"]
            if pnl_data["note"] and None in (
                row["realized_funding_usd"], row["realized_borrow_interest_usd"],
                row["realized_trading_fee_usd"],
            ):
                notes.append(pnl_data["note"])
            if fields["basis_pnl_scope"] != "full":
                notes.append(fields["basis_pnl_note"])
            row["data_completeness_note"] = "；".join(notes)
            # A partial valuation must not masquerade as a complete exit estimate.
            components = [row[k] for k in (
                "realized_funding_usd", "realized_borrow_interest_usd", "realized_trading_fee_usd",
            )]
            row["estimated_net_exit_pnl_usd"] = (
                quantize_str(
                    Decimal(components[0]) - Decimal(components[1]) - Decimal(components[2])
                    + Decimal(fields["basis_floating_pnl_usd"])
                    - Decimal(row["estimated_exit_cost_usd"]), 2,
                ) if fields["basis_pnl_scope"] == "full" and all(v is not None for v in components)
                else None
            )
        return rows

    async def check_exposure_and_alert_once(self) -> None:
        """Always-on patrol: square interest drift, push only exposure that stays unresolved."""
        if not self._has_credentials():
            return
        summary = await self.get_portfolio_snapshot(force_refresh=True)
        venue = self.venue.value
        margin_ratio = summary.account_health.margin_ratio
        ratio = Decimal(margin_ratio) if margin_ratio is not None else None
        allowances = self.exposure_allowances()
        open_keys: set[str] = set()
        for pair in summary.pairs:
            ccy = pair.base_ccy
            note = ""
            if self.drift_handler is not None:
                try:
                    note = await self.drift_handler(pair, ratio)
                except Exception as exc:
                    # A broken helper must not blind the exposure check itself.
                    note = f"自动拉平出错 {type(exc).__name__}"
                    logger.warning(f"{ccy} {note}: {exc}")
            priced = Decimal(pair.mark_price) > 0
            exposure = abs(Decimal(pair.net_delta_usdt))
            active = allowances.get(ccy)
            limit = EXPOSURE_PUSH_USDT
            if active is not None:
                limit = max(limit, active.hard_max_unhedged_usdt)
            if priced and exposure <= limit:
                continue
            key = f"{venue}:exposure:{ccy}"
            open_keys.add(key)
            size = f"{exposure:,.0f}U" if priced else "（价格未知）"
            if self._can_alert(key, time.monotonic(), cooldown_sec=600):
                logger.error(
                    f"{venue.upper()} 未对冲敞口 {ccy} {size}：现货 {pair.spot_base}，"
                    f"永续 {pair.perp_base}，{note}"
                )
            await self.push.incident(
                key,
                f"{ccy} 有 {size} 没对冲",
                f"现货 {Decimal(pair.spot_base):,.4f}，永续 {Decimal(pair.perp_base):,.4f}\n"
                + ("抢币任务正在自动补，每秒重试一次。急的话也可以在「订单维护」手动拉平，不会买重。"
                   if self.hedges_by_itself(ccy) else
                   (f"没有自动处理：{note}\n" if note else "")
                   + "请到「订单维护」用加仓拉平或减仓拉平处理。"),
                hold_sec=45 if not priced or exposure >= EXPOSURE_LARGE_USDT else 180,
            )
        for key in self.push.open_keys(f"{venue}:exposure:"):
            if key not in open_keys:
                await self.push.resolve(key)

    async def _exposure_monitor_loop(self) -> None:
        while True:
            await asyncio.sleep(15)
            blind = f"{self.venue.value}:blind"
            try:
                await self.check_exposure_and_alert_once()
                await self.push.resolve(blind)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(f"{self.venue.value.upper()} 敞口巡检失败，无法确认仓位安全: {exc}")
                await self.push.incident(
                    blind,
                    f"连续 10 分钟读不到 {self.venue.value.upper()} 账户",
                    f"系统现在看不到仓位，无法保护账户。请打开交易所 App 确认。\n原因：{exc}",
                    hold_sec=600,
                )

    async def check_risk_and_alert_once(self) -> None:
        """Inspect account margin ratio & funding inversion and emit alerts when needed."""
        if not self._has_credentials():
            return
        summary = await self.get_portfolio_snapshot(force_refresh=True)
        now_mono = time.monotonic()

        venue_label = self.venue.value.upper()
        margin_str = summary.account_health.margin_ratio
        if margin_str is not None:
            margin_ratio = Decimal(margin_str)
            if margin_ratio < self.min_margin_ratio_alert:
                if self._can_alert("margin_ratio", now_mono):
                    await self.notifier.send_alert(
                        title=f"{venue_label} Margin Ratio Alert",
                        message=(
                            f"Unified account margin_ratio={margin_ratio} < "
                            f"threshold={self.min_margin_ratio_alert} (env={self.env.value})"
                        ),
                        severity=AlertSeverity.CRITICAL,
                    )

        cap_mon = summary.capital_monitor
        if cap_mon is not None and cap_mon.imr_utilization_pct is not None:
            imr_pct = Decimal(cap_mon.imr_utilization_pct)
            if imr_pct >= Decimal("90") and self._can_alert("imr_utilization", now_mono):
                sev = AlertSeverity.CRITICAL if imr_pct >= Decimal("95") else AlertSeverity.WARNING
                await self.notifier.send_alert(
                    title=f"{venue_label} IMR Utilization Alert",
                    message=(
                        f"Account IMR utilization={imr_pct}% (available_margin={cap_mon.available_margin_usd} USD, "
                        f"env={self.env.value}); Taker hedge orders risk InsufficientMarginError."
                    ),
                    severity=sev,
                )

        active_symbols: set[str] = set()
        for pair in summary.pairs:
            active_symbols.add(pair.perp_symbol)
            if pair.is_rate_inverted:
                streak = self._inverted_streaks.get(pair.perp_symbol, 0) + 1
                self._inverted_streaks[pair.perp_symbol] = streak
                if streak >= self.inverted_rate_checks_threshold:
                    alert_key = f"invert:{pair.perp_symbol}"
                    if self._can_alert(alert_key, now_mono):
                        await self.notifier.send_alert(
                            title=f"{venue_label} Funding Rate Inversion Alert",
                            message=(
                                f"{pair.perp_symbol} ({pair.direction}) net APR inverted at "
                                f"{pair.net_apr_pct}% for {streak} consecutive checks."
                            ),
                            severity=AlertSeverity.WARNING,
                        )
            else:
                self._inverted_streaks.pop(pair.perp_symbol, None)

        for sym in list(self._inverted_streaks.keys()):
            if sym not in active_symbols:
                self._inverted_streaks.pop(sym, None)

    def _can_alert(self, key: str, now_mono: float, *, cooldown_sec: float | None = None) -> bool:
        prev = self._last_alert_mono.get(key)
        cooldown = self.alert_cooldown_sec if cooldown_sec is None else cooldown_sec
        if prev is not None and (now_mono - prev) < cooldown:
            return False
        self._last_alert_mono[key] = now_mono
        return True

    async def _risk_monitor_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.risk_check_interval_sec)
                if self.risk_alert_enabled:
                    await self.check_risk_and_alert_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"Portfolio risk monitor cycle error: {exc}")


class OkxPortfolioService(VenuePortfolioService):
    """Backwards-compatible OKX alias for `VenuePortfolioService`."""

    def __init__(self, **kwargs: Any) -> None:
        kwargs.setdefault("venue", VenueId.OKX)
        super().__init__(**kwargs)
