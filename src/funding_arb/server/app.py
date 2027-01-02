"""FastAPI application, authentication guard, REST endpoints, and live WebSocket dashboard."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, contextmanager, nullcontext, suppress
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
import json
import os
from functools import partial
from pathlib import Path
import secrets
import time
from typing import Any, Literal, cast
from uuid import uuid4

from dotenv import dotenv_values, find_dotenv, load_dotenv
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from loguru import logger

from funding_arb.config.loader import (
    ExchangeCredentials,
    _parse_strict_bool_env,
    load_credentials,
)
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    AccountMode,
    ArbAction,
    ArbDirection,
    BorrowStatus,
    Environment,
    InstrumentType,
    LegType,
    OrderType,
    SnipeTaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import ConfigValidationError, GatewayError, PrecisionConstraintError, PreTradeCheckError
from funding_arb.core.precision import rebalance_market_batches
from funding_arb.core.types import OrderRequest, SnipeTaskRecord, extract_base_ccy, now_ms
from funding_arb.execution.dust import CleanupPlan, execute_cleanup, plan_cleanup
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.rebalance import execute_rebalance_market
from funding_arb.execution.hedge_metrics import HedgeLatencyTracker, SnipeLatencyTracker
from funding_arb.execution.snipe_engine import BorrowSnipeEngine
from funding_arb.execution.spot_borrow import SpotBorrowQueue
from funding_arb.core.snipe_batches import LEAST_LOAN_USDT, LOAN_USE
from funding_arb.execution.market_snipe import MarketSnipeCreate, MarketSnipeEngine, MarketSnipeUpdate
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.monitor.alerts_v2 import ArbitrageAlertDispatcher
from funding_arb.monitor.notifier import BaseNotifier, NoopNotifier, TelegramNotifier, build_notifier_from_env
from funding_arb.monitor.push_center import PushCenter
from pydantic import TypeAdapter
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.advisor import analyze_capital_efficiency, run_capital_efficiency_advisor
from funding_arb.risk.ledger import RiskLedger
from funding_arb.risk.leverage_engine import apply_portfolio_leverage_plan, plan_portfolio_leverage
from funding_arb.risk.market_snipe import MarketSnipeRisk, preview_batch_limits
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.storage.bill_archive import BillArchive
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.risk.v2 import PRESETS, RiskPolicy
from funding_arb.risk.capital import CapitalSizingParams
from funding_arb.risk.global_risk import (
    CapitalReservationManager,
    GlobalCapitalRiskGate,
    GlobalRiskConfig,
    normalize_margin_ratio_payload,
)
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.server.account_overview import (
    AccountOverviewLiveService,
    collect_account_overview,
)
from funding_arb.storage.basis_paper import read_snapshot, snapshot_path
from funding_arb.strategy.entry_basis import (
    compute_net_apr_pct,
    estimate_entry_basis_preview,
    serialize_entry_basis_preview,
)
from funding_arb.server.portfolio import OkxPortfolioService, VenuePortfolioService, _STABLECOINS
from funding_arb.server.hold_rating import HoldRatings
from funding_arb.server.portfolio_live import STALE_MS, PortfolioLive
from funding_arb.server.premium_watch import PremiumCloseWatcher
from funding_arb.server.risk_monitor import AccountRiskMonitor
from funding_arb.server.auto_close import AutoCloser
from funding_arb.server.auto_snipe import AutoSniper, Scan
from funding_arb.server.closed_positions import ClosedPositionService
from funding_arb.server.daily_brief import build_daily_brief, run_daily_brief
from funding_arb.server.funding_push import run_funding_push
from funding_arb.server.snipe_push import run_snipe_push
from funding_arb.server.drift_flattener import DriftFlattener
from funding_arb.server.reporting import collect_daily_report
from funding_arb.server.scan_margin import PlanLimits
from funding_arb.server.schemas import (
    AccountCapitalMonitorResponse,
    AutoCloseRequest,
    AutoSnipeRequest,
    AutoSnipeResponse,
    CleanupRequest,
    CloseDraftResponse,
    EmergencyCloseAllRequest,
    EmergencyToggleRequest,
    FillItemResponse,
    OpportunityDetailResponse,
    ClosePremiumUpdate,
    PortfolioCloseNowRequest,
    PortfolioPairDetailResponse,
    PortfolioRebalanceRequest,
    PortfolioRebalanceResponse,
    PortfolioSummaryResponse,
    PremiumCloseWatchCreateRequest,
    PremiumCloseWatchResponse,
    PremiumHistoryResponse,
    RiskMonitorToggleRequest,
    SpotBorrowRequest,
    ScanOpportunityResponse,
    ServiceStatusResponse,
    SnipeTaskCreateRequest,
    SnipeBatchCreateRequest,
    SnipeTaskResponse,
    TaskCreateRequest,
    TaskParamRecommendationResponse,
    TaskPreviewResponse,
    TaskSnapshotResponse,
    TaskStopRequest,
    V2ScanResponse,
    dec_to_str,
    quantize_str,
)
from funding_arb.server.supervisor import (
    SymbolConflictError,
    TaskConflictError,
    TaskNotFoundError,
    TaskSupervisor,
)
from funding_arb.strategy.rebalance import plan_dual_leg_rebalance
from funding_arb.strategy.scan_rating import THIN_VOLUME_USDT
from funding_arb.storage.spot_borrow import SpotBorrowStore
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.borrow_stats import compute_borrow_stats

_STATIC_DIR = Path(__file__).resolve().parent / "static"


def _load_cwd_dotenv() -> None:
    found = find_dotenv(usecwd=True)
    if found:
        load_dotenv(dotenv_path=found, override=False)


def resolve_server_venue_env(venue: VenueId = VenueId.OKX) -> tuple[Environment, bool]:
    """Resolve venue runtime mode (`demo` vs `live`) strictly from its env switch."""
    _load_cwd_dotenv()
    env_var = "BINANCE_TESTNET" if venue == VenueId.BINANCE else "OKX_SIMULATED"
    raw_val = os.environ.get(env_var)
    if raw_val is None:
        return Environment.DEMO, True
    simulated = _parse_strict_bool_env(env_var, raw_val)
    return (Environment.DEMO if simulated else Environment.LIVE), simulated


def resolve_server_okx_env() -> tuple[Environment, bool]:
    """Resolve OKX runtime mode (`demo` vs `live`) strictly from `OKX_SIMULATED`."""
    return resolve_server_venue_env(VenueId.OKX)


def _parse_optional_bool_env(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _parse_optional_decimal_env(name: str, default: str) -> Decimal:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return Decimal(default)
    return Decimal(raw.strip())


def _compute_active_open_tasks_remaining_usdt(
    tasks: Sequence[TaskSnapshotResponse],
) -> Decimal:
    """Sum remaining unfilled notional across active OPEN tasks in pure Decimal."""
    total = Decimal("0")
    for t in tasks:
        if not t.is_active or str(t.action).lower() != "open":
            continue
        if t.target_notional_usdt is not None:
            try:
                rem = Decimal(t.target_notional_usdt) - Decimal(t.maker_filled_notional_usdt)
                if rem > Decimal("0"):
                    total += rem
            except (InvalidOperation, ValueError):
                continue
        elif t.target_base_qty is not None and t.ref_price is not None:
            try:
                rem_base = Decimal(t.target_base_qty) - Decimal(t.gross_maker_filled_base)
                ref_px = Decimal(t.ref_price)
                if rem_base > Decimal("0") and ref_px > Decimal("0"):
                    total += rem_base * ref_px
            except (InvalidOperation, ValueError):
                continue
    return total


class _DashboardWsHub:
    """Manages active WebSocket dashboard subscribers and pushes real-time snapshots."""

    def __init__(
        self,
        supervisor: TaskSupervisor,
        *,
        venue: VenueId = VenueId.OKX,
        server_env: Environment,
        simulated: bool,
        push_interval_sec: float = 1.0,
        overview_provider: Callable[[], tuple[int, dict[str, Any] | None]] | None = None,
    ) -> None:
        self._supervisor = supervisor
        self._venue = venue
        self._server_env = server_env
        self._simulated = simulated
        self._push_interval_sec = push_interval_sec
        self._overview_provider = overview_provider
        self._premium_watches_provider: Callable[[], Awaitable[list[PremiumCloseWatchResponse]]] | None = None
        self._clients: set[WebSocket] = set()
        self._wake_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._last_overview_rev: int = -1
        self._last_overview_push_mono: float = 0.0
        self._portfolio_provider: Callable[[], dict[str, Any] | None] | None = None
        self._portfolio_sent: tuple[float, dict[str, Any]] = (float("-inf"), {})
        self._basis_sent: Any = None
        # Clients that asked for changed tasks only; pages opened before an upgrade do not.
        self._delta_clients: set[WebSocket] = set()
        self._tasks_sent: dict[Any, dict[str, Any]] | None = None

    @property
    def watched(self) -> bool:
        return bool(self._clients)

    def set_portfolio_provider(self, provider: Callable[[], dict[str, Any] | None]) -> None:
        self._portfolio_provider = provider

    def _portfolio_frame(self) -> dict[str, Any] | None:
        """At most one table per second, and only when a figure on it moved."""
        sent_mono, sent = self._portfolio_sent
        now_mono = time.monotonic()
        if self._portfolio_provider is None or now_mono - sent_mono < 1.0:
            return None
        try:
            data = self._portfolio_provider()
        except Exception as exc:
            logger.warning("持仓看板推送失败：{}", type(exc).__name__)
            return None
        if data is None:
            return None
        figures = {k: v for k, v in data.items() if k not in {"ts_ms", "basis_monitor"}}
        basis = data.pop("basis_monitor", None)
        if basis != self._basis_sent:
            data["basis_monitor"] = self._basis_sent = basis
        elif figures == sent and now_mono - sent_mono < 10:
            return None
        self._portfolio_sent = (now_mono, figures)
        return {"type": "portfolio", "venue": self._venue.value, "data": data}

    def _only_changed_tasks(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Finished tasks never change; resending all of them each second is 400+ KB."""
        before, tasks = self._tasks_sent, payload["tasks"]
        self._tasks_sent = {t.get("task_id"): t for t in tasks}
        if before is None:
            return payload
        return {
            **payload,
            "partial": True,
            "task_ids": [t.get("task_id") for t in tasks],
            "tasks": [t for t in tasks if before.get(t.get("task_id")) != t],
        }

    def set_overview_provider(
        self, provider: Callable[[], tuple[int, dict[str, Any] | None]] | None
    ) -> None:
        self._overview_provider = provider

    def set_premium_watches_provider(
        self, provider: Callable[[], Awaitable[list[PremiumCloseWatchResponse]]] | None
    ) -> None:
        self._premium_watches_provider = provider

    def notify_change(self) -> None:
        self._wake_event.set()

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._broadcast_loop(), name="ws-dashboard-hub")

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
        self._task = None
        for ws in list(self._clients):
            with suppress(Exception):
                await ws.close(code=1001, reason="Server shutting down")
        self._clients.clear()

    async def build_payload(self) -> dict[str, Any]:
        tasks = await self._supervisor.list_tasks()
        watches = (
            await self._premium_watches_provider()
            if self._premium_watches_provider is not None
            else []
        )
        return {
            "type": "dashboard_snapshot",
            "server_ts_ms": now_ms(),
            "venue": self._venue.value,
            "env": self._server_env.value,
            "simulated": self._simulated,
            "active_task_count": self._supervisor.active_task_count(),
            "tasks": [t.model_dump() for t in tasks],
            "premium_watches": [w.model_dump() for w in watches],
        }

    async def add_client(self, ws: WebSocket, *, delta: bool = False) -> None:
        payload = await self.build_payload()
        await ws.send_json(payload)
        # Joined between two broadcasts, so the next one goes out complete.
        self._tasks_sent = None
        self._portfolio_sent, self._basis_sent = (float("-inf"), {}), None
        if delta:
            self._delta_clients.add(ws)
        self._clients.add(ws)
        if self._overview_provider is not None:
            _, ov_data = self._overview_provider()
            if ov_data is not None:
                await ws.send_json(
                    {"type": "account_overview", "venue": self._venue.value, "data": ov_data}
                )

    def remove_client(self, ws: WebSocket) -> None:
        self._clients.discard(ws)
        self._delta_clients.discard(ws)

    async def _broadcast_loop(self) -> None:
        last_snapshot_mono: float | None = None
        while True:
            try:
                interval = (
                    min(self._push_interval_sec, 0.5)
                    if self._supervisor.active_task_count() > 0
                    else self._push_interval_sec
                )
                with suppress(TimeoutError):
                    async with asyncio.timeout(interval):
                        await self._wake_event.wait()
                self._wake_event.clear()
                if not self._clients:
                    continue
                if last_snapshot_mono is not None:
                    # Notifications may arrive for every fill/market push.
                    # Coalesce display work without delaying trading callbacks.
                    delay = last_snapshot_mono + interval - time.monotonic()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    self._wake_event.clear()
                payload = await self.build_payload()
                changes = self._only_changed_tasks(payload)
                last_snapshot_mono = time.monotonic()
                pf_frame = self._portfolio_frame()
                ov_frame: dict[str, Any] | None = None
                if self._overview_provider is not None:
                    rev, ov_data = self._overview_provider()
                    now_mono = time.monotonic()
                    if (
                        ov_data is not None
                        and rev != self._last_overview_rev
                        and (now_mono - self._last_overview_push_mono) >= 0.5
                    ):
                        self._last_overview_rev = rev
                        self._last_overview_push_mono = now_mono
                        ov_frame = {
                            "type": "account_overview",
                            "venue": self._venue.value,
                            "data": ov_data,
                        }
                dead: list[WebSocket] = []
                for ws in list(self._clients):
                    try:
                        await ws.send_json(changes if ws in self._delta_clients else payload)
                        if ov_frame is not None:
                            await ws.send_json(ov_frame)
                        if pf_frame is not None:
                            await ws.send_json(pf_frame)
                    except Exception:
                        dead.append(ws)
                for ws in dead:
                    self.remove_client(ws)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._tasks_sent = None  # may not have gone out: send everything next time
                logger.warning(f"WebSocket broadcast loop error: {exc}")


@dataclass
class _VenueRuntime:
    venue: VenueId
    env: Environment
    simulated: bool
    db_path: str
    account_mode: AccountMode
    store: SqliteStateStore
    supervisor: TaskSupervisor
    portfolio: VenuePortfolioService
    ws_hub: _DashboardWsHub
    rate_limiter: OkxRateLimiter
    risk_config: GlobalRiskConfig
    reservation_manager: CapitalReservationManager
    position_manager: PositionRiskManager
    alert_dispatcher: ArbitrageAlertDispatcher
    hedge_tracker: HedgeLatencyTracker
    snipe_tracker: SnipeLatencyTracker
    risk_gate: GlobalCapitalRiskGate
    snipe_engine: BorrowSnipeEngine
    premium_watcher: PremiumCloseWatcher | None = None
    market_snipe: MarketSnipeEngine | None = None
    overview_stream: AccountOverviewLiveService | None = None
    live: PortfolioLive | None = None
    emergency_closing: bool = False


def create_app(
    *,
    venue: VenueId = VenueId.OKX,
    venues: Sequence[VenueId] | None = None,
    account_mode: AccountMode | None = None,
    account_modes: dict[VenueId, AccountMode] | None = None,
    db_path: str | Path | None = None,
    binance_db_path: str | Path | None = None,
    db_paths: dict[VenueId, str | Path] | None = None,
    dashboard_token: str | None = None,
    server_env: Environment | None = None,
    server_envs: dict[VenueId, Environment] | None = None,
    credentials_provider: Callable[[], ExchangeCredentials] | None = None,
    credentials_providers: dict[VenueId, Callable[[], ExchangeCredentials]] | None = None,
    notifier: BaseNotifier | None = None,
    gateway_factory: Callable[
        [ExchangeConfig, ExchangeCredentials, AsyncEventBus], BaseExchangeGateway
    ]
    | None = None,
    portfolio_gateway_factory: Callable[
        [ExchangeConfig, ExchangeCredentials, AsyncEventBus], BaseExchangeGateway
    ]
    | None = None,
    engine_factory: Callable[..., ArbitrageExecutionEngine] | None = None,
    ws_push_interval_sec: float = 1.0,
    risk_alert_enabled: bool | None = None,
) -> FastAPI:
    """Create the FastAPI app hosting single- or multi-venue switchable task orchestration and web UI."""
    _load_cwd_dotenv()
    raw_venues = [venue] if venues is None else list(dict.fromkeys(venues))
    if not raw_venues:
        raise ValueError("At least one venue must be configured.")
    for v in raw_venues:
        if v not in {VenueId.OKX, VenueId.BINANCE}:
            raise ValueError(f"Unsupported server venue: {v.value}")
    default_venue = raw_venues[0]

    auth_token = (
        dashboard_token.strip()
        if dashboard_token is not None
        else os.environ.get("DASHBOARD_TOKEN", "").strip()
    )
    credentials_dir = os.getenv("CREDENTIALS_DIRECTORY", "").strip()
    # 未配置 DASHBOARD_TOKEN 时无需任何借币口令，但借币接口仅接受本机/SSH 隧道的同源请求。
    borrow_loopback_only = not auth_token
    borrow_mode = os.getenv("OKX_BORROW_MODE", "spot").strip()
    if borrow_mode not in {"spot", "margin_transfer"}:
        raise ConfigValidationError("OKX_BORROW_MODE must be spot or margin_transfer")
    borrow_env_file = os.getenv("OKX_SPOT_BORROW_ENV_FILE", "").strip()
    if credentials_dir:
        mounted = Path(credentials_dir)
        env_path = mounted / "spot-borrow-config"
        if not borrow_env_file and env_path.is_file():
            borrow_env_file = str(env_path)

    channel = notifier or build_notifier_from_env()
    if isinstance(channel, NoopNotifier) and borrow_env_file and Path(borrow_env_file).is_file():
        # The deployment keeps its Telegram credentials next to the borrow configuration.
        values = dotenv_values(borrow_env_file, interpolate=False)
        token = (values.get("TELEGRAM_BOT_TOKEN") or "").strip()
        chat = (values.get("TELEGRAM_CHAT_ID") or "").strip()
        if token and chat:
            channel = TelegramNotifier(token, chat)
    # Every component shares one gate, so nothing reaches the phone except through it.
    effective_notifier = channel if isinstance(channel, PushCenter) else PushCenter(channel)
    effective_risk_alert = (
        risk_alert_enabled
        if risk_alert_enabled is not None
        else _parse_optional_bool_env("PORTFOLIO_RISK_ALERT_ENABLED", default=False)
    )
    risk_interval_sec = float(os.environ.get("PORTFOLIO_RISK_CHECK_INTERVAL_SEC", "60") or "60")
    min_margin_alert = _parse_optional_decimal_env("PORTFOLIO_MIN_MARGIN_RATIO_ALERT", "1.60")
    inverted_checks = int(os.environ.get("PORTFOLIO_INVERTED_RATE_CHECKS", "3") or "3")

    runtimes: dict[VenueId, _VenueRuntime] = {}
    for v in raw_venues:
        if server_envs is not None and v in server_envs:
            v_env = server_envs[v]
        elif venues is None and server_env is not None:
            v_env = server_env
        else:
            v_env, _ = resolve_server_venue_env(v)
        v_simulated = v_env == Environment.DEMO

        if account_modes is not None and v in account_modes:
            v_account_mode = account_modes[v]
        elif venues is None and account_mode is not None:
            v_account_mode = account_mode
        else:
            v_account_mode = (
                AccountMode.PORTFOLIO_MARGIN
                if v == VenueId.BINANCE
                else AccountMode.UNIFIED_MULTI_CCY
            )

        if db_paths is not None and v in db_paths:
            v_db_path = str(db_paths[v])
        elif v == VenueId.OKX:
            v_db_path = str(db_path if db_path is not None else "data/okx_state.sqlite3")
        else:
            if binance_db_path is not None:
                v_db_path = str(binance_db_path)
            elif venues is None and db_path is not None:
                v_db_path = str(db_path)
            else:
                v_db_path = "data/binance_state.sqlite3"

        if credentials_providers is not None and v in credentials_providers:
            v_creds_fn = credentials_providers[v]
        elif credentials_provider is not None:
            v_creds_fn = credentials_provider
        else:
            v_creds_fn = lambda _v=v, _env=v_env: load_credentials(_v, expected_env=_env)

        v_store = SqliteStateStore(v_db_path)
        v_rate_limiter = OkxRateLimiter()
        v_risk_config = GlobalRiskConfig()
        v_res_mgr = CapitalReservationManager()
        v_pos_mgr = PositionRiskManager(risk_config=v_risk_config)
        v_alerts = ArbitrageAlertDispatcher(effective_notifier)
        v_hedge_tracker = HedgeLatencyTracker()
        v_snipe_tracker = SnipeLatencyTracker()
        rt_holder: list[_VenueRuntime] = []

        def _live_risk_cfg(
            _holder: list[_VenueRuntime] = rt_holder,
            _default: GlobalRiskConfig = v_risk_config,
        ) -> GlobalRiskConfig:
            return _holder[0].snipe_engine.risk_config if _holder else _default

        def _is_reconcile_blocked(_holder: list[_VenueRuntime] = rt_holder) -> bool:
            if not _holder:
                return False
            rt_i = _holder[0]
            return (rt_i.snipe_engine.reconcile_blocked or rt_i.position_manager.has_unresolved_exposures()
                    or bool(rt_i.market_snipe and rt_i.market_snipe.reconcile_blocked))

        def _is_emergency_closing(_holder: list[_VenueRuntime] = rt_holder) -> bool:
            return bool(_holder and _holder[0].emergency_closing)

        v_risk_gate = GlobalCapitalRiskGate(
            reservations=v_res_mgr,
            risk_config_provider=_live_risk_cfg,
            reconcile_blocked_provider=_is_reconcile_blocked,
            emergency_closing_provider=_is_emergency_closing,
            v2_risk_ledger=RiskLedger() if (v == VenueId.OKX and not v_simulated) else None,
            venue=v.value,
            account_mode=v_account_mode,
        )

        v_portfolio: VenuePortfolioService
        if v == VenueId.OKX:
            v_portfolio = OkxPortfolioService(
                env=v_env,
                simulated=v_simulated,
                credentials_provider=v_creds_fn,
                notifier=effective_notifier,
                gateway_factory=portfolio_gateway_factory,
                risk_alert_enabled=effective_risk_alert,
                risk_check_interval_sec=risk_interval_sec,
                min_margin_ratio_alert=min_margin_alert,
                inverted_rate_checks_threshold=inverted_checks,
                rate_limiter=v_rate_limiter,
                state_store=v_store,
            )
        else:
            v_portfolio = VenuePortfolioService(
                venue=v,
                account_mode=v_account_mode,
                env=v_env,
                simulated=v_simulated,
                credentials_provider=v_creds_fn,
                notifier=effective_notifier,
                gateway_factory=portfolio_gateway_factory,
                risk_alert_enabled=effective_risk_alert,
                risk_check_interval_sec=risk_interval_sec,
                min_margin_ratio_alert=min_margin_alert,
                inverted_rate_checks_threshold=inverted_checks,
                rate_limiter=v_rate_limiter,
                state_store=v_store,
            )

        v_supervisor = TaskSupervisor(
            state_store=v_store,
            venue=v,
            default_account_mode=v_account_mode,
            server_env=v_env,
            simulated=v_simulated,
            state_db_path=v_db_path,
            credentials_provider=v_creds_fn,
            notifier=effective_notifier,
            gateway_factory=gateway_factory,
            engine_factory=engine_factory,
            rate_limiter=v_rate_limiter,
            hedge_tracker=v_hedge_tracker,
            risk_config_provider=_live_risk_cfg,
            reservation_manager=v_res_mgr,
            capital_risk_gate=v_risk_gate,
            account_gateway_provider=lambda _pf=v_portfolio: _pf._gateway,
            reconcile_blocked_provider=_is_reconcile_blocked,
            emergency_closing_provider=_is_emergency_closing,
        )

        v_ws_hub = _DashboardWsHub(
            v_supervisor,
            venue=v,
            server_env=v_env,
            simulated=v_simulated,
            push_interval_sec=ws_push_interval_sec,
        )
        v_supervisor.set_on_event(v_ws_hub.notify_change)

        v_premium_watcher = PremiumCloseWatcher(
            state_store=v_store,
            supervisor=v_supervisor,
            venue=v,
            server_env=v_env,
            default_account_mode=v_account_mode,
            credentials_provider=v_creds_fn,
            notifier=effective_notifier,
            emergency_closing_provider=_is_emergency_closing,
            on_change=v_ws_hub.notify_change,
        )
        v_ws_hub.set_premium_watches_provider(v_premium_watcher.list_watches)

        async def _launch_snipe_batch(
            snipe_rec: SnipeTaskRecord,
            batch_usdt: Decimal,
            _sup: TaskSupervisor = v_supervisor,
            _pm: PositionRiskManager = v_pos_mgr,
        ) -> dict[str, Any]:
            req = TaskCreateRequest(
                parent_snipe_task_id=snipe_rec.task_id,
                spot_symbol=snipe_rec.spot_symbol,
                perp_symbol=snipe_rec.perp_symbol,
                direction=snipe_rec.direction,
                action=ArbAction.OPEN,
                maker_leg=LegType.SPOT,
                target_notional_usdt=batch_usdt,
            )
            try:
                snap = await _sup.start_task(req)
                if snap.spot_orderbook and snap.perp_orderbook:
                    sp_mid = snap.spot_orderbook.best_bid or snap.spot_orderbook.best_ask
                    pp_mid = snap.perp_orderbook.best_ask or snap.perp_orderbook.best_bid
                    if sp_mid and pp_mid:
                        _pm.record_entry_basis(
                            snipe_rec.ccy, Decimal(sp_mid), Decimal(pp_mid)
                        )
                return {
                    "execution_task_id": snap.task_id,
                    "planned_notional_usdt": str(batch_usdt),
                    "error": "",
                }
            except Exception as exc:
                return {"execution_task_id": None, "error": str(exc)}

        async def _snipe_alert_cb(
            ev_type: str,
            title: str,
            msg: str,
            _disp: ArbitrageAlertDispatcher = v_alerts,
        ) -> bool:
            return await _disp.notify_event(ev_type, title, msg)

        v_snipe_engine = BorrowSnipeEngine(
            store=v_store,
            gateway_provider=v_portfolio._get_gateway,
            market_gateway_provider=v_portfolio._get_market_gateway,
            risk_config=v_risk_config,
            rate_limiter=v_rate_limiter,
            reservation_manager=v_res_mgr,
            execution_launcher=_launch_snipe_batch,
            execution_inspector=v_supervisor.get_execution_settlement_status,
            execution_stopper=lambda tid, r, _sup=v_supervisor: _sup.stop_task(tid, reason=r),
            capital_risk_gate=v_risk_gate,
            snipe_latency_tracker=v_snipe_tracker,
            emergency_closing_provider=_is_emergency_closing,
            alert_callback=_snipe_alert_cb,
            has_credentials=v_portfolio._has_credentials,
            on_change=v_ws_hub.notify_change,
        )

        async def _patrol_gateway_provider(_pf: VenuePortfolioService = v_portfolio) -> Any:
            if not _pf._has_credentials():
                return None
            return await _pf._get_gateway()

        async def _managed_ccys(_sup=v_supervisor, _holder=rt_holder):
            ccys = set(await _sup.list_managed_ccys())
            if _holder and _holder[0].market_snipe:
                ccys.update(t.ccy for t in _holder[0].market_snipe.tasks.values() if t.spot_notional > 0)
            return list(ccys)


        async def _managed_cap(ccy, _sup=v_supervisor, _holder=rt_holder):
            cap = await _sup.compute_managed_position_cap(ccy)
            if _holder and _holder[0].market_snipe:
                if _holder[0].market_snipe.hedges_by_itself(ccy):
                    raise ValueError("循环抢币正在自动补对冲，暂不允许巡检并发平仓")
                for t in _holder[0].market_snipe.tasks.values():
                    if t.ccy == ccy:
                        if t.runner and not t.runner.done() or t.pending or t.hedge_failed:
                            raise ValueError("循环抢币尚未收尾，暂不允许巡检并发平仓")
                        cap += await _sup._remaining_close_qty(t.task_id, t.acc, ArbDirection.NEGATIVE)
            return cap


        async def _stop_coin(ccy, reason, _sup=v_supervisor, _holder=rt_holder):
            if (reason == "emergency_exposure" and _holder and _holder[0].market_snipe
                    and _holder[0].market_snipe.only_hedges(ccy)):
                logger.warning("Position risk patrol: {} sells nothing until its hedge is bought", ccy)
            elif _holder and _holder[0].market_snipe:
                logger.warning("Position risk patrol requests entry pause: {} ({})", ccy, reason)
                await _holder[0].market_snipe.stop_entries(
                    ccy=ccy, settle=True, reason=f"持仓风控要求暂停：{reason}")
            return await _sup.stop_open_tasks_for_ccy(ccy, reason=reason)

        v_pos_mgr.configure_runtime(
            gateway_provider=_patrol_gateway_provider,
            managed_ccys_provider=_managed_ccys,
            managed_cap_provider=_managed_cap,
            stop_open_tasks_fn=_stop_coin,
            realized_pnl_provider=lambda ccys, _pf=v_portfolio, _st=v_store: _pf.fetch_realized_pnl_data(
                state_store=_st, managed_ccys=ccys
            ),
            alert_callback=_snipe_alert_cb,
            emergency_closing_checker=_is_emergency_closing,
            active_tasks_provider=v_supervisor.active_execution_allowances,
            on_patrol_change=v_ws_hub.notify_change,
        )

        rt_obj = _VenueRuntime(
            venue=v,
            env=v_env,
            simulated=v_simulated,
            db_path=v_db_path,
            account_mode=v_account_mode,
            store=v_store,
            supervisor=v_supervisor,
            portfolio=v_portfolio,
            ws_hub=v_ws_hub,
            rate_limiter=v_rate_limiter,
            risk_config=v_risk_config,
            reservation_manager=v_res_mgr,
            position_manager=v_pos_mgr,
            alert_dispatcher=v_alerts,
            hedge_tracker=v_hedge_tracker,
            snipe_tracker=v_snipe_tracker,
            risk_gate=v_risk_gate,
            snipe_engine=v_snipe_engine,
            premium_watcher=v_premium_watcher,
        )
        rt_holder.append(rt_obj)
        if v == VenueId.OKX:
            ms_path = Path(v_db_path).with_name(Path(v_db_path).stem + ".market-snipe.sqlite3")

            def _market_entry_blocked(_tid, _check=_is_reconcile_blocked, _emergency=_is_emergency_closing):
                return _check() or _emergency()

            def _pending_targets_for_leverage(frame, _rt=rt_obj):
                out: dict[str, Decimal] = {}
                px_map = {c.symbol.upper(): c.px for c in frame.coins}
                if _rt.market_snipe is not None:
                    for t in _rt.market_snipe.tasks.values():
                        if t.status in {"completed", "stopped"}:
                            continue
                        rem_u = max(Decimal("0"), t.request.target_notional_usdt - t.spot_notional)
                        px = px_map.get(t.ccy.upper(), Decimal("0"))
                        if rem_u > Decimal("0") and px > Decimal("0"):
                            out[t.ccy.upper()] = max(out.get(t.ccy.upper(), Decimal("0")), rem_u / px)
                for m in _rt.supervisor._active_tasks.values():
                    if m.done or m.config.task.action != ArbAction.OPEN:
                        continue
                    sym = m.config.task.symbol_base.upper()
                    px = px_map.get(sym, Decimal("0"))
                    rem_b = Decimal("0")
                    if m.config.task.target_base_qty is not None:
                        rem_b = max(Decimal("0"), m.config.task.target_base_qty - m.engine.accumulator.gross_maker_filled_base)
                    elif m.config.task.target_notional_usdt is not None and px > Decimal("0"):
                        rem_u = max(Decimal("0"), m.config.task.target_notional_usdt - m.engine.accumulator.maker_filled_notional_usdt)
                        rem_b = rem_u / px
                    if rem_b > Decimal("0"):
                        out[sym] = max(out.get(sym, Decimal("0")), rem_b)
                return out

            rt_obj.market_snipe = MarketSnipeEngine(
                store=MarketSnipeStore(ms_path),
                gateway_provider=v_portfolio._get_gateway,
                risk=MarketSnipeRisk(
                    gate=v_risk_gate,
                    reservations=v_res_mgr,
                    risk_config_provider=_live_risk_cfg,
                    blocked_provider=_market_entry_blocked,
                    close_provider=v_supervisor.market_close_activity,
                    pending_targets_provider=_pending_targets_for_leverage,
                ),
                alert=_snipe_alert_cb,
                on_change=v_ws_hub.notify_change,
            )
            v_portfolio.market_snipe_store = rt_obj.market_snipe.store
            v_portfolio.hedges_by_itself = rt_obj.market_snipe.hedges_by_itself

            v_pos_mgr.configure_runtime(pending_hedges_provider=rt_obj.market_snipe.patrol_hedges)

            async def _market_sources(ccy, _engine=rt_obj.market_snipe, _sup=v_supervisor):
                return {
                    t.task_id: await _sup._remaining_close_qty(t.task_id, t.acc, ArbDirection.NEGATIVE)
                    for t in _engine.tasks.values()
                    if t.ccy == ccy
                }

            v_supervisor.configure_external_open_positions(
                sources=_market_sources, stop_open=rt_obj.market_snipe.stop_entries,
                close_guard=rt_obj.market_snipe.ensure_close_allowed,
            )
            rt_obj.overview_stream = AccountOverviewLiveService(
                v_portfolio,
                state_store=v_store,
                market_snipe_store=rt_obj.market_snipe.store,
                on_update=v_ws_hub.notify_change,
            )
            v_ws_hub.set_overview_provider(rt_obj.overview_stream.get_latest)

        runtimes[v] = rt_obj

    default_rt = runtimes[default_venue]
    available_venue_values = [v.value for v in runtimes.keys()]
    spot_borrow_queue: SpotBorrowQueue | None = None
    dedicated_borrow_gateway: OkxExchangeGateway | None = None
    okx_runtime = runtimes.get(VenueId.OKX)

    async def get_spot_borrow_gateway() -> OkxExchangeGateway:
        nonlocal dedicated_borrow_gateway
        assert okx_runtime is not None
        if borrow_mode == "margin_transfer" or not borrow_env_file:
            return cast(OkxExchangeGateway, await okx_runtime.portfolio._get_gateway())
        if dedicated_borrow_gateway is None:
            try:
                with Path(borrow_env_file).open(encoding="utf-8-sig") as source:
                    values = dotenv_values(stream=source, interpolate=False)
            except OSError as exc:
                raise PreTradeCheckError("无法读取 OKX_SPOT_BORROW_ENV_FILE") from exc
            if _parse_strict_bool_env("OKX_SIMULATED", values.get("OKX_SIMULATED", "0") or ""):
                raise PreTradeCheckError("独立借币配置必须使用实盘凭据")
            creds = ExchangeCredentials(
                api_key=(values.get("OKX_API_KEY") or "").strip(),
                api_secret=(values.get("OKX_API_SECRET") or "").strip(),
                passphrase=(values.get("OKX_PASSPHRASE") or "").strip(),
                simulated=False,
            )
            if not (creds.api_key and creds.api_secret and creds.passphrase):
                raise PreTradeCheckError("独立借币配置的 OKX 凭据不完整")
            dedicated_borrow_gateway = OkxExchangeGateway(
                ExchangeConfig(), creds, AsyncEventBus(), rate_limiter=okx_runtime.rate_limiter
            )
        return dedicated_borrow_gateway

    if okx_runtime is not None and not okx_runtime.simulated:
        spot_borrow_queue = SpotBorrowQueue(
            SpotBorrowStore(Path(okx_runtime.db_path).with_name("spot_borrow.sqlite3")),
            get_spot_borrow_gateway, effective_notifier, mode=borrow_mode,
        )

    closed_positions: ClosedPositionService | None = None
    if okx_runtime is not None and not okx_runtime.simulated:
        closed_positions = ClosedPositionService(
            okx_runtime.portfolio,
            BillArchive(Path(okx_runtime.db_path).with_name("account_bills.sqlite3")),
        )
        okx_runtime.portfolio.ledger = closed_positions

    def _borrowing(coin: str) -> bool:
        """Whether a loop task of this coin is at work, or will go on by itself."""
        engine = okx_runtime.market_snipe
        return engine is not None and any(
            t.ccy == coin and t.keep_running for t in engine.tasks.values())

    auto_closer: AutoCloser | None = None
    if closed_positions is not None:
        auto_closer = AutoCloser(
            supervisor=okx_runtime.supervisor,
            store=okx_runtime.store,
            ledger=closed_positions,
            premium_watcher=okx_runtime.premium_watcher,
            market=okx_runtime.portfolio._get_market_gateway,
            portfolio=lambda: okx_runtime.live.fresh_view() if okx_runtime.live else None,
            push=effective_notifier,
            blocked=lambda: okx_runtime.emergency_closing,
            borrowing=_borrowing,
        )

    def _being_closed(coin: str) -> bool:
        pair = f"{coin}-USDT", f"{coin}-USDT-SWAP"
        watcher = okx_runtime.premium_watcher
        return okx_runtime.supervisor.running_close(*pair) is not None or (
            watcher is not None
            and watcher.find_active_watch(*pair, ArbDirection.NEGATIVE) is not None)

    async def _scan_to_snipe() -> Scan:
        """Every reverse coin that can be graded A, and the closes of the recent tasks."""
        tasks = await okx_runtime.supervisor.list_tasks()

        async def context():
            return (await capital_execution_context(okx_runtime, tasks))[1]

        closed: dict[str, int] = {}
        for task in tasks:
            if task.action == ArbAction.CLOSE.value and (
                    Decimal(task.gross_maker_filled_base) or Decimal(task.gross_taker_filled_base)):
                coin = task.symbol_base.upper()
                closed[coin] = max(closed.get(coin, 0), task.updated_ts_ms)
        rows = await okx_runtime.portfolio.scan_opportunities(
            margin_context=context, top=100, min_volume=THIN_VOLUME_USDT,
            direction=ArbDirection.NEGATIVE.value, check_borrow_availability=True,
            borrow_filter="supported",
        )
        return Scan(rows, closed)

    auto_sniper: AutoSniper | None = None
    if closed_positions is not None and okx_runtime.market_snipe is not None:
        auto_sniper = AutoSniper(
            engine=lambda: okx_runtime.market_snipe,
            scan=_scan_to_snipe,
            live=lambda: okx_runtime.live,
            store=okx_runtime.store,
            reserve=lambda coin: reserve_asset(coin),
            risk_config=lambda: okx_runtime.snipe_engine.risk_config,
            closing=_being_closed,
            blocked=lambda: okx_runtime.emergency_closing,
        )

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        monitors = []
        for rt in runtimes.values():
            await rt.supervisor.startup()
            if rt.market_snipe:
                await rt.market_snipe.initialize()
            await rt.portfolio.start()
            if rt.premium_watcher is not None:
                await rt.premium_watcher.start()
            with suppress(Exception):
                rec_res = await rt.snipe_engine.recover_on_startup()
                rt.risk_config = rt.snipe_engine.risk_config
                rt.position_manager.update_risk_config(rt.risk_config)
                if not rec_res.get("reconciled", True):
                    await rt.alert_dispatcher.notify_restart_recovery(
                        f"[{rt.venue.value.upper()}] 重启对账受阻: {rec_res.get('reason')}"
                    )
            with suppress(Exception):
                samples = await rt.store.query_hedge_metrics(limit=200)
                if samples:
                    rt.hedge_tracker.load_samples(samples)
            rt.snipe_engine.start()
            rt.position_manager.start()
            rt.ws_hub.start()
            if (
                rt.overview_stream is not None
                and rt.venue == VenueId.OKX
                and not rt.simulated
                and rt.portfolio._has_credentials()
            ):
                rt.overview_stream.start()
                ratings = HoldRatings(rt.portfolio)
                rt.live = PortfolioLive(
                    rt.portfolio, rt.overview_stream, partial(read_dashboard, rt),
                    ledger=closed_positions, auto_close=auto_closer, ratings=ratings,
                    watched=lambda hub=rt.ws_hub: hub.watched,
                )
                rt.ws_hub.set_portfolio_provider(rt.live.frame)
                monitors.append(asyncio.create_task(rt.live.run(), name="portfolio-live"))
                monitors.append(asyncio.create_task(
                    ratings.run(rt.live.fresh_view), name="hold-rating"))
            if rt.venue == VenueId.OKX and not rt.simulated and rt.portfolio._has_credentials():
                monitors.append(asyncio.create_task(AccountRiskMonitor(rt).run()))
        brief_hour = int(os.getenv("DAILY_BRIEF_HOUR", "").strip() or "9")
        if (
            okx_runtime is not None
            and not okx_runtime.simulated
            and okx_runtime.portfolio._has_credentials()
            and effective_notifier.configured
            and brief_hour >= 0
        ):
            async def _last_brief() -> str | None:
                saved = await okx_runtime.store.load_global_risk_config(config_key="daily_brief")
                return (saved or {}).get("date")

            async def _save_brief(date: str) -> None:
                await okx_runtime.store.save_global_risk_config(
                    {"date": date}, config_key="daily_brief"
                )

            monitors.append(asyncio.create_task(run_daily_brief(
                push=effective_notifier,
                collect=lambda: _daily_report(okx_runtime),
                load_last=_last_brief,
                save_last=_save_brief,
                hour=brief_hour,
            ), name="daily-brief"))
        if closed_positions is not None and okx_runtime.portfolio._has_credentials():
            monitors.append(asyncio.create_task(closed_positions.run(), name="closed-positions"))
            monitors.append(asyncio.create_task(auto_closer.run(), name="auto-close"))
            if auto_sniper is not None:
                monitors.append(asyncio.create_task(auto_sniper.run(), name="auto-snipe"))
            if effective_notifier.configured:
                async def _last_funding() -> int | None:
                    saved = await okx_runtime.store.load_global_risk_config(
                        config_key="funding_push")
                    return (saved or {}).get("settled_ts_ms")

                async def _save_funding(ts: int) -> None:
                    await okx_runtime.store.save_global_risk_config(
                        {"settled_ts_ms": ts}, config_key="funding_push"
                    )

                monitors.append(asyncio.create_task(run_funding_push(
                    push=effective_notifier,
                    ledger=closed_positions,
                    portfolio=lambda: okx_runtime.live.fresh_view() if okx_runtime.live else None,
                    load_last=_last_funding,
                    save_last=_save_funding,
                ), name="funding-push"))
        if (
            okx_runtime is not None
            and okx_runtime.market_snipe is not None
            and not okx_runtime.simulated
            and okx_runtime.portfolio._has_credentials()
            and effective_notifier.configured
        ):
            async def _load_caught() -> dict[str, list[str]] | None:
                return await okx_runtime.store.load_global_risk_config(config_key="snipe_push")

            async def _save_caught(reported: dict[str, list[str]]) -> None:
                await okx_runtime.store.save_global_risk_config(reported, config_key="snipe_push")

            monitors.append(asyncio.create_task(run_snipe_push(
                push=effective_notifier,
                tasks=okx_runtime.market_snipe.tasks.values,
                load_reported=_load_caught,
                save_reported=_save_caught,
            ), name="snipe-push"))
        if spot_borrow_queue is not None:
            monitors.append(asyncio.create_task(spot_borrow_queue.run(), name="spot-borrow"))
        app_instance.state.runtimes = runtimes
        app_instance.state.default_venue = default_venue
        app_instance.state.supervisor = default_rt.supervisor
        app_instance.state.portfolio = default_rt.portfolio
        app_instance.state.premium_watcher = default_rt.premium_watcher
        try:
            yield
        finally:
            for job in monitors:
                job.cancel()
            await asyncio.gather(*monitors, return_exceptions=True)
            if dedicated_borrow_gateway is not None:
                await dedicated_borrow_gateway.close()
            for rt in reversed(list(runtimes.values())):
                if rt.market_snipe:
                    await rt.market_snipe.shutdown()
                with suppress(Exception):
                    await rt.position_manager.stop()
                with suppress(Exception):
                    await rt.snipe_engine.stop()
                with suppress(Exception):
                    await rt.ws_hub.stop()
                if rt.overview_stream is not None:
                    with suppress(Exception):
                        await rt.overview_stream.stop()
                if rt.premium_watcher is not None:
                    with suppress(Exception):
                        await rt.premium_watcher.stop()
                with suppress(Exception):
                    await rt.supervisor.shutdown()
                with suppress(Exception):
                    await rt.portfolio.close()

    title = (
        "Funding-Arb Multi-Venue Console"
        if len(runtimes) > 1
        else f"Funding-Arb {'Binance' if default_venue == VenueId.BINANCE else 'OKX'} Console"
    )
    app = FastAPI(
        title=title,
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.runtimes = runtimes
    app.state.default_venue = default_venue
    app.state.supervisor = default_rt.supervisor
    app.state.portfolio = default_rt.portfolio
    account_overview_cache: dict[str, tuple[float, dict[str, Any]]] = {}
    account_overview_locks: dict[str, asyncio.Lock] = {}

    def _resolve_runtime(venue_param: str | None) -> _VenueRuntime:
        if venue_param is None or not venue_param.strip():
            return default_rt
        raw_v = venue_param.strip().lower()
        try:
            v_enum = VenueId(raw_v)
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail=f"Unsupported venue: {venue_param!r}"
            ) from exc
        rt = runtimes.get(v_enum)
        if rt is None:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Venue {v_enum.value!r} is not enabled on this server "
                    f"(enabled: {available_venue_values})"
                ),
            )
        return rt

    if _STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")

    def _extract_http_token(request: Request) -> str | None:
        auth_header = request.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            return auth_header[7:].strip()
        header_tok = request.headers.get("x-dashboard-token")
        if header_tok:
            return header_tok.strip()
        query_tok = request.query_params.get("token")
        if query_tok:
            return query_tok.strip()
        cookie_tok = request.cookies.get("dashboard_token")
        if cookie_tok:
            return cookie_tok.strip()
        return None

    def _verify_token(candidate: str | None) -> bool:
        if not auth_token:
            return True
        if not candidate:
            return False
        return secrets.compare_digest(candidate, auth_token)

    async def require_auth(request: Request) -> None:
        if not _verify_token(_extract_http_token(request)):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Unauthorized: valid DASHBOARD_TOKEN required.",
            )

    # Task creation persists asynchronously. Keep it mutually exclusive with a
    # cleanup for that asset, without delaying pause/stop or unrelated markets.
    busy_assets: set[str] = set()

    @asynccontextmanager
    async def reserve_asset(ccy: str):
        if ccy in busy_assets:
            raise HTTPException(409, f"{ccy} 正在创建任务或清理零头，请稍后复核")
        busy_assets.add(ccy)
        try:
            yield
        finally:
            busy_assets.remove(ccy)

    def require_spot_borrow_queue() -> SpotBorrowQueue:
        if spot_borrow_queue is None:
            raise HTTPException(403, detail="独立借币需启用 OKX 实盘环境")
        return spot_borrow_queue

    async def require_spot_borrow_auth(request: Request) -> None:
        if borrow_loopback_only:
            loopback = {"127.0.0.1", "::1"}
            if (
                request.client is None or request.client.host not in loopback
                or request.url.hostname not in loopback | {"localhost"}
                or any(header in request.headers for header in ("forwarded", "x-forwarded-for", "x-forwarded-host"))
            ):
                raise HTTPException(403, detail="借币面板仅支持本地或 SSH 隧道访问")
            origin = f"{request.url.scheme}://{request.url.netloc}"
            if request.method != "GET" and request.headers.get("origin") != origin:
                raise HTTPException(403, detail="请从同源借币面板提交操作")
            return
        if not secrets.compare_digest(_extract_http_token(request) or "", auth_token):
            raise HTTPException(401, detail="Unauthorized: valid DASHBOARD_TOKEN required.")

    @app.get("/api/spot-borrow/config", dependencies=[Depends(require_spot_borrow_auth)])
    async def spot_borrow_config() -> dict:
        queue = require_spot_borrow_queue()
        return {
            "mode": queue.mode, "telegram_configured": effective_notifier.configured,
            "auth_required": not borrow_loopback_only,
        }

    @app.get("/api/spot-borrow/tasks", dependencies=[Depends(require_spot_borrow_auth)])
    async def spot_borrow_tasks() -> list[dict]:
        queue = require_spot_borrow_queue()
        try:
            tasks = await queue.tasks()
        except (ConfigValidationError, PreTradeCheckError) as exc:
            raise HTTPException(400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(503, detail="无法读取 OKX 账户配置") from exc
        return [task.snapshot(now_ms()) for task in tasks]

    @app.post("/api/spot-borrow/tasks", status_code=201, dependencies=[Depends(require_spot_borrow_auth)])
    async def create_spot_borrow_task(request: SpotBorrowRequest) -> dict:
        queue = require_spot_borrow_queue()
        try:
            async with reserve_asset(request.ccy.strip().upper()):
                task = await queue.add(request.ccy, request.amount)
        except (ValueError, ConfigValidationError, PreTradeCheckError) as exc:
            raise HTTPException(400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(503, detail="无法读取 OKX 账户配置") from exc
        return task.snapshot(now_ms())

    @app.post("/api/spot-borrow/tasks/{task_id}/{action}", status_code=204,
              dependencies=[Depends(require_spot_borrow_auth)])
    async def control_spot_borrow_task(task_id: str, action: Literal["pause", "resume", "stop"]) -> Response:
        queue = require_spot_borrow_queue()
        try:
            await queue.control(task_id, "run" if action == "resume" else action)
        except ValueError as exc:
            raise HTTPException(409, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(404, detail="借币任务不存在或已结束") from exc
        except (ConfigValidationError, PreTradeCheckError) as exc:
            raise HTTPException(400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(503, detail="无法读取 OKX 账户配置") from exc
        return Response(status_code=204)

    async def require_market_snipe() -> MarketSnipeEngine:
        rt = runtimes.get(VenueId.OKX)
        if rt is None or rt.market_snipe is None:
            raise HTTPException(403, detail="循环市价抢币仅支持 OKX")
        await rt.market_snipe.initialize()
        return rt.market_snipe


    # Public preview cache is deliberately independent of the execution risk frames.
    plan_cache = {}
    plan_lock = asyncio.Lock()

    @app.get("/api/v2/market-snipe/plan", dependencies=[Depends(require_auth)])
    async def market_snipe_plan(
        ccy: str = Query(pattern=r"^[A-Z0-9]{1,24}$"),
        target_notional_usdt: Decimal = Query(gt=0, le=Decimal("100000000"), decimal_places=12),
        refresh: bool = False,
    ):
        rt = runtimes.get(VenueId.OKX)
        if rt is None or rt.market_snipe is None:
            raise HTTPException(403, detail="循环市价抢币仅支持 OKX")
        try:
            async with asyncio.timeout(8), plan_lock:
                cached = plan_cache.get(ccy)
                gw = None
                if refresh or not cached or not 0 <= now_ms() - cached[0] < 10000:
                    plan_cache.pop(ccy, None)
                    gw = await rt.portfolio._get_market_gateway()
                    limits = await preview_batch_limits(gw, ccy)
                    if len(plan_cache) >= 64:
                        plan_cache.pop(next(iter(plan_cache)))
                    plan_cache[ccy] = (now_ms(), limits)
                ts, limits = plan_cache[ccy]
            plan = limits.plan_limits(target_notional_usdt)
            preview_fields: dict[str, Any] = {}
            if gw is None:
                with suppress(Exception):
                    gw = await rt.portfolio._get_market_gateway()
            if gw is not None and callable(getattr(gw, "get_orderbook", None)):
                spot_sym = f"{ccy}-USDT"
                perp_sym = f"{ccy}-USDT-SWAP"
                spot_book = perp_book = None
                funding_snap = borrow_snap = None
                fee_rates = None

                async def _safe_plan_book(sym: str, inst_type: InstrumentType):
                    with suppress(Exception):
                        return await gw.get_orderbook(sym, inst_type, depth=20)
                    return None

                async def _safe_plan_funding():
                    with suppress(Exception):
                        fn = getattr(gw, "get_funding_snapshot", None)
                        if callable(fn):
                            return await fn(perp_sym)
                    return None

                async def _safe_plan_borrow():
                    cached_b = rt.portfolio._cached_borrow_map.get(ccy)
                    if cached_b is not None:
                        return cached_b
                    with suppress(Exception):
                        fn = getattr(gw, "get_all_borrow_rates", None)
                        if callable(fn):
                            return (await fn()).get(ccy)
                    return None

                async def _safe_plan_fees():
                    with suppress(Exception):
                        return await rt.portfolio.get_coin_fee_rates(
                            use_account_fees=True, spot_symbol=spot_sym, perp_symbol=perp_sym
                        )
                    return None

                spot_book, perp_book, funding_snap, borrow_snap, fee_rates = await asyncio.gather(
                    _safe_plan_book(spot_sym, InstrumentType.MARGIN),
                    _safe_plan_book(perp_sym, InstrumentType.PERP),
                    _safe_plan_funding(),
                    _safe_plan_borrow(),
                    _safe_plan_fees(),
                )
                if spot_book is None:
                    spot_book = await _safe_plan_book(spot_sym, InstrumentType.SPOT)
                if fee_rates is not None:
                    batch_clip = plan.get("next_batch_usdt") or min(target_notional_usdt, Decimal("500"))
                    net_apr_pct = compute_net_apr_pct(funding_snap, borrow_snap, ArbDirection.NEGATIVE)
                    preview_fields = serialize_entry_basis_preview(
                        estimate_entry_basis_preview(
                            direction=ArbDirection.NEGATIVE,
                            action=ArbAction.OPEN,
                            notional_usdt=target_notional_usdt,
                            clip_usdt=batch_clip,
                            spot_book=spot_book,
                            perp_book=perp_book,
                            fee_rates=fee_rates,
                            mode="dual_taker",
                            net_apr_pct=net_apr_pct,
                        )
                    )
                lent = borrow_snap and (borrow_snap.loan_quota, borrow_snap.used_limit)
                if lent and None not in lent and spot_book is not None and spot_book.best_bid:
                    free = max(Decimal(0), lent[0] - lent[1]) * spot_book.best_bid.price
                    if free < target_notional_usdt:
                        preview_fields["loan_limit_note"] = (
                            f"OKX 最多借给这个账户 {lent[0].normalize():,f} {ccy}，已借 {lent[1]:,.0f}，"
                            f"还能借约 {free:,.0f} U。"
                            + ("启动时目标会自动改成能借到的数。" if free * LOAN_USE >= LEAST_LOAN_USDT
                               else "不到 100 U 算借满，启动后不会下单。"))
            return TypeAdapter(dict).dump_python(
                dict(ccy=ccy, ts_ms=ts, target_usdt=target_notional_usdt, **plan, **preview_fields),
                mode="json",
            )
        except ValueError as exc:
            raise HTTPException(422, detail=str(exc)) from exc
        except (GatewayError, TimeoutError, KeyError, ArithmeticError) as exc:
            raise HTTPException(503, detail="未取得完整 OKX 公开限额，请核对币种后刷新") from exc

    @app.get("/api/v2/market-snipe/tasks", dependencies=[Depends(require_auth)])
    async def list_market_snipes():
        return (await require_market_snipe()).list_tasks()

    @app.get("/api/v2/market-snipe/tasks/{task_id}/risk", dependencies=[Depends(require_auth)])
    async def market_snipe_risk_preview(task_id: str):
        engine = await require_market_snipe()
        if task_id not in engine.tasks:
            raise HTTPException(404, detail="循环抢币任务不存在")
        try:
            gw = await runtimes[VenueId.OKX].portfolio._get_gateway()
            result = await engine.risk.preview(engine.tasks[task_id], gw)
            return TypeAdapter(dict).dump_python(result, mode="json")
        except (ValueError, GatewayError) as exc:
            return dict(valid=False, reasons=[str(exc)])

    @app.post("/api/risk/v2/reconcile-reservations", dependencies=[Depends(require_auth)])
    async def reconcile_risk_reservations():
        rt = runtimes.get(VenueId.OKX)
        if rt is None or rt.simulated:
            raise HTTPException(409, detail="仅支持 OKX 实盘账户预占对账")
        monitor = AccountRiskMonitor(rt)
        before = monitor.ledger.snapshot()['reservations']
        gw = await rt.portfolio._get_gateway()
        for row in before:
            await monitor.reconcile_terminal_owner(gw, row['owner'])
        after = monitor.ledger.snapshot()['reservations']
        retained = {r['owner'] for r in after}
        return dict(released=[r for r in before if r['owner'] not in retained], retained=after)


    @app.post("/api/v2/market-snipe/tasks", status_code=201, dependencies=[Depends(require_auth)])
    async def create_market_snipe(request: MarketSnipeCreate):
        engine = await require_market_snipe()
        try:
            async with reserve_asset(request.ccy):
                return await engine.create(request.request())
        except ValueError as exc:
            raise HTTPException(409, detail=str(exc)) from exc


    def require_auto_sniper() -> AutoSniper:
        if auto_sniper is None:
            raise HTTPException(404, detail="自动循环抢币仅支持 OKX 实盘账户")
        return auto_sniper

    @app.get("/api/v2/market-snipe/auto", dependencies=[Depends(require_auth)])
    async def get_auto_snipe() -> AutoSnipeResponse:
        return await require_auto_sniper().view()

    @app.put("/api/v2/market-snipe/auto", dependencies=[Depends(require_auth)])
    async def set_auto_snipe(payload: AutoSnipeRequest) -> AutoSnipeResponse:
        sniper = require_auto_sniper()
        try:
            await sniper.switch(payload.enabled)
        except ValueError as exc:
            raise HTTPException(409, detail=str(exc)) from exc
        return await sniper.view()

    @app.patch("/api/v2/market-snipe/tasks/{task_id}", dependencies=[Depends(require_auth)])
    async def update_market_snipe(task_id: str, request: MarketSnipeUpdate):
        engine = await require_market_snipe()
        try:
            return await engine.update_parameters(task_id, request)
        except KeyError as exc:
            raise HTTPException(404, detail="循环抢币任务不存在") from exc
        except ValueError as exc:
            raise HTTPException(409, detail=str(exc)) from exc

    @app.post("/api/v2/market-snipe/tasks/{task_id}/{action}", dependencies=[Depends(require_auth)])
    async def control_market_snipe(task_id: str, action: Literal["start", "pause", "resume", "stop", "reconcile"]):
        engine = await require_market_snipe()
        try:
            if action in {"start", "resume"}:
                async with reserve_asset(engine.tasks[task_id].ccy):
                    return await engine.control(task_id, action)
            return await engine.control(task_id, action)
        except KeyError as exc:
            raise HTTPException(404, detail="循环抢币任务不存在") from exc
        except ValueError as exc:
            raise HTTPException(409, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(503, detail="交易所核对暂不可用，原订单和风险预占已保留") from exc

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def index(request: Request, response: Response) -> HTMLResponse:
        index_path = _STATIC_DIR / "index.html"
        if not index_path.exists():
            raise HTTPException(status_code=404, detail="Dashboard UI assets not found.")
        html = index_path.read_text(encoding="utf-8")
        res = HTMLResponse(content=html)
        q_tok = request.query_params.get("token")
        if auth_token and q_tok and secrets.compare_digest(q_tok.strip(), auth_token):
            res.set_cookie(
                key="dashboard_token",
                value=auth_token,
                httponly=True,
                samesite="strict",
            )
        return res

    @app.get(
        "/api/status", response_model=ServiceStatusResponse, dependencies=[Depends(require_auth)]
    )
    async def get_status(venue: str | None = Query(default=None)) -> ServiceStatusResponse:
        rt = _resolve_runtime(venue)
        health = await rt.portfolio.get_account_health(force_refresh=False)
        all_tasks = await rt.supervisor.list_tasks()
        return ServiceStatusResponse(
            status="ok",
            venue=rt.venue.value,
            available_venues=available_venue_values,
            market_snipe_plan_enabled=VenueId.OKX in runtimes and runtimes[VenueId.OKX].market_snipe is not None,
            env=rt.env.value,
            simulated=rt.simulated,
            auth_required=bool(auth_token),
            active_task_count=rt.supervisor.active_task_count(),
            total_task_count=len(all_tasks),
            risk_monitor_enabled=rt.portfolio.risk_alert_enabled,
            account_health=health,
            server_ts_ms=now_ms(),
        )

    @app.get(
        "/api/portfolio",
        response_model=PortfolioSummaryResponse,
        dependencies=[Depends(require_auth)],
    )
    async def get_portfolio(
        venue: str | None = Query(default=None),
        refresh: bool = Query(default=True),
    ) -> PortfolioSummaryResponse:
        rt = _resolve_runtime(venue)
        try:
            if rt.live is None or not rt.live.running:
                return await read_dashboard(rt, refresh)
            if refresh or rt.live.age_ms is None or rt.live.age_ms > STALE_MS:
                await rt.live.refresh(force=True)
            return rt.live.view()
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    async def read_dashboard(rt, refresh: bool) -> PortfolioSummaryResponse:
        tasks = await rt.supervisor.list_tasks()
        active_rem, execution_policy = await capital_execution_context(rt, tasks)
        summary = await rt.portfolio.get_portfolio_snapshot(
            force_refresh=refresh,
            active_open_tasks_remaining_usdt=active_rem,
            state_store=rt.store,
            market_snipe_store=rt.market_snipe.store if rt.market_snipe else None,
        )
        if rt.venue == VenueId.OKX and not rt.simulated:
            if execution_policy:
                summary = await rt.portfolio.portfolio_dashboard(summary, execution_policy, active_rem)
            path = snapshot_path(rt.store.db_path)
            if path.is_file():
                snapshot = await asyncio.to_thread(read_snapshot, path)
                summary = summary.model_copy(update={"basis_monitor": snapshot})
        if execution_policy:
            summary.capital_monitor = await rt.portfolio.get_account_capital_snapshot(
                params=CapitalSizingParams(target_margin_ratio=Decimal(execution_policy['post_open']),
                                           reserve_margin_pct=Decimal(execution_policy['reserve_pct'])),
                active_open_tasks_remaining_usdt=active_rem, force_refresh=False,
            )
            summary.capital_monitor.execution_policy = execution_policy
        return summary

    def okx_risk_runtime(venue):
        rt = _resolve_runtime(venue)
        if rt.venue != VenueId.OKX or rt.simulated:
            raise HTTPException(409, "V2 逐币模型仅用于 OKX 实盘跨币种全仓")
        return rt

    async def capital_execution_context(rt, tasks):
        """Count each owner/family once across live tasks and the in-memory ledger."""
        if rt.venue != VenueId.OKX or rt.simulated:
            return _compute_active_open_tasks_remaining_usdt(tasks), None
        held = await rt.reservation_manager.snapshot()
        groups = {}
        # A waiting task is a plan, not a margin debit. Keep its coin out of
        # the extra basket while leaving the capital tab's target total intact.
        busy = {t.symbol_base for t in tasks if t.is_active and t.symbol_base}
        parents = {t.task_id: t.parent_snipe_task_id or t.task_id for t in tasks}
        for owner, amount in held['reserved_usdt_by_task'].items():
            key = parents.get(owner, owner)
            groups[key] = max(groups.get(key, Decimal('0')), Decimal(str(amount)))
        for t in tasks:
            key = parents[t.task_id]
            remaining = _compute_active_open_tasks_remaining_usdt([t])
            groups[key] = max(groups.get(key, Decimal('0')), remaining)
        if rt.market_snipe:
            for t in rt.market_snipe.tasks.values():
                if t.control == 'run':
                    busy.add(t.request.ccy)
                    remaining = max(Decimal('0'), t.request.target_notional_usdt - t.spot_notional)
                    groups[t.task_id] = max(groups.get(t.task_id, Decimal('0')), remaining)
        state = rt.risk_gate.v2_risk_ledger.snapshot()
        policy = state['policy'].model_dump(mode='json')
        policy.update(busy_symbols=sorted(busy), reserved_notional_usd=state['total_reserved_usd'],
                      reservations=state['reservations'],
                      source='V2 实际执行阈值；逐币容量以任务实际风控评估为准')
        return sum(groups.values(), Decimal('0')), policy

    @app.get("/api/risk/v2/policy", dependencies=[Depends(require_auth)])
    async def get_risk_policy(venue: str | None = None):
        okx_risk_runtime(venue)
        state = RiskLedger().snapshot()
        return {"policy": state["policy"], "presets": PRESETS, "reducing": bool(state["reducing"]),
                "reserved_usd": state["reserved_usd"]}

    @app.get("/api/risk/v2/status", dependencies=[Depends(require_auth)])
    async def get_risk_status(venue: str | None = None):
        rt = okx_risk_runtime(venue)
        ledger = RiskLedger()
        state = ledger.snapshot()
        policy = state["policy"]
        try:
            if not rt.portfolio._has_credentials():
                raise ValueError("尚未配置实盘只读账户访问")
            async with rt.portfolio._gateway_lock:
                gw = await rt.portfolio._get_gateway()
                cfg = await gw.http.get("/api/v5/account/config", auth=True)
                if not cfg or cfg[0].get("acctLv") != "3":
                    raise ValueError("账户模式与 OKX 跨币种全仓模型不符")
                health = await gw.get_account_health()
            equity = health.adjusted_equity_usd
            if (not equity or equity <= 0 or health.initial_margin_usd is None
                    or not 0 <= now_ms()-health.ts_ms <= 20000):
                raise ValueError("账户数据缺失或过期")
            if health.margin_ratio is None and (health.initial_margin_usd or health.maintenance_margin_usd):
                raise ValueError("官方 MM 缺失")
            result = dict(valid=True, mm=health.margin_ratio,
                          level=policy.level(health.margin_ratio) if health.margin_ratio is not None else "normal",
                          imr_pct=100*health.initial_margin_usd/equity, equity=equity,
                          available=health.available_margin_usd,reserve=equity*policy.reserve_pct/100,
                          reducing=bool(state["reducing"]), ts_ms=health.ts_ms)
            return TypeAdapter(dict).dump_python(result,mode="json")
        except Exception as exc:
            return {"valid": False, "reason": str(exc) if isinstance(exc,ValueError) else type(exc).__name__}

    @app.put("/api/risk/v2/policy", dependencies=[Depends(require_auth)])
    async def save_risk_policy(policy: RiskPolicy, venue: str | None = None):
        okx_risk_runtime(venue)
        RiskLedger().save(policy)
        return policy

    @app.post("/api/risk/v2/simulate", dependencies=[Depends(require_auth)])
    async def simulate_risk(payload: Simulation, venue: str | None = None):
        rt = okx_risk_runtime(venue)
        try:
            if not rt.portfolio._has_credentials():
                raise ValueError("未配置只读账户访问")
            async with rt.portfolio._gateway_lock:
                gateway = await rt.portfolio._get_gateway()
                result = await assess(gateway, RiskLedger(), payload, Decimal("20"), compare=True)
                cfg = rt.snipe_engine.risk_config
                model_cap = result["max_open_usdt"]
                probe = model_cap or max(Decimal(".01"), result["minimum_usdt"])
                gate_args = dict(
                    ccy=payload.symbol, spot_symbol=payload.symbol+"-USDT",
                    perp_symbol=payload.symbol+"-USDT-SWAP", direction=payload.direction,
                    ref_price=result["price_usdt"], gateway=gateway,
                    confirmed_perp_leverage=result["perp_leverage"],
                    confirmed_margin_leverage=result["borrow_leverage"],
                    external_active_open_usdt=await rt.supervisor._compute_external_active_open_usdt(),
                    prefer_official_simulation=False,
                )
                gate = await rt.risk_gate.evaluate_open_risk(planned_notional_usdt=probe,
                    single_slice_usdt=min(probe, cfg.single_exec_max_usdt), **gate_args)
                if not gate.allowed and 0 < gate.max_allowed_notional_usdt < probe:
                    probe = gate.max_allowed_notional_usdt
                    gate = await rt.risk_gate.evaluate_open_risk(planned_notional_usdt=probe,
                        single_slice_usdt=min(probe, cfg.single_exec_max_usdt), **gate_args)
                capacity = min(model_cap, probe, gate.max_allowed_notional_usdt) if gate.allowed else Decimal("0")
                if result["step_usdt"]:
                    capacity = (capacity // result["step_usdt"]) * result["step_usdt"]
                if capacity < result["minimum_usdt"]:
                    capacity = Decimal("0")
                if not gate.allowed or capacity < model_cap:
                    result["bottleneck"] = result["primary_bottleneck"] = "global_gate"
                    result["limit_origin"] = "internal"
                    result["limit_origin_label"] = "全局开仓风控"
                    if not gate.allowed:
                        result["reasons"].insert(0, gate.reason)
                    result["actionable_remediation"].insert(0, "核对策略名义预算、并发预占与对账状态")
                result.update(v2_capacity_usdt=model_cap, max_open_usdt=capacity, max_open=capacity*result["usd_per_usdt"],
                              admitted_open_usdt=min(capacity, result["admitted_open_usdt"]),
                              complete_pairs=int(capacity / 1000), auto_enabled=cfg.auto_live_execution_enabled,
                              global_total_pct=cfg.total_strategy_max_equity_pct)
                result["admitted_open_usd"] = result["admitted_open_usdt"] * result["usd_per_usdt"]
                for item in result["capacity_breakdown"]:
                    if item["key"] in {"depth_executable", "immediate_batch_liquidity"}:
                        item["executable_usdt"] = capacity
                if not 0 <= now_ms() - result["ts_ms"] <= 20000:
                    raise ValueError("全局风控复核期间市场快照已过期")
            return TypeAdapter(dict).dump_python(result, mode="json")
        except Exception as exc:
            reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            return {"valid": False, "max_open_usdt": "0", "complete_pairs": 0, "reasons": [reason]}

    async def _collect_pending_target_base_by_ccy(rt, frame) -> dict[str, Decimal]:
        out: dict[str, Decimal] = {}
        px_map = {c.symbol.upper(): c.px for c in frame.coins}
        if rt.market_snipe is not None:
            for t in rt.market_snipe.tasks.values():
                if t.status in {"completed", "stopped"}:
                    continue
                rem_u = max(Decimal("0"), t.request.target_notional_usdt - t.spot_notional)
                px = px_map.get(t.ccy.upper(), Decimal("0"))
                if rem_u > Decimal("0") and px > Decimal("0"):
                    out[t.ccy.upper()] = max(out.get(t.ccy.upper(), Decimal("0")), rem_u / px)
        for m in rt.supervisor._active_tasks.values():
            if m.done or m.config.task.action != ArbAction.OPEN:
                continue
            sym = m.config.task.symbol_base.upper()
            px = px_map.get(sym, Decimal("0"))
            rem_b = Decimal("0")
            if m.config.task.target_base_qty is not None:
                rem_b = max(
                    Decimal("0"),
                    m.config.task.target_base_qty - m.engine.accumulator.gross_maker_filled_base,
                )
            elif m.config.task.target_notional_usdt is not None and px > Decimal("0"):
                rem_u = max(
                    Decimal("0"),
                    m.config.task.target_notional_usdt - m.engine.accumulator.maker_filled_notional_usdt,
                )
                rem_b = rem_u / px
            if rem_b > Decimal("0"):
                out[sym] = max(out.get(sym, Decimal("0")), rem_b)
        if rt.snipe_engine is not None:
            for rec in await rt.snipe_engine.list_tasks():
                if rec.state.value in {"completed", "canceled", "closed", "failed"}:
                    continue
                sym = rec.ccy.upper()
                px = px_map.get(sym, Decimal("0"))
                if rec.remaining_notional_usdt > Decimal("0") and px > Decimal("0"):
                    out[sym] = max(
                        out.get(sym, Decimal("0")),
                        rec.remaining_notional_usdt / px,
                    )
        return out

    @app.get("/api/risk/v2/advisor", dependencies=[Depends(require_auth)])
    async def get_risk_advisor(
        venue: str | None = None,
        symbol: str | None = Query(default=None),
        direction: ArbDirection = Query(default=ArbDirection.NEGATIVE),
        amount_usdt: Decimal = Query(default=Decimal("1000"), ge=0),
    ):
        rt = okx_risk_runtime(venue)
        try:
            if not rt.portfolio._has_credentials():
                raise ValueError("未配置只读账户访问")
            async with rt.portfolio._gateway_lock:
                gateway = await rt.portfolio._get_gateway()
                sym = symbol.strip().upper() if symbol and symbol.strip() else None
                if not sym:
                    positions = await gateway.get_all_swap_positions()
                    active = next((p for p in positions if p.position_base != 0), None)
                    sym = active.base_ccy.strip().upper() if active else "BTC"
                frame, usd = await read_frame(gateway, sym, direction, Decimal("20"))
                pending_map = await _collect_pending_target_base_by_ccy(rt, frame)
                policy = RiskLedger().snapshot()["policy"]
                result = await asyncio.to_thread(
                    analyze_capital_efficiency,
                    frame,
                    policy,
                    usd_per_usdt=usd,
                    target_symbol=sym,
                    target_direction=direction,
                    planned_add_usdt=amount_usdt,
                    now_ts_ms=now_ms(),
                    pending_target_base_by_ccy=pending_map,
                )
            return TypeAdapter(dict).dump_python(result, mode="json")
        except Exception as exc:
            reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            return {"valid": False, "reason": reason}

    @app.get("/api/risk/v2/leverage/preview", dependencies=[Depends(require_auth)])
    async def preview_portfolio_leverage(
        venue: str | None = None,
        symbol: str | None = Query(default=None),
        direction: ArbDirection = Query(default=ArbDirection.NEGATIVE),
        amount_usdt: Decimal = Query(default=Decimal("0"), ge=0),
    ):
        rt = okx_risk_runtime(venue)
        try:
            if not rt.portfolio._has_credentials():
                raise ValueError("未配置只读账户访问")
            async with rt.portfolio._gateway_lock:
                gateway = await rt.portfolio._get_gateway()
                sym = symbol.strip().upper() if symbol and symbol.strip() else None
                if not sym:
                    positions = await gateway.get_all_swap_positions()
                    active = next((p for p in positions if p.position_base != 0), None)
                    sym = active.base_ccy.strip().upper() if active else "BTC"
                frame, usd = await read_frame(gateway, sym, direction, Decimal("20"))
                pending_map = await _collect_pending_target_base_by_ccy(rt, frame)
                policy = RiskLedger().snapshot()["policy"]
                report = await asyncio.to_thread(
                    analyze_capital_efficiency,
                    frame,
                    policy,
                    usd_per_usdt=usd,
                    target_symbol=sym,
                    target_direction=direction,
                    planned_add_usdt=amount_usdt,
                    now_ts_ms=now_ms(),
                    pending_target_base_by_ccy=pending_map,
                )
            return TypeAdapter(dict).dump_python(report, mode="json")
        except Exception as exc:
            reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            return {"valid": False, "reason": reason}

    @app.post("/api/risk/v2/leverage/optimize", dependencies=[Depends(require_auth)])
    async def optimize_portfolio_leverage(
        payload: dict[str, Any] | None = None,
        venue: str | None = None,
    ):
        rt = okx_risk_runtime(venue)
        body = payload or {}
        raw_sym = body.get("symbol")
        sym_input = str(raw_sym).strip().upper() if raw_sym else None
        direction = ArbDirection(str(body.get("direction") or "negative"))
        amount_usdt = Decimal(str(body.get("amount_usdt") or "0"))
        try:
            if not rt.portfolio._has_credentials():
                raise ValueError("未配置交易凭据")
            async with rt.portfolio._gateway_lock:
                gateway = await rt.portfolio._get_gateway()
                sym = sym_input
                if not sym:
                    positions = await gateway.get_all_swap_positions()
                    active = next((p for p in positions if p.position_base != 0), None)
                    sym = active.base_ccy.strip().upper() if active else "BTC"
                before_frame, usd = await read_frame(gateway, sym, direction, Decimal("20"))
                pending_map = await _collect_pending_target_base_by_ccy(rt, before_frame)
                policy = RiskLedger().snapshot()["policy"]
                target_coin = next(
                    (c for c in before_frame.coins if c.symbol == sym), before_frame.coins[0]
                )
                rem_usd = amount_usdt * usd if sym_input and amount_usdt > 0 else Decimal("0")
                rem_base = rem_usd / target_coin.px if target_coin.px > 0 else Decimal("0")
                plan = plan_portfolio_leverage(
                    frame=before_frame,
                    policy=policy,
                    target_symbol=sym if sym_input else None,
                    target_direction=direction,
                    planned_remaining_base=rem_base,
                    planned_remaining_usd=rem_usd,
                    pending_target_base_by_ccy=pending_map,
                    allow_increase=True,
                    allow_decrease=bool(sym_input and amount_usdt > 0),
                )
                apply_res = await apply_portfolio_leverage_plan(
                    gateway,
                    plan,
                    allow_increase=True,
                    allow_decrease=bool(sym_input and amount_usdt > 0),
                    require_target_step_down=False,
                )
                if apply_res.get("applied"):
                    after_frame, _ = await read_frame(gateway, sym, direction, Decimal("20"))
                else:
                    after_frame = before_frame
                report = await asyncio.to_thread(
                    analyze_capital_efficiency,
                    after_frame,
                    policy,
                    usd_per_usdt=usd,
                    target_symbol=sym,
                    target_direction=direction,
                    planned_add_usdt=amount_usdt,
                    now_ts_ms=now_ms(),
                    pending_target_base_by_ccy=pending_map,
                )
            out = {
                "valid": True,
                "before": {
                    "imr_usd": before_frame.imr,
                    "avail_eq_usd": before_frame.available,
                    "mm": before_frame.mm,
                },
                "after": {
                    "imr_usd": after_frame.imr,
                    "avail_eq_usd": after_frame.available,
                    "mm": after_frame.mm,
                },
                "summary": plan.summary,
                "report": report,
                **apply_res,
            }
            return TypeAdapter(dict).dump_python(out, mode="json")
        except Exception as exc:
            reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            return {"valid": False, "reason": reason}

    @app.get(
        "/api/account/capital",
        response_model=AccountCapitalMonitorResponse,
        dependencies=[Depends(require_auth)],
    )
    async def get_account_capital(
        venue: str | None = Query(default=None),
        refresh: bool = Query(default=True),
        target_margin_ratio: str = Query(default="2.00"),
        planned_perp_leverage: str = Query(default="3"),
        planned_margin_leverage: str = Query(default="3"),
        reserve_margin_pct: str = Query(default="10"),
        spot_collateral_discount: str = Query(default="0.85"),
        assumed_perp_mmr_pct: str | None = Query(default=None),
        assumed_margin_mmr_pct: str | None = Query(default=None),
        stress_price_move_pct: str = Query(default="30"),
        stress_basis_shock_pct: str = Query(default="2"),
        max_arb_leverage_cap: str | None = Query(default=None),
    ) -> AccountCapitalMonitorResponse:
        rt = _resolve_runtime(venue)
        try:
            def _opt_dec(val: str | None) -> Decimal | None:
                if val is None or not val.strip():
                    return None
                return Decimal(val.strip())

            params = CapitalSizingParams(
                target_margin_ratio=Decimal(target_margin_ratio.strip()),
                planned_perp_leverage=Decimal(planned_perp_leverage.strip()),
                planned_margin_leverage=Decimal(planned_margin_leverage.strip()),
                reserve_margin_pct=Decimal(reserve_margin_pct.strip()),
                spot_collateral_discount=Decimal(spot_collateral_discount.strip()),
                assumed_perp_mmr_pct=_opt_dec(assumed_perp_mmr_pct),
                assumed_margin_mmr_pct=_opt_dec(assumed_margin_mmr_pct),
                stress_price_move_pct=Decimal(stress_price_move_pct.strip()),
                stress_basis_shock_pct=Decimal(stress_basis_shock_pct.strip()),
                max_arb_leverage_cap=_opt_dec(max_arb_leverage_cap),
            )
            tasks = await rt.supervisor.list_tasks()
            active_rem, execution_policy = await capital_execution_context(rt, tasks)
            if execution_policy:
                params = replace(params, target_margin_ratio=Decimal(execution_policy['post_open']),
                                 reserve_margin_pct=Decimal(execution_policy['reserve_pct']))
            result = await rt.portfolio.get_account_capital_snapshot(
                params=params,
                active_open_tasks_remaining_usdt=active_rem,
                force_refresh=refresh,
            )
            result.execution_policy = execution_policy
            return result
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid capital monitor parameter: {exc}"
            ) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get("/api/account/overview", dependencies=[Depends(require_auth)])
    async def get_account_overview(
        venue: str | None = Query(default=None),
        refresh: bool = Query(default=False),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        if rt.overview_stream is not None and rt.overview_stream.is_running:
            if not refresh:
                _, latest = rt.overview_stream.get_latest()
                if latest is not None:
                    return latest
            try:
                return await rt.overview_stream.refresh_now(force_bills=True)
            except GatewayError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
        venue_key = rt.venue.value
        lock = account_overview_locks.setdefault(venue_key, asyncio.Lock())
        async with lock:
            now_mono = time.monotonic()
            cached = account_overview_cache.get(venue_key)
            if not refresh and cached is not None and (now_mono - cached[0]) < 15.0:
                return cached[1]
            try:
                data = await collect_account_overview(
                    rt.portfolio,
                    state_store=rt.store,
                    market_snipe_store=rt.market_snipe.store if rt.market_snipe else None,
                    force_refresh=refresh,
                )
            except GatewayError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            account_overview_cache[venue_key] = (time.monotonic(), data)
            return data

    @app.post("/api/portfolio/risk-monitor", dependencies=[Depends(require_auth)])
    async def toggle_risk_monitor(
        payload: RiskMonitorToggleRequest,
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        enabled = rt.portfolio.set_risk_monitor(payload.enabled)
        return {"risk_monitor_enabled": enabled}

    @app.get(
        "/api/scan",
        response_model=list[ScanOpportunityResponse],
        dependencies=[Depends(require_auth)],
    )
    async def scan_opportunities(
        venue: str | None = Query(default=None),
        top: int = Query(default=15, ge=1, le=100),
        min_volume: str = Query(default="1000000"),
        margin_rank: bool = Query(default=False),
        plan_mm_pct: Decimal = Query(default=Decimal("600"), ge=100, le=100000),
        plan_coin_cap: Decimal = Query(default=Decimal("10000"), ge=0),
        direction: str = Query(default="all"),
        holding_days: str = Query(default="7"),
        only_borrowable: bool = Query(default=False),
        min_borrow_usdt: str | None = Query(default=None),
        check_borrow: bool = Query(default=False),
        positive_collateral: Literal["all", "eligible", "ineligible"] = Query(default="all"),
        borrow_filter: Literal["all", "supported", "available", "zero", "unsupported", "unknown"] = Query(default="all"),
    ) -> list[ScanOpportunityResponse]:
        rt = _resolve_runtime(venue)
        if rt.venue != VenueId.OKX and positive_collateral != "all":
            raise HTTPException(400, "正套有效抵押筛选仅支持 OKX")
        if rt.venue != VenueId.OKX and borrow_filter != "all":
            raise HTTPException(400, "能否借币筛选仅支持 OKX")
        dir_norm = direction.strip().lower()
        if dir_norm not in {"all", "positive", "negative"}:
            raise HTTPException(
                status_code=400, detail="direction must be one of: all, positive, negative"
            )
        try:
            min_vol_dec = Decimal(min_volume.strip())
            hold_days_dec = Decimal(holding_days.strip())
            min_borrow_dec = (
                Decimal(min_borrow_usdt.strip())
                if min_borrow_usdt is not None and min_borrow_usdt.strip()
                else None
            )
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid numeric scan parameter: {exc}"
            ) from exc
        if (
            not min_vol_dec.is_finite()
            or not hold_days_dec.is_finite()
            or min_vol_dec < Decimal("0")
            or hold_days_dec <= Decimal("0")
        ):
            raise HTTPException(
                status_code=400,
                detail="min_volume must be >= 0, holding_days must be > 0",
            )
        if min_borrow_dec is not None and (
            not min_borrow_dec.is_finite() or min_borrow_dec < Decimal("0")
        ):
            raise HTTPException(
                status_code=400,
                detail="min_borrow_usdt must be a finite number >= 0",
            )

        async def scan_context():
            _, policy = await capital_execution_context(rt, await rt.supervisor.list_tasks())
            return policy

        try:
            return await rt.portfolio.scan_opportunities(
                margin_context=scan_context if margin_rank and rt.venue == VenueId.OKX else None,
                pin_grades=True,
                plan_limits=PlanLimits(plan_mm_pct / 100, plan_coin_cap or None),
                top=top,
                min_volume=min_vol_dec,
                direction=dir_norm,
                holding_days=hold_days_dec,
                only_borrowable=only_borrowable,
                min_borrow_usdt=min_borrow_dec,
                check_borrow_availability=check_borrow,
                positive_collateral=positive_collateral,
                borrow_filter=borrow_filter,
            )
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get(
        "/api/premium/history",
        response_model=PremiumHistoryResponse,
        dependencies=[Depends(require_auth)],
    )
    async def get_premium_history(
        spot_symbol: str = Query(..., min_length=3),
        perp_symbol: str = Query(..., min_length=3),
        window: str = Query(default="7d"),
        refresh: bool = Query(default=False),
        venue: str | None = Query(default=None),
    ) -> PremiumHistoryResponse:
        rt = _resolve_runtime(venue)
        window_norm = window.strip().lower()
        if window_norm not in {"24h", "7d", "30d"}:
            raise HTTPException(
                status_code=400, detail="window must be one of: 24h, 7d, 30d"
            )
        spot_clean = spot_symbol.strip().upper()
        perp_clean = perp_symbol.strip().upper()
        if not spot_clean or not perp_clean:
            raise HTTPException(
                status_code=400, detail="spot_symbol and perp_symbol must be non-empty"
            )
        try:
            return await rt.portfolio.get_premium_history(
                spot_symbol=spot_clean,
                perp_symbol=perp_clean,
                window=window_norm,
                force_refresh=refresh,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get(
        "/api/opportunity/detail",
        response_model=OpportunityDetailResponse,
        dependencies=[Depends(require_auth)],
    )
    async def get_opportunity_detail(
        perp_symbol: str = Query(..., min_length=3),
        spot_symbol: str | None = Query(default=None),
        direction: str | None = Query(default=None),
        maker_leg: str = Query(default="spot"),
        notional_usdt: str = Query(default="2000"),
        slice_usdt: str = Query(default="500"),
        maker_fee_bps: str | None = Query(default=None),
        taker_fee_bps: str | None = Query(default=None),
        use_account_fees: bool = Query(default=True),
        refresh: bool = Query(default=False),
        venue: str | None = Query(default=None),
    ) -> OpportunityDetailResponse:
        rt = _resolve_runtime(venue)
        dir_enum: ArbDirection | None = None
        if direction is not None and direction.strip():
            dir_norm = direction.strip().lower()
            if dir_norm not in {"positive", "negative"}:
                raise HTTPException(
                    status_code=400,
                    detail="direction must be one of: positive, negative",
                )
            dir_enum = ArbDirection(dir_norm)

        leg_norm = maker_leg.strip().lower()
        if leg_norm not in {"spot", "perp"}:
            raise HTTPException(
                status_code=400, detail="maker_leg must be one of: spot, perp"
            )
        leg_enum = LegType(leg_norm)

        try:
            notional_dec = Decimal(notional_usdt.strip())
            slice_dec = Decimal(slice_usdt.strip())
            maker_fee_dec = (
                Decimal(maker_fee_bps.strip())
                if maker_fee_bps is not None and maker_fee_bps.strip()
                else None
            )
            taker_fee_dec = (
                Decimal(taker_fee_bps.strip())
                if taker_fee_bps is not None and taker_fee_bps.strip()
                else None
            )
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid numeric parameter: {exc}"
            ) from exc

        if not (
            notional_dec.is_finite()
            and slice_dec.is_finite()
            and notional_dec > Decimal("0")
            and slice_dec > Decimal("0")
        ):
            raise HTTPException(
                status_code=400,
                detail="notional_usdt and slice_usdt must be finite numbers > 0",
            )
        if maker_fee_dec is not None and not maker_fee_dec.is_finite():
            raise HTTPException(status_code=400, detail="maker_fee_bps must be finite")
        if taker_fee_dec is not None and not taker_fee_dec.is_finite():
            raise HTTPException(status_code=400, detail="taker_fee_bps must be finite")

        try:
            return await rt.portfolio.get_opportunity_detail(
                perp_symbol=perp_symbol,
                spot_symbol=spot_symbol,
                direction=dir_enum,
                maker_leg=leg_enum,
                notional_usdt=notional_dec,
                slice_usdt=slice_dec,
                maker_fee_bps=maker_fee_dec,
                taker_fee_bps=taker_fee_dec,
                use_account_fees=use_account_fees,
                force_refresh=refresh,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    def _closed_positions() -> ClosedPositionService:
        if closed_positions is None:
            raise HTTPException(status_code=404, detail="已平仓盈亏仅支持 OKX 实盘账户")
        return closed_positions

    @app.get("/api/portfolio/closed", dependencies=[Depends(require_auth)])
    async def get_closed_positions(refresh: bool = Query(default=False)) -> dict[str, Any]:
        service = _closed_positions()
        if refresh:
            with suppress(Exception):  # the reason is part of the answer
                await service.sync()
        return await service.overview()

    @app.get("/api/account/pnl-calendar", dependencies=[Depends(require_auth)])
    async def get_pnl_calendar(
        month: str | None = Query(default=None, pattern=r"^\d{4}-(0[1-9]|1[0-2])$"),
        refresh: bool = Query(default=False),
    ) -> dict[str, Any]:
        service = _closed_positions()
        if refresh:
            with suppress(Exception):  # the reason is part of the answer
                await service.sync()
        return await service.calendar(month)

    @app.get("/api/portfolio/closed/{round_id}", dependencies=[Depends(require_auth)])
    async def get_closed_position(round_id: str) -> dict[str, Any]:
        found = await _closed_positions().detail(round_id)
        if found is None:
            raise HTTPException(status_code=404, detail="没有这条平仓记录")
        return found

    @app.get(
        "/api/portfolio/pair-detail",
        response_model=PortfolioPairDetailResponse,
        dependencies=[Depends(require_auth)],
    )
    async def get_portfolio_pair_detail(
        perp_symbol: str = Query(..., min_length=3),
        spot_symbol: str | None = Query(default=None),
        direction: str | None = Query(default=None),
        refresh: bool = Query(default=False),
        venue: str | None = Query(default=None),
    ) -> PortfolioPairDetailResponse:
        rt = _resolve_runtime(venue)
        dir_enum: ArbDirection | None = None
        if direction is not None and direction.strip():
            dir_norm = direction.strip().lower()
            if dir_norm not in {"positive", "negative"}:
                raise HTTPException(
                    status_code=400,
                    detail="direction must be one of: positive, negative",
                )
            dir_enum = ArbDirection(dir_norm)
        try:
            return await rt.portfolio.get_portfolio_pair_detail(
                perp_symbol=perp_symbol,
                spot_symbol=spot_symbol,
                direction=dir_enum,
                state_store=rt.store,
                market_snipe_store=rt.market_snipe.store if rt.market_snipe else None,
                force_refresh=refresh,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get(
        "/api/tasks/recommend-params",
        response_model=TaskParamRecommendationResponse,
        dependencies=[Depends(require_auth)],
    )
    async def recommend_task_params_route(
        perp_symbol: str = Query(..., min_length=3),
        spot_symbol: str | None = Query(default=None),
        direction: str = Query(default="positive"),
        action: str = Query(default="open"),
        maker_leg: str = Query(default="spot"),
        target_notional_usdt: str | None = Query(default=None),
        target_base_qty: str | None = Query(default=None),
        venue: str | None = Query(default=None),
    ) -> TaskParamRecommendationResponse:
        rt = _resolve_runtime(venue)
        dir_norm = direction.strip().lower()
        if dir_norm not in {"positive", "negative"}:
            raise HTTPException(
                status_code=400, detail="direction must be one of: positive, negative"
            )
        act_norm = action.strip().lower()
        if act_norm not in {"open", "close"}:
            raise HTTPException(
                status_code=400, detail="action must be one of: open, close"
            )
        leg_norm = maker_leg.strip().lower()
        if leg_norm not in {"spot", "perp"}:
            raise HTTPException(
                status_code=400, detail="maker_leg must be one of: spot, perp"
            )
        notional_dec: Decimal | None = None
        base_dec: Decimal | None = None
        try:
            if target_notional_usdt is not None and target_notional_usdt.strip():
                notional_dec = Decimal(target_notional_usdt.strip())
            if target_base_qty is not None and target_base_qty.strip():
                base_dec = Decimal(target_base_qty.strip())
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid numeric parameter: {exc}"
            ) from exc
        if notional_dec is not None and (not notional_dec.is_finite() or notional_dec <= Decimal("0")):
            raise HTTPException(
                status_code=400, detail="target_notional_usdt must be a finite number > 0"
            )
        if base_dec is not None and (not base_dec.is_finite() or base_dec <= Decimal("0")):
            raise HTTPException(
                status_code=400, detail="target_base_qty must be a finite number > 0"
            )
        risk_policy: RiskPolicy | None = None
        if rt.venue == VenueId.OKX:
            with suppress(Exception):
                risk_policy = RiskLedger().snapshot()["policy"]
        try:
            return await rt.portfolio.recommend_task_params(
                perp_symbol=perp_symbol,
                spot_symbol=spot_symbol,
                direction=ArbDirection(dir_norm),
                action=ArbAction(act_norm),
                maker_leg=LegType(leg_norm),
                target_notional_usdt=notional_dec,
                target_base_qty=base_dec,
                state_store=rt.store,
                risk_policy=risk_policy,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/preview",
        response_model=TaskPreviewResponse,
        dependencies=[Depends(require_auth)],
    )
    async def preview_task(
        payload: TaskCreateRequest,
        venue: str | None = Query(default=None),
    ) -> TaskPreviewResponse:
        rt = _resolve_runtime(venue)
        try:
            return rt.supervisor.preview_task(payload)
        except (ConfigValidationError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post(
        "/api/tasks",
        response_model=TaskSnapshotResponse,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(require_auth)],
    )
    async def create_task(
        payload: TaskCreateRequest,
        venue: str | None = Query(default=None),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.start_task(payload)
            rt.ws_hub.notify_change()
            return snap
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/{task_id}/stop",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def stop_task(
        task_id: str,
        payload: TaskStopRequest | None = None,
        venue: str | None = Query(default=None),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        reason = payload.reason if payload is not None else "manual_stop"
        try:
            snap = await rt.supervisor.stop_task(task_id, reason=reason)
            rt.ws_hub.notify_change()
            return snap
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.patch(
        "/api/tasks/{task_id}/close-premium",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def update_close_premium(
        task_id: str, payload: ClosePremiumUpdate, venue: str | None = Query(default=None),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.update_close_premium(task_id, payload.close_premium_pct)
            rt.ws_hub.notify_change()
            return snap
        except (TaskConflictError, ValueError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/{task_id}/market-hedge",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def switch_task_to_market_hedge(
        task_id: str,
        venue: str | None = Query(default=None),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.switch_task_to_market_hedge(task_id)
            rt.ws_hub.notify_change()
            return snap
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (TaskConflictError, ValueError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/{task_id}/resume",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def resume_task(
        task_id: str,
        venue: str | None = Query(default=None),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.resume_task(task_id)
            rt.ws_hub.notify_change()
            return snap
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/{task_id}/create-close",
        response_model=CloseDraftResponse,
        dependencies=[Depends(require_auth)],
    )
    async def create_close_draft(
        task_id: str,
        venue: str | None = Query(default=None),
    ) -> CloseDraftResponse:
        rt = _resolve_runtime(venue)
        try:
            return await rt.supervisor.create_close_draft(task_id)
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ConfigValidationError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/{task_id}/close-now",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def close_task_now(
        task_id: str,
        venue: str | None = Query(default=None),
        auto_cleanup: bool = Query(default=False),
        force_market_mode: bool = Query(default=False),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.close_task_now(
                task_id,
                auto_cleanup=auto_cleanup,
                force_market_mode=force_market_mode,
            )
            rt.ws_hub.notify_change()
            return snap
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get(
        "/api/portfolio/premium-watches",
        response_model=list[PremiumCloseWatchResponse],
        dependencies=[Depends(require_auth)],
    )
    async def list_premium_watches(
        venue: str | None = Query(default=None),
        include_inactive: bool = Query(default=False),
    ) -> list[PremiumCloseWatchResponse]:
        rt = _resolve_runtime(venue)
        if rt.premium_watcher is None:
            return []
        return await rt.premium_watcher.list_watches(include_inactive=include_inactive)

    @app.post(
        "/api/portfolio/premium-watches",
        response_model=PremiumCloseWatchResponse,
        dependencies=[Depends(require_auth)],
    )
    async def create_premium_watch(
        payload: PremiumCloseWatchCreateRequest,
        venue: str | None = Query(default=None),
        auto_cleanup: bool = Query(default=False),
    ) -> PremiumCloseWatchResponse:
        rt = _resolve_runtime(venue)
        if rt.premium_watcher is None:
            raise HTTPException(status_code=400, detail="当前交易所暂不支持预设溢价监测")
        try:
            watch = await rt.premium_watcher.create_watch(payload, auto_cleanup=auto_cleanup)
            rt.ws_hub.notify_change()
            return watch
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.patch(
        "/api/portfolio/premium-watches/{watch_id}",
        response_model=PremiumCloseWatchResponse,
        dependencies=[Depends(require_auth)],
    )
    async def update_premium_watch(
        watch_id: str,
        payload: ClosePremiumUpdate,
        venue: str | None = Query(default=None),
    ) -> PremiumCloseWatchResponse:
        rt = _resolve_runtime(venue)
        if rt.premium_watcher is None:
            raise HTTPException(status_code=404, detail="预设溢价监测不存在")
        try:
            watch = await rt.premium_watcher.update_watch(watch_id, payload.close_premium_pct)
            rt.ws_hub.notify_change()
            return watch
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (TaskConflictError, ValueError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.delete(
        "/api/portfolio/premium-watches/{watch_id}",
        response_model=PremiumCloseWatchResponse,
        dependencies=[Depends(require_auth)],
    )
    async def cancel_premium_watch(
        watch_id: str,
        venue: str | None = Query(default=None),
    ) -> PremiumCloseWatchResponse:
        rt = _resolve_runtime(venue)
        if rt.premium_watcher is None:
            raise HTTPException(status_code=404, detail="预设溢价监测不存在")
        try:
            watch = await rt.premium_watcher.cancel_watch(watch_id)
            rt.ws_hub.notify_change()
            return watch
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (TaskConflictError, ValueError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/api/portfolio/close-now",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def close_portfolio_position_now(
        payload: PortfolioCloseNowRequest,
        venue: str | None = Query(default=None),
        auto_cleanup: bool = Query(default=False),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            if payload.replace_premium_watch_id:
                if rt.premium_watcher is None:
                    raise TaskConflictError("预设溢价监测不存在，请刷新持仓后重试")
                snap = await rt.premium_watcher.replace_watch_with_close(
                    payload.replace_premium_watch_id, payload, auto_cleanup=auto_cleanup
                )
            else:
                if (
                    rt.premium_watcher is not None
                    and rt.premium_watcher.find_active_watch(
                        payload.spot_symbol, payload.perp_symbol, payload.direction
                    )
                    is not None
                ):
                    raise TaskConflictError("该币种已有预设溢价监测，请刷新持仓后确认接替")
                snap = await rt.supervisor.close_portfolio_position_now(
                    payload, auto_cleanup=auto_cleanup
                )
            rt.ws_hub.notify_change()
            return snap
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.put("/api/portfolio/auto-close", dependencies=[Depends(require_auth)])
    async def set_auto_close(payload: AutoCloseRequest) -> dict[str, Any]:
        if auto_closer is None:
            raise HTTPException(status_code=404, detail="自动平仓仅支持 OKX 实盘账户")
        try:
            await auto_closer.switch(payload.ccy, payload.enabled)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return payload.model_dump()

    @contextmanager
    def own_leg_change(rt: _VenueRuntime, ccy: str):
        """One leg changes alone because we trade it. The patrol must not call that an accident."""
        rt.position_manager.expect_leg_change(ccy)
        try:
            yield
        finally:
            rt.position_manager.expect_leg_change(ccy, 30)

    cleanup_previews: dict[str, tuple[str, float, CleanupPlan]] = {}

    @asynccontextmanager
    async def cleanup_guard(ccy: str, *, after_close: bool = False):
        rt = okx_runtime
        if rt is None or ccy in _STABLECOINS or not rt.portfolio._has_credentials():
            raise ValueError("仅支持已配置的 OKX 非稳定币零头")
        async with reserve_asset(ccy), rt.portfolio._gateway_lock:
            if rt.emergency_closing or ccy in await rt.snipe_engine.active_snipe_ccys():
                raise ValueError("有紧急平仓或同币种抢币任务，暂不可清理")
            # A one-click close has already paused and settled same-coin entries.
            inactive = {"completed", "stopped"}
            if after_close:
                inactive.update({"paused", "draft"})
            if rt.market_snipe and any(
                t.ccy == ccy and (
                    t.status not in inactive or t.pending or t.hedge_failed
                    or t.acc.in_flight_hedge_qty_base or (t.runner and not t.runner.done())
                )
                for t in rt.market_snipe.tasks.values()
            ):
                raise ValueError("请先停止该币种的循环抢币任务")
            if spot_borrow_queue and any(
                t.ccy == ccy and t.status not in {"completed", "stopped", "failed"}
                for t in await spot_borrow_queue.tasks()
            ):
                raise ValueError("请先结束该币种的借币任务")
            if not after_close:  # It only looks at first, and says so once it starts.
                yield
                return
            with own_leg_change(rt, ccy):
                yield

    if okx_runtime:
        okx_runtime.supervisor.configure_cleanup_guard(cleanup_guard)

    @app.post("/api/portfolio/cleanup", dependencies=[Depends(require_auth)])
    async def cleanup_portfolio_tail(payload: CleanupRequest, venue: str | None = None):
        rt = _resolve_runtime(venue)
        ccy = payload.ccy
        if rt.venue != VenueId.OKX or ccy in _STABLECOINS or not rt.portfolio._has_credentials():
            raise HTTPException(400, "仅支持已配置的 OKX 非稳定币零头")
        try:
            async with rt.supervisor.reserve_cleanup(ccy), cleanup_guard(ccy):
                previous = cleanup_previews.pop(ccy, None)
                if payload.confirmation and (
                    not previous or previous[0] != payload.confirmation or time.monotonic() > previous[1]
                ):
                    raise ValueError("确认已失效，请重新预览")
                gw = cast(OkxExchangeGateway, await rt.portfolio._get_gateway())
                plan = await plan_cleanup(gw, ccy)
                bal = plan.balance
                if not payload.confirmation:
                    token = uuid4().hex
                    cleanup_previews[ccy] = (token, time.monotonic() + 60, plan)
                    return dict(
                        confirmation=token, simulated=rt.simulated, spot=dec_to_str(bal.spot),
                        debt=dec_to_str(bal.debt), perp=dec_to_str(bal.perp), convert=plan.convert,
                        min_buy=dec_to_str(plan.min_buy),
                        estimated_buy_usdt=quantize_str(max(plan.min_buy, bal.debt) * plan.price, 6),
                    )
                if (not previous or previous[2].balance != bal or previous[2].min_buy != plan.min_buy
                        or abs(plan.price - previous[2].price) > previous[2].price * Decimal("0.02")):
                    raise ValueError("预览后数量或价格已变化，请重新确认")
                with own_leg_change(rt, ccy):
                    after = await execute_cleanup(gw, plan)
                return dict(
                    cleared=not (after.spot or after.debt or after.perp),
                    spot=dec_to_str(after.spot), debt=dec_to_str(after.debt), perp=dec_to_str(after.perp),
                    offer_convert=not plan.convert and after.spot > 0 and not after.debt and not after.perp,
                )
        except (SymbolConflictError, ValueError, PrecisionConstraintError, PreTradeCheckError) as exc:
            raise HTTPException(409, str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(502, f"清理中止，请核对账户和成交记录。{exc}") from exc

    @app.post(
        "/api/portfolio/rebalance",
        response_model=PortfolioRebalanceResponse,
        dependencies=[Depends(require_auth)],
    )
    async def rebalance_portfolio_pair(
        payload: PortfolioRebalanceRequest,
        venue: str | None = Query(default=None),
    ) -> PortfolioRebalanceResponse:
        return await _rebalance_pair(_resolve_runtime(venue), payload)

    async def _rebalance_pair(
        rt: _VenueRuntime,
        payload: PortfolioRebalanceRequest,
        *,
        drift_cap_usdt: Decimal | None = None,
    ) -> PortfolioRebalanceResponse:
        """`drift_cap_usdt` marks the unattended call, whose caller already holds the pair lock."""
        spot_u = payload.spot_symbol.strip().upper()
        perp_u = payload.perp_symbol.strip().upper()
        base_ccy = extract_base_ccy(perp_u)
        if not rt.portfolio._has_credentials():
            raise HTTPException(status_code=400, detail="未配置实盘或模拟盘 API 凭据，无法拉平双腿")

        # A borrow task may be about to buy the same hedge. It waits, and counts this as its own.
        levelling = (
            nullcontext() if payload.dry_run or rt.market_snipe is None
            else rt.market_snipe.levelling(base_ccy, unattended=drift_cap_usdt is not None)
        )
        try:
            if not payload.dry_run and drift_cap_usdt is None:
                await rt.supervisor._check_symbol_available((spot_u, perp_u), "")

            async with levelling as count_as_hedge, rt.portfolio._gateway_lock:
                gw = await rt.portfolio._get_gateway()
                get_hb = getattr(gw, "get_account_health_and_balances", None)
                get_pos = getattr(gw, "get_all_swap_positions", None)
                if callable(get_hb) and callable(get_pos):
                    (_, balances), positions = await asyncio.gather(get_hb(), get_pos())
                else:
                    balances = {}
                    positions = await gw.get_all_swap_positions() if callable(get_pos) else []

                bal = balances.get(base_ccy)
                spot_base = bal.equity_base if bal is not None else Decimal("0")
                pos = next(
                    (p for p in positions if p.symbol.upper() == perp_u),
                    next((p for p in positions if p.base_ccy.upper() == base_ccy), None),
                )
                perp_base = pos.position_base if pos is not None else Decimal("0")
                ref_price = pos.mark_price if pos is not None and pos.mark_price > Decimal("0") else Decimal("0")
                if ref_price <= Decimal("0"):
                    ob = await gw.get_orderbook(perp_u, InstrumentType.PERP, depth=5)
                    if ob is not None and ob.mid_price is not None:
                        ref_price = ob.mid_price

                spot_inst = (
                    InstrumentType.MARGIN
                    if payload.direction == ArbDirection.NEGATIVE
                    else InstrumentType.SPOT
                )
                spot_meta, perp_meta = await asyncio.gather(
                    gw.get_instrument_meta(spot_u, spot_inst),
                    gw.get_instrument_meta(perp_u, InstrumentType.PERP),
                )
                plan = plan_dual_leg_rebalance(
                    direction=payload.direction,
                    mode=payload.mode,
                    spot_symbol=spot_u,
                    perp_symbol=perp_u,
                    spot_base=spot_base,
                    perp_base=perp_base,
                    spot_meta=spot_meta,
                    perp_meta=perp_meta,
                    ref_price=ref_price,
                )
                leg_meta = perp_meta if plan.inst_type == InstrumentType.PERP else spot_meta
                batches = rebalance_market_batches(plan.qty_base, leg_meta, plan.ref_price)
                if payload.dry_run:
                    return PortfolioRebalanceResponse(
                        executed=False,
                        dry_run=True,
                        mode=payload.mode,
                        direction=plan.direction.value,
                        action_label=plan.action_label,
                        leg_type=plan.leg_type.value,
                        inst_type=plan.inst_type.value,
                        symbol=plan.symbol,
                        side=plan.side.value,
                        qty_base=dec_to_str(plan.qty_base) or "0",
                        exchange_size=dec_to_str(plan.exchange_size) or "0",
                        ref_price=dec_to_str(plan.ref_price) or "0",
                        estimated_notional_usdt=quantize_str(plan.estimated_notional_usdt, 2) or "0",
                        current_spot_base=dec_to_str(plan.current_spot_base) or "0",
                        current_perp_base=dec_to_str(plan.current_perp_base) or "0",
                        current_net_delta_base=dec_to_str(plan.current_net_delta_base) or "0",
                        current_net_delta_usdt=quantize_str(plan.current_net_delta_usdt, 2) or "0",
                        projected_net_delta_base=dec_to_str(plan.projected_net_delta_base) or "0",
                        projected_net_delta_usdt=quantize_str(plan.projected_net_delta_usdt, 2) or "0",
                        planned_order_count=len(batches),
                        batch_qty_base=[dec_to_str(q) or "0" for q in batches],
                    )

                get_open = getattr(gw, "get_open_orders", None)
                if drift_cap_usdt is not None:
                    # The gap was judged on an earlier snapshot; the fresh one must still agree.
                    if (
                        plan.current_net_delta_base >= 0
                        or plan.estimated_notional_usdt > drift_cap_usdt
                    ):
                        raise ValueError("下单前复核时差额已变化，本次放弃")
                    for symbol, kind in ((spot_u, spot_inst), (perp_u, InstrumentType.PERP)):
                        if await gw.get_open_orders(symbol, kind):
                            raise ValueError(f"{symbol} 有未完成的挂单，本次放弃")
                if callable(get_open):
                    pending = await get_open(plan.symbol, plan.inst_type)
                    if any(o.client_order_id.startswith("rbl") for o in pending):
                        raise HTTPException(status_code=409, detail="已有拉平订单等待成交，请待成交确认后再操作")
                req = OrderRequest(
                    client_order_id=f"rbl{uuid4().hex[:20]}",
                    venue=rt.venue,
                    symbol=plan.symbol,
                    inst_type=plan.inst_type,
                    side=plan.side,
                    order_type=OrderType.MARKET,
                    qty_base=plan.qty_base,
                    price=plan.ref_price,
                    margin_mode=plan.margin_mode,
                    reduce_only=plan.reduce_only,
                    auto_borrow_repay=plan.auto_borrow_repay,
                    tag="arbrebal",
                )
                with own_leg_change(rt, base_ccy):
                    execution = await execute_rebalance_market(gw, req, leg_meta)
                ord_state = execution.orders[-1]
                if count_as_hedge:
                    await count_as_hedge(plan.leg_type, execution.change_base(base_ccy))

                signed_filled = execution.filled_qty_base if plan.side.value == "buy" else -execution.filled_qty_base
                post_net_delta_base = plan.current_net_delta_base + signed_filled
                post_net_delta_usdt = post_net_delta_base * plan.ref_price
                if callable(get_hb) and callable(get_pos):
                    with suppress(Exception):
                        (_, post_bals), post_pos = await asyncio.gather(get_hb(), get_pos())
                        p_bal = post_bals.get(base_ccy)
                        p_pos = next(
                            (p for p in post_pos if p.symbol.upper() == perp_u),
                            next((p for p in post_pos if p.base_ccy.upper() == base_ccy), None),
                        )
                        post_spot = p_bal.equity_base if p_bal is not None else Decimal("0")
                        post_perp = p_pos.position_base if p_pos is not None else Decimal("0")
                        post_px = (
                            p_pos.mark_price
                            if p_pos is not None and p_pos.mark_price > Decimal("0")
                            else plan.ref_price
                        )
                        post_net_delta_base = post_spot + post_perp
                        post_net_delta_usdt = post_net_delta_base * post_px

            with suppress(Exception):
                await rt.position_manager.run_patrol_once()
            rt.ws_hub.notify_change()

            return PortfolioRebalanceResponse(
                executed=True,
                dry_run=False,
                mode=payload.mode,
                direction=plan.direction.value,
                action_label=plan.action_label,
                leg_type=plan.leg_type.value,
                inst_type=plan.inst_type.value,
                symbol=plan.symbol,
                side=plan.side.value,
                qty_base=dec_to_str(plan.qty_base) or "0",
                exchange_size=dec_to_str(plan.exchange_size) or "0",
                ref_price=dec_to_str(plan.ref_price) or "0",
                estimated_notional_usdt=quantize_str(plan.estimated_notional_usdt, 2) or "0",
                current_spot_base=dec_to_str(plan.current_spot_base) or "0",
                current_perp_base=dec_to_str(plan.current_perp_base) or "0",
                current_net_delta_base=dec_to_str(plan.current_net_delta_base) or "0",
                current_net_delta_usdt=quantize_str(plan.current_net_delta_usdt, 2) or "0",
                projected_net_delta_base=dec_to_str(plan.projected_net_delta_base) or "0",
                projected_net_delta_usdt=quantize_str(plan.projected_net_delta_usdt, 2) or "0",
                client_order_id=ord_state.client_order_id,
                exchange_order_id=ord_state.exchange_order_id or None,
                order_status=execution.status,
                filled_qty_base=dec_to_str(execution.filled_qty_base),
                post_net_delta_base=dec_to_str(post_net_delta_base),
                post_net_delta_usdt=quantize_str(post_net_delta_usdt, 2),
                planned_order_count=len(batches),
                batch_qty_base=[dec_to_str(q) or "0" for q in batches],
                order_count=len(execution.orders),
                client_order_ids=[o.client_order_id for o in execution.orders],
                exchange_order_ids=[o.exchange_order_id for o in execution.orders if o.exchange_order_id],
                warning=execution.warning,
            )
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    for runtime in runtimes.values():
        runtime.portfolio.exposure_allowances = runtime.supervisor.active_execution_allowances

    if okx_runtime is not None and not okx_runtime.simulated:
        drift_ledger = RiskLedger()

        def _drift_account_healthy(margin_ratio: Decimal | None) -> bool:
            state = drift_ledger.snapshot()
            return (
                margin_ratio is not None
                and margin_ratio >= state["policy"].normal
                and not state["reducing"]
            )

        async def _drift_guard(pair: Any) -> None:
            ccy = pair.base_ccy
            if okx_runtime.emergency_closing:
                raise ValueError("正在紧急平仓")
            await okx_runtime.supervisor._check_symbol_available(
                (pair.spot_symbol, pair.perp_symbol), ""
            )
            if okx_runtime.market_snipe is not None:
                okx_runtime.market_snipe.ensure_may_level(ccy)
            if ccy in await okx_runtime.snipe_engine.active_snipe_ccys():
                raise ValueError("正在抢币")
            if spot_borrow_queue is not None:
                borrows = await asyncio.to_thread(spot_borrow_queue.store.list)
                if any(t.ccy == ccy and t.borrowed > 0 for t in borrows):
                    raise ValueError("有独立借币，负债不全是利息")

        async def _drift_execute(pair: Any, mode: str, cap: Decimal) -> PortfolioRebalanceResponse:
            async with okx_runtime.supervisor.reserve_cleanup(pair.base_ccy):
                return await _rebalance_pair(
                    okx_runtime,
                    PortfolioRebalanceRequest(
                        spot_symbol=pair.spot_symbol,
                        perp_symbol=pair.perp_symbol,
                        direction=ArbDirection.NEGATIVE,
                        mode=mode,
                    ),
                    drift_cap_usdt=cap,
                )

        okx_runtime.portfolio.drift_handler = DriftFlattener(
            execute=_drift_execute,
            guard=_drift_guard,
            account_healthy=_drift_account_healthy,
            live=_parse_optional_bool_env("FUNDING_ARB_OKX_AUTO_FLATTEN_LIVE", default=False),
        ).handle

    @app.get(
        "/api/tasks",
        response_model=list[TaskSnapshotResponse],
        dependencies=[Depends(require_auth)],
    )
    async def list_tasks(venue: str | None = Query(default=None)) -> list[TaskSnapshotResponse]:
        rt = _resolve_runtime(venue)
        return await rt.supervisor.list_tasks()

    @app.get(
        "/api/tasks/{task_id}/fills",
        response_model=list[FillItemResponse],
        dependencies=[Depends(require_auth)],
    )
    async def list_task_fills(
        task_id: str,
        include_linked: bool = Query(default=False),
        venue: str | None = Query(default=None),
    ) -> list[FillItemResponse]:
        rt = _resolve_runtime(venue)
        try:
            return await rt.supervisor.get_task_fills(
                task_id, include_linked=include_linked
            )
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    # =========================================================================
    # V2 Routes: Borrow Feasibility, Snipe Queue, Borrow Stats, Global Risk,
    # Delta Neutral Research, Managed Position Risk & Emergency Controls
    # =========================================================================

    def _serialize_snipe_task(
        rec: SnipeTaskRecord, rt: _VenueRuntime | None = None
    ) -> SnipeTaskResponse:
        now = now_ms()
        waited = max(0.0, (now - rec.created_ts_ms) / 1000.0)
        active_exec_state: str | None = None
        if rt is not None and rec.active_execution_task_id:
            managed = rt.supervisor._active_tasks.get(rec.active_execution_task_id)
            if managed is not None:
                active_exec_state = managed.engine.fsm.state.value

        reconciled_liab: str | None = None
        reconciled_spot: str | None = None
        reconciled_perp: str | None = None
        reconciled_delta: str | None = None
        if rec.metadata_json:
            with suppress(Exception):
                meta = json.loads(rec.metadata_json)
                rb = meta.get("reconciled_breakdown") if isinstance(meta, dict) else None
                if isinstance(rb, dict):
                    reconciled_liab = rb.get("liability_base")
                    reconciled_spot = rb.get("spot_net_base")
                    reconciled_perp = rb.get("perp_base")
                    reconciled_delta = rb.get("net_delta_base")

        return SnipeTaskResponse(
            task_id=rec.task_id,
            ccy=rec.ccy,
            spot_symbol=rec.spot_symbol,
            perp_symbol=rec.perp_symbol,
            direction=rec.direction.value,
            state=rec.state.value,
            target_notional_usdt=quantize_str(rec.target_notional_usdt, 2) or "0.00",
            completed_notional_usdt=quantize_str(rec.completed_notional_usdt, 2) or "0.00",
            remaining_notional_usdt=quantize_str(rec.remaining_notional_usdt, 2) or "0.00",
            single_exec_max_usdt=quantize_str(rec.single_exec_max_usdt, 2) or "0.00",
            min_conservative_apr_pct=quantize_str(rec.min_conservative_apr_pct, 2) or "0.00",
            priority_score=quantize_str(rec.priority_score, 2) or "0.00",
            query_count=rec.query_count,
            attempt_count=rec.attempt_count,
            success_count=rec.success_count,
            last_borrow_avail_base=dec_to_str(rec.last_borrow_avail_base),
            last_borrow_avail_usdt=quantize_str(rec.last_borrow_avail_usdt, 2),
            last_conservative_apr_pct=quantize_str(rec.last_conservative_apr_pct, 2),
            last_success_ts_ms=rec.last_success_ts_ms,
            last_failure_reason=rec.last_failure_reason,
            waited_sec=round(waited, 1),
            poll_interval_sec=round(rec.poll_interval_sec, 1),
            next_poll_ts_ms=rec.next_poll_ts_ms,
            is_high_priority=rec.is_high_priority,
            auto_execute_authorized=rec.auto_execute_authorized,
            min_batch_usdt=str(json.loads(rec.metadata_json or "{}").get("min_batch_usdt", "0")),
            wait_for_recovery=json.loads(rec.metadata_json or "{}").get("wait_for_recovery") is True,
            reserved_margin_usdt=quantize_str(rec.reserved_margin_usdt, 2) or "0.00",
            active_execution_task_id=rec.active_execution_task_id,
            last_execution_task_id=rec.last_execution_task_id,
            active_execution_state=active_exec_state,
            completed_base_qty=dec_to_str(rec.completed_base_qty) or "0",
            unhedged_exposure_base=dec_to_str(rec.unhedged_exposure_base) or "0",
            state_version=rec.state_version,
            reconciled_liability_base=reconciled_liab,
            reconciled_spot_net_base=reconciled_spot,
            reconciled_perp_base=reconciled_perp,
            reconciled_net_delta_base=reconciled_delta,
        )

    @app.get(
        "/api/v2/scan",
        response_model=V2ScanResponse,
        dependencies=[Depends(require_auth)],
    )
    async def v2_scan_opportunities(
        venue: str | None = Query(default=None),
        top: int = Query(default=30, ge=1, le=100),
        min_volume: str = Query(default="5000000"),
        direction: str = Query(default="all"),
        fee_bps: str = Query(default="12"),
        holding_days: str = Query(default="7"),
        target_notional_usdt: str = Query(default="2000"),
    ) -> V2ScanResponse:
        rt = _resolve_runtime(venue)
        try:
            min_vol_d = Decimal(min_volume.strip())
            fee_d = Decimal(fee_bps.strip())
            hold_d = Decimal(holding_days.strip())
            target_d = Decimal(target_notional_usdt.strip())
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid numeric parameter: {exc}") from exc
        if (not all(d.is_finite() for d in (min_vol_d, fee_d, hold_d, target_d))
                or min_vol_d < 0 or fee_d < 0 or hold_d <= 0 or target_d <= 0):
            raise HTTPException(400, "扫描金额及持有天数必须为有效正数，费用与成交额不得为负")
        if direction not in {"all", "positive", "negative"}:
            raise HTTPException(400, "无效套利方向")
        active_ccys = await rt.snipe_engine.active_snipe_ccys()
        try:
            scan_res = await rt.portfolio.scan_v2_opportunities(
                top=top,
                min_volume=min_vol_d,
                direction=direction,
                fee_bps=fee_d,
                holding_days=hold_d,
                risk_config=rt.snipe_engine.risk_config,
                target_notional_usdt=target_d,
                snipe_active_ccys=active_ccys,
            )
            if rt.snipe_engine.risk_config.auto_enqueue_candidates and scan_res.waiting_borrow:
                class _ScanProxy:
                    def __init__(self, row: Any) -> None:
                        self.base_ccy = row.base_ccy
                        self.symbol = row.perp_symbol
                        self.direction = ArbDirection(row.direction)
                        self.borrow_status = BorrowStatus(row.borrow_status)
                        self.conservative_net_apr_pct = (
                            Decimal(row.conservative_net_apr_pct)
                            if row.conservative_net_apr_pct is not None
                            else None
                        )

                await rt.snipe_engine.auto_enqueue_from_scan(
                    [_ScanProxy(r) for r in scan_res.waiting_borrow]
                )
            return scan_res
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get(
        "/api/v2/snipe/tasks",
        response_model=list[SnipeTaskResponse],
        dependencies=[Depends(require_auth)],
    )
    async def v2_list_snipe_tasks(venue: str | None = Query(default=None)) -> list[SnipeTaskResponse]:
        rt = _resolve_runtime(venue)
        tasks = await rt.snipe_engine.list_tasks()
        return [_serialize_snipe_task(t, rt) for t in tasks]

    @app.post(
        "/api/v2/snipe/tasks",
        response_model=SnipeTaskResponse,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(require_auth)],
    )
    async def v2_create_snipe_task(
        payload: SnipeTaskCreateRequest,
        venue: str | None = Query(default=None),
    ) -> SnipeTaskResponse:
        rt = _resolve_runtime(venue)
        try:
            rec = await rt.snipe_engine.add_task(
                perp_symbol=payload.perp_symbol,
                spot_symbol=payload.spot_symbol,
                direction=payload.direction,
                target_notional_usdt=payload.target_notional_usdt,
                single_exec_max_usdt=payload.single_exec_max_usdt,
                min_conservative_apr_pct=payload.min_conservative_apr_pct,
                is_high_priority=payload.is_high_priority,
                auto_execute_authorized=payload.auto_execute_authorized,
                min_batch_usdt=payload.min_batch_usdt,
                wait_for_recovery=payload.wait_for_recovery,
            )
            return _serialize_snipe_task(rec, rt)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/v2/snipe/tasks/batch", dependencies=[Depends(require_auth)])
    async def v2_create_snipe_batch(payload: SnipeBatchCreateRequest, venue: str | None = None):
        rt = _resolve_runtime(venue)
        if rt.venue != VenueId.OKX:
            raise HTTPException(409, "多币种等待借币仅适用于 OKX")
        independent_coins = set()
        if spot_borrow_queue is not None:
            try:
                independent_coins = {t.ccy for t in await spot_borrow_queue.tasks()
                                     if t.status not in {"completed", "stopped", "failed"}}
            except GatewayError as exc:
                raise HTTPException(503, "无法核实独立借币任务，请稍后重试") from exc
        created, errors = [], []
        for item in payload.items:
            symbol = item.perp_symbol.strip().upper()
            tid = f"snipe-batch-{payload.batch_id}-{symbol}"
            try:
                if extract_base_ccy(symbol) in independent_coins:
                    raise ValueError("该币种已有独立借币任务，请先终止该任务再设置自动对冲目标")
                rec = await rt.snipe_engine.add_task(
                    perp_symbol=symbol, spot_symbol=item.spot_symbol, direction=item.direction,
                    target_notional_usdt=item.target_notional_usdt,
                    single_exec_max_usdt=item.single_exec_max_usdt,
                    min_conservative_apr_pct=item.min_conservative_apr_pct,
                    is_high_priority=item.is_high_priority,
                    auto_execute_authorized=item.auto_execute_authorized,
                    min_batch_usdt=item.min_batch_usdt, wait_for_recovery=item.wait_for_recovery,
                    task_id=tid,
                )
                created.append(_serialize_snipe_task(rec, rt))
            except ValueError as exc:
                errors.append({"perp_symbol": symbol, "reason": str(exc)})
        return {"created": created, "errors": errors,
                "global_execution_enabled": rt.snipe_engine.risk_config.auto_live_execution_enabled}

    @app.post("/api/v2/snipe/tasks/{task_id}/authorize", dependencies=[Depends(require_auth)])
    async def v2_authorize_snipe(task_id: str, payload: EmergencyToggleRequest, venue: str | None = None):
        rt = _resolve_runtime(venue)
        try:
            rec = await rt.snipe_engine.set_task_authorization(task_id, payload.enabled)
            return _serialize_snipe_task(rec, rt)
        except KeyError as exc:
            raise HTTPException(404, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post(
        "/api/v2/snipe/tasks/{task_id}/pause",
        response_model=SnipeTaskResponse,
        dependencies=[Depends(require_auth)],
    )
    async def v2_pause_snipe_task(
        task_id: str, venue: str | None = Query(default=None)
    ) -> SnipeTaskResponse:
        rt = _resolve_runtime(venue)
        try:
            rec = await rt.snipe_engine.pause_task(task_id)
            return _serialize_snipe_task(rec, rt)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/api/v2/snipe/tasks/{task_id}/resume",
        response_model=SnipeTaskResponse,
        dependencies=[Depends(require_auth)],
    )
    async def v2_resume_snipe_task(
        task_id: str, venue: str | None = Query(default=None)
    ) -> SnipeTaskResponse:
        rt = _resolve_runtime(venue)
        try:
            rec = await rt.snipe_engine.resume_task(task_id)
            return _serialize_snipe_task(rec, rt)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post(
        "/api/v2/snipe/tasks/{task_id}/cancel",
        response_model=SnipeTaskResponse,
        dependencies=[Depends(require_auth)],
    )
    async def v2_cancel_snipe_task(
        task_id: str, venue: str | None = Query(default=None)
    ) -> SnipeTaskResponse:
        rt = _resolve_runtime(venue)
        try:
            rec = await rt.snipe_engine.cancel_task(task_id)
            return _serialize_snipe_task(rec, rt)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/api/v2/snipe/tasks/{task_id}/step",
        response_model=SnipeTaskResponse,
        dependencies=[Depends(require_auth)],
    )
    async def v2_step_snipe_task(
        task_id: str, venue: str | None = Query(default=None)
    ) -> SnipeTaskResponse:
        rt = _resolve_runtime(venue)
        try:
            rec = await rt.snipe_engine.step_task(task_id)
            return _serialize_snipe_task(rec, rt)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/v2/borrow-stats", dependencies=[Depends(require_auth)])
    async def v2_borrow_stats(
        ccy: str | None = Query(default=None),
        venue: str | None = Query(default=None),
    ) -> list[dict[str, Any]]:
        rt = _resolve_runtime(venue)
        return await compute_borrow_stats(rt.store, ccy=ccy)

    @app.get("/api/v2/delta-neutral/research", dependencies=[Depends(require_auth)])
    async def v2_delta_neutral_research(
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        try:
            return await rt.portfolio.get_delta_neutral_research()
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get("/api/v2/risk/config", dependencies=[Depends(require_auth)])
    async def v2_get_risk_config(venue: str | None = Query(default=None)) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        cfg = rt.snipe_engine.risk_config
        out = cfg.to_json_dict()
        out["min_margin_ratio_pct"] = str((cfg.min_margin_ratio * Decimal("100")).quantize(Decimal("0.01")))
        out["reconcile_blocked"] = (
            rt.snipe_engine.reconcile_blocked or rt.position_manager.has_unresolved_exposures()
        )
        out["reconcile_reason"] = rt.snipe_engine.reconcile_reason
        out["reservations"] = await rt.reservation_manager.snapshot()
        out["patrol_status"] = rt.position_manager.status_snapshot()
        return out

    @app.put("/api/v2/risk/config", dependencies=[Depends(require_auth)])
    async def v2_update_risk_config(
        payload: dict[str, Any],
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        merged = rt.snipe_engine.risk_config.to_json_dict()
        merged.update(normalize_margin_ratio_payload(payload))
        merged.pop("min_margin_ratio_pct", None)
        try:
            new_cfg = GlobalRiskConfig.model_validate(merged)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid GlobalRiskConfig: {exc}") from exc
        rt.risk_config = new_cfg
        rt.snipe_engine.update_risk_config(new_cfg)
        rt.position_manager.update_risk_config(new_cfg)
        await rt.store.save_global_risk_config(new_cfg.to_json_dict())
        out = new_cfg.to_json_dict()
        out["min_margin_ratio_pct"] = str((new_cfg.min_margin_ratio * Decimal("100")).quantize(Decimal("0.01")))
        out["reconcile_blocked"] = (
            rt.snipe_engine.reconcile_blocked or rt.position_manager.has_unresolved_exposures()
        )
        out["patrol_status"] = rt.position_manager.status_snapshot()
        return out

    @app.get("/api/v2/risk/extreme-stress", dependencies=[Depends(require_auth)])
    async def v2_extreme_stress(venue: str | None = Query(default=None)) -> list[dict[str, Any]]:
        rt = _resolve_runtime(venue)
        try:
            return await rt.portfolio.get_extreme_stress_report()
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get("/api/v2/positions/managed", dependencies=[Depends(require_auth)])
    async def v2_managed_positions(venue: str | None = Query(default=None)) -> list[dict[str, Any]]:
        rt = _resolve_runtime(venue)
        try:
            rows = await rt.portfolio.get_managed_positions(
                position_manager=rt.position_manager,
                state_store=rt.store,
                market_snipe_store=rt.market_snipe.store if rt.market_snipe else None,
            )
            patrol_st = rt.position_manager.status_snapshot()
            for r in rows:
                r["patrol_running"] = patrol_st["running"]
            return rows
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get("/api/v2/positions/patrol", dependencies=[Depends(require_auth)])
    async def v2_positions_patrol_status(
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        return rt.position_manager.status_snapshot()

    @app.post("/api/v2/positions/{base_ccy}/verify-close", dependencies=[Depends(require_auth)])
    async def v2_verify_position_close(
        base_ccy: str,
        auto_repay_authorized: bool = Query(default=False),
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        if not rt.portfolio._has_credentials():
            raise HTTPException(status_code=400, detail="API credentials not configured")
        ccy_u = base_ccy.strip().upper()
        spot_sym = f"{ccy_u}-USDT"
        perp_sym = f"{ccy_u}-USDT-SWAP"
        gw = await rt.portfolio._get_gateway()
        res = await rt.position_manager.verify_position_closed_and_repaid(
            gw,
            base_ccy=ccy_u,
            spot_symbol=spot_sym,
            perp_symbol=perp_sym,
            auto_repay_authorized=auto_repay_authorized,
        )
        if res["can_close"]:
            await rt.alert_dispatcher.notify_closed_and_repaid(
                ccy_u, f"{perp_sym} 平仓与负债核验通过: {res}"
            )
        return res

    @app.get("/api/v2/hedge-metrics", dependencies=[Depends(require_auth)])
    async def v2_hedge_metrics(venue: str | None = Query(default=None)) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        summary = rt.hedge_tracker.summary()
        recent = rt.hedge_tracker.recent_samples(limit=25)
        return {
            "summary": {
                "sample_count": summary.sample_count,
                "p50_submit_ms": summary.p50_submit_ms,
                "p95_submit_ms": summary.p95_submit_ms,
                "p99_submit_ms": summary.p99_submit_ms,
                "p50_total_ms": summary.p50_total_ms,
                "p95_total_ms": summary.p95_total_ms,
                "p99_total_ms": summary.p99_total_ms,
                "avg_slippage_bps": quantize_str(summary.avg_slippage_bps, 2),
                "max_unhedged_usdt": quantize_str(summary.max_unhedged_usdt, 2) or "0.00",
                "single_leg_failure_count": summary.single_leg_failure_count,
                "timeout_breach_count": summary.timeout_breach_count,
            },
            "snipe_latency": rt.snipe_tracker.summary(),
            "recent": [
                {
                    "task_id": s.task_id,
                    "symbol": s.symbol,
                    "submit_latency_ms": s.submit_latency_ms,
                    "total_latency_ms": s.total_latency_ms,
                    "slippage_bps": quantize_str(s.slippage_bps, 2) or "0.00",
                    "unhedged_usdt": quantize_str(s.unhedged_usdt, 2) or "0.00",
                    "succeeded": s.succeeded,
                    "timed_out": s.timed_out,
                    "taker_submit_ts_ms": s.taker_submit_ts_ms,
                }
                for s in recent
            ],
            "rate_limiter": rt.rate_limiter.snapshot(),
        }

    @app.get("/api/v2/reports/daily", dependencies=[Depends(require_auth)])
    async def v2_daily_report(venue: str | None = Query(default=None)) -> dict[str, Any]:
        return await _daily_report(_resolve_runtime(venue))

    async def _daily_report(rt: _VenueRuntime) -> dict[str, Any]:
        traded = {
            extract_base_ccy(r.spot_symbol)
            for r in await rt.store.list_task_records(limit=5000) if r.spot_symbol
        }
        if rt.market_snipe:
            traded |= {t.ccy for t in rt.market_snipe.tasks.values()}
        return await collect_daily_report(
            rt.portfolio, state_store=rt.store,
            market_snipe_store=rt.market_snipe.store if rt.market_snipe else None,
            managed_ccys=set(await rt.supervisor.list_managed_ccys()),
            traded_ccys=traded,
        )

    @app.post("/api/v2/reports/daily/send", dependencies=[Depends(require_auth)])
    async def v2_send_daily_report(venue: str | None = Query(default=None)) -> dict[str, Any]:
        report = await v2_daily_report(venue=venue)
        sent = await effective_notifier.report(*build_daily_brief(report))
        return {"sent": sent, "report": report}

    # --- 5 Separated Scoped Global Emergency Controls ---
    @app.post("/api/v2/emergency/pause-new", dependencies=[Depends(require_auth)])
    async def v2_emergency_pause_new(
        payload: EmergencyToggleRequest,
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        rt.risk_config = rt.risk_config.model_copy(update={"pause_new_tasks": payload.enabled})
        rt.snipe_engine.update_risk_config(rt.risk_config)
        rt.position_manager.update_risk_config(rt.risk_config)
        await rt.store.save_global_risk_config(rt.risk_config.to_json_dict())
        return {"pause_new_tasks": rt.risk_config.pause_new_tasks}

    @app.post("/api/v2/emergency/stop-snipers", dependencies=[Depends(require_auth)])
    async def v2_emergency_stop_snipers(venue: str | None = Query(default=None)) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        stopped = await rt.snipe_engine.stop_all_snipers()
        market_stopped = await rt.market_snipe.stop_entries(action="stop") if rt.market_snipe else []
        return {"stopped_snipe_tasks": stopped, "stopped_market_snipe_tasks":market_stopped}

    @app.post("/api/v2/emergency/cancel-open-orders", dependencies=[Depends(require_auth)])
    async def v2_emergency_cancel_open_orders(
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        """Cancel ONLY strategy-managed open opening tasks/orders (never touches external orders)."""
        rt = _resolve_runtime(venue)
        market_stopped = await rt.market_snipe.stop_entries() if rt.market_snipe else []
        tasks = await rt.supervisor.list_tasks()
        stopped_tasks: list[str] = []
        for t in tasks:
            if t.is_active and str(t.action).lower() == "open":
                with suppress(Exception):
                    await rt.supervisor.stop_task(t.task_id, reason="emergency_cancel_open_orders")
                    stopped_tasks.append(t.task_id)
        rt.ws_hub.notify_change()
        return {"canceled_managed_open_tasks": stopped_tasks,"paused_market_snipe_tasks":market_stopped}

    @app.post("/api/v2/emergency/reduce-only", dependencies=[Depends(require_auth)])
    async def v2_emergency_reduce_only(
        payload: EmergencyToggleRequest,
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        rt = _resolve_runtime(venue)
        rt.risk_config = rt.risk_config.model_copy(update={"reduce_only_mode": payload.enabled})
        rt.snipe_engine.update_risk_config(rt.risk_config)
        rt.position_manager.update_risk_config(rt.risk_config)
        await rt.store.save_global_risk_config(rt.risk_config.to_json_dict())
        return {"reduce_only_mode": rt.risk_config.reduce_only_mode}

    @app.post("/api/v2/emergency/close-all-and-repay", dependencies=[Depends(require_auth)])
    async def v2_emergency_close_all_and_repay(
        payload: EmergencyCloseAllRequest,
        venue: str | None = Query(default=None),
    ) -> dict[str, Any]:
        """
        Independent emergency close-all & repay operation.
        Requires exact `confirm_phrase == 'CLOSE_ALL_MANAGED'` and operates ONLY on strategy-managed positions.
        """
        if payload.confirm_phrase.strip() != "CLOSE_ALL_MANAGED":
            raise HTTPException(
                status_code=400,
                detail="Confirmation phrase mismatch: must pass confirm_phrase='CLOSE_ALL_MANAGED'.",
            )
        rt = _resolve_runtime(venue)
        rt.emergency_closing = True
        try:
            rt.risk_config = rt.risk_config.model_copy(
                update={"pause_new_tasks": True, "reduce_only_mode": True}
            )
            rt.snipe_engine.update_risk_config(rt.risk_config)
            rt.position_manager.update_risk_config(rt.risk_config)
            await rt.store.save_global_risk_config(rt.risk_config.to_json_dict())
            stopped_snipers = await rt.snipe_engine.stop_all_snipers(reason="emergency_close_all")
            if rt.market_snipe:
                try:
                    await rt.market_snipe.stop_entries(settle=True)
                except ValueError as exc:
                    raise HTTPException(status_code=409,detail=str(exc)) from exc

            # Identify strategy-managed symbols strictly from supervisor / snipe records
            managed_tasks = await rt.supervisor.list_tasks()
            snipe_tasks = await rt.snipe_engine.list_tasks()
            managed_ccys = {t.symbol_base.upper() for t in managed_tasks} | {
                s.ccy.upper() for s in snipe_tasks if s.completed_notional_usdt > Decimal("0")
            }
            if rt.market_snipe:
                managed_ccys.update(t.ccy for t in rt.market_snipe.tasks.values() if t.spot_notional > 0)

            closed_tasks: list[str] = []
            for t in managed_tasks:
                if t.is_active and str(t.action).lower() == "open":
                    with suppress(Exception):
                        await rt.supervisor.stop_task(t.task_id, reason="emergency_close_all")

            pf = await rt.portfolio.get_portfolio_snapshot(force_refresh=True)
            for pair in pf.pairs:
                ccy_u = pair.base_ccy.upper()
                if ccy_u not in managed_ccys:
                    continue
                qty = Decimal(pair.recommended_close_qty_base or "0")
                managed_cap = await rt.supervisor.compute_managed_position_cap(ccy_u)
                if rt.market_snipe:
                    for mt in rt.market_snipe.tasks.values():
                        if mt.ccy == ccy_u:
                            managed_cap += await rt.supervisor._remaining_close_qty(mt.task_id,mt.acc,ArbDirection.NEGATIVE)
                if managed_cap > Decimal("0"):
                    qty = min(qty, managed_cap)
                if qty <= Decimal("0"):
                    continue
                try:
                    snap = await rt.supervisor.close_portfolio_position_now(
                        PortfolioCloseNowRequest(
                            spot_symbol=pair.spot_symbol,
                            perp_symbol=pair.perp_symbol,
                            direction=ArbDirection(pair.direction),
                            target_base_qty=qty,
                            notional_usdt=Decimal(pair.arb_notional_usdt) if Decimal(pair.arb_notional_usdt) > Decimal("0") else None,
                        )
                    )
                    closed_tasks.append(snap.task_id)
                except Exception as exc:
                    logger.warning(f"Emergency close skipped/failed for {pair.perp_symbol}: {exc}")

            rt.ws_hub.notify_change()
            return {
                "stopped_snipe_tasks": stopped_snipers,
                "launched_close_tasks": closed_tasks,
                "managed_ccys": sorted(managed_ccys),
                "reduce_only_mode": True,
            }
        finally:
            rt.emergency_closing = False

    @app.websocket("/ws/dashboard")
    async def dashboard_ws(websocket: WebSocket) -> None:
        candidate = None
        auth_header = websocket.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            candidate = auth_header[7:].strip()
        elif websocket.headers.get("x-dashboard-token"):
            candidate = websocket.headers.get("x-dashboard-token", "").strip()
        elif websocket.query_params.get("token"):
            candidate = websocket.query_params.get("token", "").strip()
        elif websocket.cookies.get("dashboard_token"):
            candidate = websocket.cookies.get("dashboard_token", "").strip()

        if not _verify_token(candidate):
            await websocket.close(code=4401, reason="Unauthorized")
            return

        venue_param = websocket.query_params.get("venue")
        try:
            rt = _resolve_runtime(venue_param)
        except HTTPException:
            await websocket.close(code=4400, reason="Unsupported venue")
            return

        await websocket.accept()
        try:
            await rt.ws_hub.add_client(
                websocket, delta=websocket.query_params.get("delta") == "1"
            )
            while True:
                msg = await websocket.receive_text()
                if msg.strip().lower() == "ping":
                    await websocket.send_json({"type": "pong", "server_ts_ms": now_ms()})
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            rt.ws_hub.remove_client(websocket)

    return app
