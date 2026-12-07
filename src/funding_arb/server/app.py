"""FastAPI application, authentication guard, REST endpoints, and live WebSocket dashboard."""

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import os
from pathlib import Path
import secrets
from typing import Any

from dotenv import find_dotenv, load_dotenv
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
from funding_arb.core.enums import AccountMode, ArbDirection, Environment, LegType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import ConfigValidationError, GatewayError, PreTradeCheckError
from funding_arb.core.types import now_ms
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.monitor.notifier import BaseNotifier, build_notifier_from_env
from pydantic import TypeAdapter
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import RiskLedger
from funding_arb.risk.v2 import PRESETS, RiskPolicy
from funding_arb.risk.capital import CapitalSizingParams
from funding_arb.server.portfolio import OkxPortfolioService, VenuePortfolioService
from funding_arb.server.risk_monitor import AccountRiskMonitor
from funding_arb.server.schemas import (
    AccountCapitalMonitorResponse,
    CloseDraftResponse,
    FillItemResponse,
    OpportunityDetailResponse,
    PortfolioCloseNowRequest,
    PortfolioSummaryResponse,
    PremiumHistoryResponse,
    RiskMonitorToggleRequest,
    ScanOpportunityResponse,
    ServiceStatusResponse,
    TaskCreateRequest,
    TaskPreviewResponse,
    TaskSnapshotResponse,
    TaskStopRequest,
)
from funding_arb.server.supervisor import (
    SymbolConflictError,
    TaskConflictError,
    TaskNotFoundError,
    TaskSupervisor,
)
from funding_arb.storage.state_store import SqliteStateStore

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
    ) -> None:
        self._supervisor = supervisor
        self._venue = venue
        self._server_env = server_env
        self._simulated = simulated
        self._push_interval_sec = push_interval_sec
        self._clients: set[WebSocket] = set()
        self._wake_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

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
        return {
            "type": "dashboard_snapshot",
            "server_ts_ms": now_ms(),
            "venue": self._venue.value,
            "env": self._server_env.value,
            "simulated": self._simulated,
            "active_task_count": self._supervisor.active_task_count(),
            "tasks": [t.model_dump() for t in tasks],
        }

    async def add_client(self, ws: WebSocket) -> None:
        self._clients.add(ws)
        payload = await self.build_payload()
        await ws.send_json(payload)

    def remove_client(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    async def _broadcast_loop(self) -> None:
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
                payload = await self.build_payload()
                dead: list[WebSocket] = []
                for ws in list(self._clients):
                    try:
                        await ws.send_json(payload)
                    except Exception:
                        dead.append(ws)
                for ws in dead:
                    self._clients.discard(ws)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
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

    effective_notifier = notifier or build_notifier_from_env()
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
        )
        if v == VenueId.OKX:
            v_portfolio: VenuePortfolioService = OkxPortfolioService(
                env=v_env,
                simulated=v_simulated,
                credentials_provider=v_creds_fn,
                notifier=effective_notifier,
                gateway_factory=portfolio_gateway_factory,
                risk_alert_enabled=effective_risk_alert,
                risk_check_interval_sec=risk_interval_sec,
                min_margin_ratio_alert=min_margin_alert,
                inverted_rate_checks_threshold=inverted_checks,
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
            )
        v_ws_hub = _DashboardWsHub(
            v_supervisor,
            venue=v,
            server_env=v_env,
            simulated=v_simulated,
            push_interval_sec=ws_push_interval_sec,
        )
        v_supervisor.set_on_event(v_ws_hub.notify_change)
        runtimes[v] = _VenueRuntime(
            venue=v,
            env=v_env,
            simulated=v_simulated,
            db_path=v_db_path,
            account_mode=v_account_mode,
            store=v_store,
            supervisor=v_supervisor,
            portfolio=v_portfolio,
            ws_hub=v_ws_hub,
        )

    default_rt = runtimes[default_venue]
    available_venue_values = [v.value for v in runtimes.keys()]

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        monitors = []
        for rt in runtimes.values():
            await rt.supervisor.startup()
            await rt.portfolio.start()
            rt.ws_hub.start()
            if rt.venue == VenueId.OKX and not rt.simulated and rt.portfolio._has_credentials():
                monitors.append(asyncio.create_task(AccountRiskMonitor(rt).run()))
        app_instance.state.runtimes = runtimes
        app_instance.state.default_venue = default_venue
        app_instance.state.supervisor = default_rt.supervisor
        app_instance.state.portfolio = default_rt.portfolio
        try:
            yield
        finally:
            for job in monitors:
                job.cancel()
            await asyncio.gather(*monitors, return_exceptions=True)
            for rt in reversed(list(runtimes.values())):
                with suppress(Exception):
                    await rt.ws_hub.stop()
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
            tasks = await rt.supervisor.list_tasks()
            active_rem = _compute_active_open_tasks_remaining_usdt(tasks)
            return await rt.portfolio.get_portfolio_snapshot(
                force_refresh=refresh,
                active_open_tasks_remaining_usdt=active_rem,
            )
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    def okx_risk_runtime(venue):
        rt = _resolve_runtime(venue)
        if rt.venue != VenueId.OKX or rt.simulated:
            raise HTTPException(409, "V2 逐币模型仅用于 OKX 实盘跨币种全仓")
        return rt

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
            return TypeAdapter(dict).dump_python(result, mode="json")
        except Exception as exc:
            reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            return {"valid": False, "max_open_usdt": "0", "complete_pairs": 0, "reasons": [reason]}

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
            active_rem = _compute_active_open_tasks_remaining_usdt(tasks)
            return await rt.portfolio.get_account_capital_snapshot(
                params=params,
                active_open_tasks_remaining_usdt=active_rem,
                force_refresh=refresh,
            )
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid capital monitor parameter: {exc}"
            ) from exc
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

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
        min_volume: str = Query(default="5000000"),
        direction: str = Query(default="all"),
        fee_bps: str = Query(default="12"),
        holding_days: str = Query(default="7"),
        only_borrowable: bool = Query(default=False),
        min_borrow_usdt: str | None = Query(default=None),
        check_borrow: bool = Query(default=False),
    ) -> list[ScanOpportunityResponse]:
        rt = _resolve_runtime(venue)
        dir_norm = direction.strip().lower()
        if dir_norm not in {"all", "positive", "negative"}:
            raise HTTPException(
                status_code=400, detail="direction must be one of: all, positive, negative"
            )
        try:
            min_vol_dec = Decimal(min_volume.strip())
            fee_bps_dec = Decimal(fee_bps.strip())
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
            or not fee_bps_dec.is_finite()
            or not hold_days_dec.is_finite()
            or min_vol_dec < Decimal("0")
            or fee_bps_dec < Decimal("0")
            or hold_days_dec <= Decimal("0")
        ):
            raise HTTPException(
                status_code=400,
                detail="min_volume and fee_bps must be >= 0, holding_days must be > 0",
            )
        if min_borrow_dec is not None and (
            not min_borrow_dec.is_finite() or min_borrow_dec < Decimal("0")
        ):
            raise HTTPException(
                status_code=400,
                detail="min_borrow_usdt must be a finite number >= 0",
            )
        try:
            return await rt.portfolio.scan_opportunities(
                top=top,
                min_volume=min_vol_dec,
                direction=dir_norm,
                fee_bps=fee_bps_dec,
                holding_days=hold_days_dec,
                only_borrowable=only_borrowable,
                min_borrow_usdt=min_borrow_dec,
                check_borrow_availability=check_borrow,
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
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.close_task_now(task_id)
            rt.ws_hub.notify_change()
            return snap
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post(
        "/api/portfolio/close-now",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def close_portfolio_position_now(
        payload: PortfolioCloseNowRequest,
        venue: str | None = Query(default=None),
    ) -> TaskSnapshotResponse:
        rt = _resolve_runtime(venue)
        try:
            snap = await rt.supervisor.close_portfolio_position_now(payload)
            rt.ws_hub.notify_change()
            return snap
        except (TaskConflictError, SymbolConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (ConfigValidationError, PreTradeCheckError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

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
            await rt.ws_hub.add_client(websocket)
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
