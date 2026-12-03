"""FastAPI application, authentication guard, REST endpoints, and live WebSocket dashboard."""

import asyncio
import os
import secrets
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from decimal import Decimal, InvalidOperation
from pathlib import Path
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
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import ConfigValidationError, GatewayError, PreTradeCheckError
from funding_arb.core.types import now_ms
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.monitor.notifier import BaseNotifier, build_notifier_from_env
from funding_arb.server.portfolio import OkxPortfolioService
from funding_arb.server.schemas import (
    CloseDraftResponse,
    FillItemResponse,
    PortfolioSummaryResponse,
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


def resolve_server_okx_env() -> tuple[Environment, bool]:
    """Resolve OKX runtime mode (`demo` vs `live`) strictly from `OKX_SIMULATED`."""
    _load_cwd_dotenv()
    raw_val = os.environ.get("OKX_SIMULATED")
    if raw_val is None:
        return Environment.DEMO, True
    simulated = _parse_strict_bool_env("OKX_SIMULATED", raw_val)
    return (Environment.DEMO if simulated else Environment.LIVE), simulated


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


class _DashboardWsHub:
    """Manages active WebSocket dashboard subscribers and pushes real-time snapshots."""

    def __init__(
        self,
        supervisor: TaskSupervisor,
        *,
        server_env: Environment,
        simulated: bool,
        push_interval_sec: float = 1.0,
    ) -> None:
        self._supervisor = supervisor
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
                with suppress(TimeoutError):
                    async with asyncio.timeout(self._push_interval_sec):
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


def create_app(
    *,
    db_path: str | Path = "data/okx_state.sqlite3",
    dashboard_token: str | None = None,
    server_env: Environment | None = None,
    credentials_provider: Callable[[], ExchangeCredentials] | None = None,
    notifier: BaseNotifier | None = None,
    gateway_factory: Callable[
        [ExchangeConfig, ExchangeCredentials, AsyncEventBus], BaseExchangeGateway
    ]
    | None = None,
    portfolio_gateway_factory: Callable[
        [ExchangeConfig, ExchangeCredentials, AsyncEventBus], OkxExchangeGateway
    ]
    | None = None,
    engine_factory: Callable[..., ArbitrageExecutionEngine] | None = None,
    ws_push_interval_sec: float = 1.0,
    risk_alert_enabled: bool | None = None,
) -> FastAPI:
    """Create the FastAPI app hosting OKX task orchestration, portfolio monitor, and web UI."""
    _load_cwd_dotenv()
    if server_env is None:
        resolved_env, simulated = resolve_server_okx_env()
    else:
        resolved_env = server_env
        simulated = resolved_env == Environment.DEMO

    auth_token = (
        dashboard_token.strip()
        if dashboard_token is not None
        else os.environ.get("DASHBOARD_TOKEN", "").strip()
    )

    def _default_creds() -> ExchangeCredentials:
        return load_credentials(VenueId.OKX, expected_env=resolved_env)

    creds_fn = credentials_provider or _default_creds
    effective_notifier = notifier or build_notifier_from_env()
    db_path_str = str(db_path)

    effective_risk_alert = (
        risk_alert_enabled
        if risk_alert_enabled is not None
        else _parse_optional_bool_env("PORTFOLIO_RISK_ALERT_ENABLED", default=False)
    )
    risk_interval_sec = float(os.environ.get("PORTFOLIO_RISK_CHECK_INTERVAL_SEC", "60") or "60")
    min_margin_alert = _parse_optional_decimal_env("PORTFOLIO_MIN_MARGIN_RATIO_ALERT", "1.60")
    inverted_checks = int(os.environ.get("PORTFOLIO_INVERTED_RATE_CHECKS", "3") or "3")

    store = SqliteStateStore(db_path_str)
    supervisor = TaskSupervisor(
        state_store=store,
        server_env=resolved_env,
        simulated=simulated,
        state_db_path=db_path_str,
        credentials_provider=creds_fn,
        notifier=effective_notifier,
        gateway_factory=gateway_factory,
        engine_factory=engine_factory,
    )
    portfolio_service = OkxPortfolioService(
        env=resolved_env,
        simulated=simulated,
        credentials_provider=creds_fn,
        notifier=effective_notifier,
        gateway_factory=portfolio_gateway_factory,
        risk_alert_enabled=effective_risk_alert,
        risk_check_interval_sec=risk_interval_sec,
        min_margin_ratio_alert=min_margin_alert,
        inverted_rate_checks_threshold=inverted_checks,
    )
    ws_hub = _DashboardWsHub(
        supervisor,
        server_env=resolved_env,
        simulated=simulated,
        push_interval_sec=ws_push_interval_sec,
    )
    supervisor.set_on_event(ws_hub.notify_change)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        await supervisor.startup()
        await portfolio_service.start()
        ws_hub.start()
        app_instance.state.supervisor = supervisor
        app_instance.state.portfolio = portfolio_service
        try:
            yield
        finally:
            await ws_hub.stop()
            await supervisor.shutdown()
            await portfolio_service.close()

    app = FastAPI(
        title="Funding-Arb OKX Console",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.supervisor = supervisor
    app.state.portfolio = portfolio_service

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
    async def get_status() -> ServiceStatusResponse:
        health = await portfolio_service.get_account_health(force_refresh=False)
        all_tasks = await supervisor.list_tasks()
        return ServiceStatusResponse(
            status="ok",
            venue="okx",
            env=resolved_env.value,
            simulated=simulated,
            auth_required=bool(auth_token),
            active_task_count=supervisor.active_task_count(),
            total_task_count=len(all_tasks),
            risk_monitor_enabled=portfolio_service.risk_alert_enabled,
            account_health=health,
            server_ts_ms=now_ms(),
        )

    @app.get(
        "/api/portfolio",
        response_model=PortfolioSummaryResponse,
        dependencies=[Depends(require_auth)],
    )
    async def get_portfolio(refresh: bool = Query(default=True)) -> PortfolioSummaryResponse:
        try:
            return await portfolio_service.get_portfolio_snapshot(force_refresh=refresh)
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/portfolio/risk-monitor", dependencies=[Depends(require_auth)])
    async def toggle_risk_monitor(payload: RiskMonitorToggleRequest) -> dict[str, Any]:
        enabled = portfolio_service.set_risk_monitor(payload.enabled)
        return {"risk_monitor_enabled": enabled}

    @app.get(
        "/api/scan",
        response_model=list[ScanOpportunityResponse],
        dependencies=[Depends(require_auth)],
    )
    async def scan_opportunities(
        top: int = Query(default=15, ge=1, le=100),
        min_volume: str = Query(default="5000000"),
        direction: str = Query(default="all"),
        fee_bps: str = Query(default="12"),
        holding_days: str = Query(default="7"),
    ) -> list[ScanOpportunityResponse]:
        dir_norm = direction.strip().lower()
        if dir_norm not in {"all", "positive", "negative"}:
            raise HTTPException(
                status_code=400, detail="direction must be one of: all, positive, negative"
            )
        try:
            min_vol_dec = Decimal(min_volume.strip())
            fee_bps_dec = Decimal(fee_bps.strip())
            hold_days_dec = Decimal(holding_days.strip())
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid numeric scan parameter: {exc}"
            ) from exc
        if (
            min_vol_dec < Decimal("0")
            or fee_bps_dec < Decimal("0")
            or hold_days_dec <= Decimal("0")
        ):
            raise HTTPException(
                status_code=400,
                detail="min_volume and fee_bps must be >= 0, holding_days must be > 0",
            )
        try:
            return await portfolio_service.scan_opportunities(
                top=top,
                min_volume=min_vol_dec,
                direction=dir_norm,
                fee_bps=fee_bps_dec,
                holding_days=hold_days_dec,
            )
        except GatewayError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/preview",
        response_model=TaskPreviewResponse,
        dependencies=[Depends(require_auth)],
    )
    async def preview_task(payload: TaskCreateRequest) -> TaskPreviewResponse:
        try:
            return supervisor.preview_task(payload)
        except (ConfigValidationError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post(
        "/api/tasks",
        response_model=TaskSnapshotResponse,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(require_auth)],
    )
    async def create_task(payload: TaskCreateRequest) -> TaskSnapshotResponse:
        try:
            snap = await supervisor.start_task(payload)
            ws_hub.notify_change()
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
        task_id: str, payload: TaskStopRequest | None = None
    ) -> TaskSnapshotResponse:
        reason = payload.reason if payload is not None else "manual_stop"
        try:
            snap = await supervisor.stop_task(task_id, reason=reason)
            ws_hub.notify_change()
            return snap
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/api/tasks/{task_id}/resume",
        response_model=TaskSnapshotResponse,
        dependencies=[Depends(require_auth)],
    )
    async def resume_task(task_id: str) -> TaskSnapshotResponse:
        try:
            snap = await supervisor.resume_task(task_id)
            ws_hub.notify_change()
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
    async def create_close_draft(task_id: str) -> CloseDraftResponse:
        try:
            return await supervisor.create_close_draft(task_id)
        except TaskNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ConfigValidationError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get(
        "/api/tasks",
        response_model=list[TaskSnapshotResponse],
        dependencies=[Depends(require_auth)],
    )
    async def list_tasks() -> list[TaskSnapshotResponse]:
        return await supervisor.list_tasks()

    @app.get(
        "/api/tasks/{task_id}/fills",
        response_model=list[FillItemResponse],
        dependencies=[Depends(require_auth)],
    )
    async def list_task_fills(task_id: str) -> list[FillItemResponse]:
        try:
            return await supervisor.get_task_fills(task_id)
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

        await websocket.accept()
        try:
            await ws_hub.add_client(websocket)
            while True:
                msg = await websocket.receive_text()
                if msg.strip().lower() == "ping":
                    await websocket.send_json({"type": "pong", "server_ts_ms": now_ms()})
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            ws_hub.remove_client(websocket)

    return app
