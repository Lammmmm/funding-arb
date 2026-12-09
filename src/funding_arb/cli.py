"""Command-line interface for the Funding Rate Arbitrage Execution Engine."""

import asyncio
from contextlib import suppress
from decimal import Decimal
from pathlib import Path

import click

from funding_arb.config.loader import (
    ExchangeCredentials,
    load_app_config,
    load_credentials,
    resolve_runtime_environment,
)
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import AccountMode, Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import FundingArbError
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.spot_borrow import SpotBorrowQueue, borrow_inputs
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.gateways.registry import create_gateway
from funding_arb.monitor.logger import setup_logging
from funding_arb.monitor.notifier import build_notifier_from_env, build_telegram_notifier_from_env
from funding_arb.storage.spot_borrow import SpotBorrowStore, TERMINAL
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.leg_planner import build_leg_plan
from funding_arb.strategy.scanner import (
    format_opportunities_table,
    scan_funding_opportunities,
    scan_okx_funding_opportunities,
)


@click.group()
def main() -> None:
    """Low-Exposure Positive & Negative Funding Rate Arbitrage Engine (OKX & Binance)."""


@main.command("preview")
@click.option(
    "-c",
    "--config",
    "config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to YAML task configuration file.",
)
def preview_cmd(config_path: str) -> None:
    """Validate YAML config and preview the resolved two-leg execution blueprint."""
    cfg = load_app_config(config_path)
    resolved_env = resolve_runtime_environment(cfg.exchange.venue, cfg.system.env)
    plan = build_leg_plan(cfg)

    click.echo("=" * 72)
    click.echo(f"Task ID        : {cfg.task.task_id}")
    click.echo(f"Venue / Env    : {cfg.exchange.venue.value.upper()} ({resolved_env.env.value})")
    click.echo(
        f"Strategy       : {cfg.task.direction.value.upper()} ARB - {cfg.task.action.value.upper()}"
    )
    target_desc = cfg.task.format_target_display()
    click.echo(f"Target Size    : {target_desc} (Maker slice: {cfg.quoting.single_slice_usdt} USDT)")
    click.echo("-" * 72)
    click.echo(
        f"[MAKER LEG]    : {plan.maker_leg.leg_type.value.upper():<5} | "
        f"{plan.maker_leg.inst_type.value.upper():<6} | {plan.maker_leg.symbol:<16} | "
        f"Side={plan.maker_leg.side.value.upper():<4} | "
        f"AutoBorrow={plan.maker_leg.auto_borrow_repay} | ReduceOnly={plan.maker_leg.reduce_only}"
    )
    click.echo(
        f"[TAKER LEG]    : {plan.taker_leg.leg_type.value.upper():<5} | "
        f"{plan.taker_leg.inst_type.value.upper():<6} | {plan.taker_leg.symbol:<16} | "
        f"Side={plan.taker_leg.side.value.upper():<4} | "
        f"Mode={cfg.hedging.taker_order_type.value} | ReduceOnly={plan.taker_leg.reduce_only}"
    )
    click.echo("-" * 72)
    click.echo(
        f"Hedge Triggers : Notional >= {cfg.hedging.hedge_threshold_usdt} USDT | "
        f"Timeout >= {cfg.hedging.max_unhedged_sec}s | "
        f"AdverseDrift >= {cfg.hedging.adverse_move_bps} bps"
    )
    min_margin_disp = (
        str(cfg.risk.min_margin_ratio) if cfg.risk.min_margin_ratio is not None else "disabled"
    )
    click.echo(
        f"Risk Guard     : HardMaxUnhedged = {cfg.risk.hard_max_unhedged_usdt} USDT | "
        f"MinMarginRatio = {min_margin_disp}"
    )
    click.echo("=" * 72)


@main.command("run")
@click.option(
    "-c",
    "--config",
    "config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to YAML task configuration file.",
)
def run_cmd(config_path: str) -> None:
    """Start the live/demo arbitrage execution engine."""
    cfg = load_app_config(config_path)
    setup_logging(cfg.system.log_level)
    creds = load_credentials(cfg.exchange.venue, expected_env=cfg.system.env)
    bus = AsyncEventBus()
    gateway = create_gateway(cfg.exchange, creds, bus)
    store = SqliteStateStore(cfg.system.state_db_path)
    notifier = build_notifier_from_env()
    engine = ArbitrageExecutionEngine(
        cfg,
        gateway,
        bus,
        state_store=store,
        notifier=notifier,
    )

    async def _run() -> None:
        try:
            await engine.start()
        finally:
            close_task = asyncio.ensure_future(store.close())
            while not close_task.done():
                try:
                    await asyncio.shield(close_task)
                except asyncio.CancelledError:
                    pass

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        click.echo("Engine stopped gracefully by user interrupt (Ctrl+C).")


@main.command("borrow")
@click.option("--ccy", prompt="借币币种（例如 SOL）", help="OKX currency code, such as SOL.")
@click.option("--amount", prompt="借币数量（按币）", help="Quantity in units of the selected coin.")
@click.option("--state-db", type=click.Path(path_type=Path, dir_okay=False),
              default=Path("data/spot_borrow.sqlite3"), show_default=True)
@click.option("--live", is_flag=True, hidden=True, expose_value=False)
def borrow_cmd(ccy: str, amount: str, state_db: Path) -> None:
    """Borrow in batches on live OKX Spot until the target is reached."""
    try:
        symbol, qty = borrow_inputs(ccy, amount)
        credentials = load_credentials(VenueId.OKX, expected_env=Environment.LIVE)
    except (FundingArbError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc
    if not (credentials.api_key and credentials.api_secret and credentials.passphrase):
        raise click.ClickException("请先配置 OKX API Key、Secret 和 Passphrase。")
    telegram = build_telegram_notifier_from_env()
    if telegram is None:
        raise click.ClickException("请先配置 TELEGRAM_BOT_TOKEN 和 TELEGRAM_CHAT_ID。")

    async def run_borrow() -> None:
        gateway = OkxExchangeGateway(
            ExchangeConfig(), credentials, AsyncEventBus(), rate_limiter=OkxRateLimiter()
        )

        async def get_gateway() -> OkxExchangeGateway:
            return gateway

        try:
            queue = SpotBorrowQueue(SpotBorrowStore(state_db), get_gateway, telegram)
            task = await queue.add(symbol, format(qty, "f"))
            click.echo(f"LIVE | 已启动 {symbol} 借币任务，目标 {qty:f}。按 Ctrl+C 暂停。")
            worker = asyncio.create_task(queue.run())
            try:
                while True:
                    current = queue.store.get(task.task_id)
                    if current.status in TERMINAL or (current.control == "pause" and not current.pending):
                        click.echo(f"{symbol} 已借入 {current.borrowed:f}，剩余 {current.remaining:f}")
                        if current.status != "completed":
                            raise click.ClickException(current.error or "借币任务已停止")
                        break
                    await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                with suppress(KeyError):
                    queue.store.control(task.task_id, task.account, "pause")
                click.echo("借币任务已暂停，可以在控制台查看。")
                raise
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
        finally:
            await gateway.close()
    try:
        asyncio.run(run_borrow())
    except (FundingArbError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc


@main.command("scan")
@click.option(
    "--venue",
    default="okx",
    type=click.Choice(["okx", "binance"], case_sensitive=False),
    help="Target exchange venue to scan.",
)
@click.option("--top", default=15, show_default=True, type=int, help="Top N opportunities.")
@click.option(
    "--min-volume",
    default="5000000",
    show_default=True,
    type=str,
    help="Minimum 24h quote volume in USDT.",
)
@click.option(
    "--direction",
    default="all",
    show_default=True,
    type=click.Choice(["all", "positive", "negative"], case_sensitive=False),
    help="Filter by arbitrage direction.",
)
@click.option(
    "--fee-bps",
    default="12",
    show_default=True,
    type=str,
    help="Round-trip trading fee assumption in bps.",
)
@click.option(
    "--holding-days",
    default="7",
    show_default=True,
    type=str,
    help="Assumed holding days for fee amortization.",
)
@click.option(
    "--only-borrowable",
    is_flag=True,
    default=False,
    help="Filter out negative-arb opportunities without borrowable quota.",
)
@click.option(
    "--min-borrow-usdt",
    default="0",
    show_default=True,
    type=str,
    help="Minimum available borrow quota in USDT for negative-arb coins (when filtering).",
)
def scan_cmd(
    venue: str,
    top: int,
    min_volume: str,
    direction: str,
    fee_bps: str,
    holding_days: str,
    only_borrowable: bool,
    min_borrow_usdt: str,
) -> None:
    """Scan live public exchange funding rates without credentials."""
    venue_id = VenueId(venue.lower())
    creds = ExchangeCredentials("", "", simulated=False)
    exch_cfg = ExchangeConfig(venue=venue_id)
    bus = AsyncEventBus()
    gateway = (
        OkxExchangeGateway(exch_cfg, creds, bus)
        if venue_id == VenueId.OKX
        else create_gateway(exch_cfg, creds, bus)
    )
    min_borrow_dec = Decimal(min_borrow_usdt)

    async def _scan() -> str:
        await gateway.connect()
        try:
            items = await scan_funding_opportunities(
                gateway,
                venue=venue_id,
                min_volume_24h_usdt=Decimal(min_volume),
                direction_filter=direction,
                top_n=top,
                round_trip_fee_bps=Decimal(fee_bps),
                holding_days_assumption=Decimal(holding_days),
                only_borrowable=only_borrowable,
                min_borrow_usdt=min_borrow_dec if min_borrow_dec > Decimal("0") else None,
                check_borrow_availability=only_borrowable or min_borrow_dec > Decimal("0"),
            )
            return format_opportunities_table(items)
        finally:
            await gateway.close()

    table = asyncio.run(_scan())
    click.echo(table)


@main.command("serve")
@click.option(
    "--venue",
    default="all",
    show_default=True,
    type=click.Choice(["all", "okx", "binance"], case_sensitive=False),
    help="Exchange venue(s) to host (`all` enables OKX + Binance in one switchable dashboard).",
)
@click.option(
    "--account-mode",
    default=None,
    type=click.Choice(
        ["unified_single_ccy", "unified_multi_ccy", "portfolio_margin", "classic_split"],
        case_sensitive=False,
    ),
    help="Optional account mode override (unified_* for OKX; portfolio_margin/classic_split for Binance).",
)
@click.option(
    "--host",
    default="127.0.0.1",
    show_default=True,
    type=str,
    help="Bind address (keep 127.0.0.1 for SSH local port forwarding).",
)
@click.option(
    "--port",
    default=None,
    type=int,
    help="HTTP/WebSocket listening port (default: 8787 for all/OKX, 8788 for Binance-only).",
)
@click.option(
    "--db-path",
    default=None,
    type=str,
    help="Primary SQLite WAL state database path (OKX DB when hosting all, or single-venue DB).",
)
@click.option(
    "--binance-db-path",
    default=None,
    type=str,
    help="Binance SQLite WAL state database path when hosting `all` (default: data/binance_state.sqlite3).",
)
@click.option(
    "--log-level",
    default="INFO",
    show_default=True,
    type=str,
    help="Logging verbosity level.",
)
def serve_cmd(
    venue: str,
    account_mode: str | None,
    host: str,
    port: int | None,
    db_path: str | None,
    binance_db_path: str | None,
    log_level: str,
) -> None:
    """Start the 24/7 daemon backend and real-time switchable Web dashboard."""
    import uvicorn

    from funding_arb.server.app import create_app, resolve_server_venue_env

    setup_logging(log_level)
    venue_norm = venue.lower()
    mode_enum = AccountMode(account_mode.lower()) if account_mode else None

    if host not in {"127.0.0.1", "localhost", "::1"}:
        click.echo(
            f"WARNING: binding to non-loopback host {host!r}; ensure firewall/DASHBOARD_TOKEN are enabled.",
            err=True,
        )

    if venue_norm == "all":
        effective_port = port if port is not None else 8787
        okx_db = db_path if db_path is not None else "data/okx_state.sqlite3"
        bn_db = binance_db_path if binance_db_path is not None else "data/binance_state.sqlite3"
        okx_env, okx_sim = resolve_server_venue_env(VenueId.OKX)
        bn_env, bn_sim = resolve_server_venue_env(VenueId.BINANCE)
        modes: dict[VenueId, AccountMode] | None = None
        if mode_enum in {AccountMode.PORTFOLIO_MARGIN, AccountMode.CLASSIC_SPLIT}:
            modes = {VenueId.BINANCE: mode_enum}
        elif mode_enum is not None:
            modes = {VenueId.OKX: mode_enum}
        click.echo(
            f"Starting funding-arb MULTI-VENUE (OKX + Binance) dashboard on http://{host}:{effective_port} "
            f"[OKX env={okx_env.value.upper()} simulated={okx_sim} db={okx_db} | "
            f"BINANCE env={bn_env.value.upper()} simulated={bn_sim} db={bn_db}]"
        )
        app = create_app(
            venues=[VenueId.OKX, VenueId.BINANCE],
            account_modes=modes,
            db_path=okx_db,
            binance_db_path=bn_db,
            server_envs={VenueId.OKX: okx_env, VenueId.BINANCE: bn_env},
        )
        uvicorn.run(app, host=host, port=effective_port, log_level=log_level.lower())
        return

    venue_id = VenueId(venue_norm)
    effective_port = (
        port if port is not None else (8788 if venue_id == VenueId.BINANCE else 8787)
    )
    effective_db_path = (
        db_path
        if db_path is not None
        else (
            binance_db_path
            if venue_id == VenueId.BINANCE and binance_db_path is not None
            else ("data/binance_state.sqlite3" if venue_id == VenueId.BINANCE else "data/okx_state.sqlite3")
        )
    )
    resolved_env, simulated = resolve_server_venue_env(venue_id)
    click.echo(
        f"Starting funding-arb {venue_id.value.upper()} dashboard server on http://{host}:{effective_port} "
        f"[env={resolved_env.value.upper()} simulated={simulated} db={effective_db_path}]"
    )
    app = create_app(
        venue=venue_id,
        account_mode=mode_enum,
        db_path=effective_db_path,
        server_env=resolved_env,
    )
    uvicorn.run(app, host=host, port=effective_port, log_level=log_level.lower())


if __name__ == "__main__":
    main()
