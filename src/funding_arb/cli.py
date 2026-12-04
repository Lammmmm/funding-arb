"""Command-line interface for the Funding Rate Arbitrage Execution Engine."""

import asyncio
from decimal import Decimal
import click

from funding_arb.config.loader import (
    ExchangeCredentials,
    load_app_config,
    load_credentials,
    resolve_runtime_environment,
)
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.registry import create_gateway
from funding_arb.monitor.logger import setup_logging
from funding_arb.monitor.notifier import build_notifier_from_env
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.leg_planner import build_leg_plan
from funding_arb.strategy.scanner import (
    format_opportunities_table,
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
    click.echo(
        f"Risk Guard     : HardMaxUnhedged = {cfg.risk.hard_max_unhedged_usdt} USDT | "
        f"MinMarginRatio = {cfg.risk.min_margin_ratio}"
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


@main.command("scan")
@click.option(
    "--venue",
    default="okx",
    type=click.Choice(["okx"], case_sensitive=False),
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
def scan_cmd(
    venue: str,
    top: int,
    min_volume: str,
    direction: str,
    fee_bps: str,
    holding_days: str,
) -> None:
    """Scan live public OKX funding rates without exchange credentials."""
    venue_id = VenueId(venue.lower())
    creds = ExchangeCredentials("", "", simulated=False)
    exch_cfg = ExchangeConfig(venue=venue_id)
    bus = AsyncEventBus()
    gateway = OkxExchangeGateway(exch_cfg, creds, bus)

    async def _scan() -> str:
        await gateway.connect()
        try:
            items = await scan_okx_funding_opportunities(
                gateway,
                min_volume_24h_usdt=Decimal(min_volume),
                direction_filter=direction,
                top_n=top,
                round_trip_fee_bps=Decimal(fee_bps),
                holding_days_assumption=Decimal(holding_days),
            )
            return format_opportunities_table(items)
        finally:
            await gateway.close()

    table = asyncio.run(_scan())
    click.echo(table)


@main.command("serve")
@click.option(
    "--host",
    default="127.0.0.1",
    show_default=True,
    type=str,
    help="Bind address (keep 127.0.0.1 for SSH local port forwarding).",
)
@click.option(
    "--port",
    default=8787,
    show_default=True,
    type=int,
    help="HTTP/WebSocket listening port.",
)
@click.option(
    "--db-path",
    default="data/okx_state.sqlite3",
    show_default=True,
    type=str,
    help="SQLite WAL state database path.",
)
@click.option(
    "--log-level",
    default="INFO",
    show_default=True,
    type=str,
    help="Logging verbosity level.",
)
def serve_cmd(host: str, port: int, db_path: str, log_level: str) -> None:
    """Start the 24/7 OKX daemon backend and real-time Web dashboard."""
    import uvicorn

    from funding_arb.server.app import create_app, resolve_server_okx_env

    setup_logging(log_level)
    resolved_env, simulated = resolve_server_okx_env()
    if host not in {"127.0.0.1", "localhost", "::1"}:
        click.echo(
            f"WARNING: binding to non-loopback host {host!r}; ensure firewall/DASHBOARD_TOKEN are enabled.",
            err=True,
        )
    click.echo(
        f"Starting funding-arb OKX dashboard server on http://{host}:{port} "
        f"[env={resolved_env.value.upper()} simulated={simulated}]"
    )
    app = create_app(db_path=db_path, server_env=resolved_env)
    uvicorn.run(app, host=host, port=port, log_level=log_level.lower())


if __name__ == "__main__":
    main()
