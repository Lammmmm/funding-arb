"""Command-line interface for the Funding Rate Arbitrage Execution Engine."""

import asyncio
import click

from funding_arb.config.loader import load_app_config, load_credentials
from funding_arb.core.events import AsyncEventBus
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.registry import create_gateway
from funding_arb.monitor.logger import setup_logging
from funding_arb.monitor.notifier import build_notifier_from_env
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.leg_planner import build_leg_plan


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
    plan = build_leg_plan(cfg)

    click.echo("=" * 72)
    click.echo(f"Task ID        : {cfg.task.task_id}")
    click.echo(f"Venue / Env    : {cfg.exchange.venue.value.upper()} ({cfg.system.env.value})")
    click.echo(
        f"Strategy       : {cfg.task.direction.value.upper()} ARB - {cfg.task.action.value.upper()}"
    )
    target_desc = (
        f"{cfg.task.target_notional_usdt} {cfg.task.symbol_quote}"
        if cfg.task.target_notional_usdt is not None
        else f"{cfg.task.target_base_qty} {cfg.task.symbol_base}"
    )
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
    creds = load_credentials(cfg.exchange.venue)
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
            await store.close()

    asyncio.run(_run())


if __name__ == "__main__":
    main()
