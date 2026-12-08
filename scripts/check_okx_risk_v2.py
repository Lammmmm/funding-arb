"""One-shot OKX read-only acceptance check. Uses the current service credential configuration."""

import argparse
import asyncio
import json
import sqlite3
import tempfile
from decimal import Decimal
from pathlib import Path

from funding_arb.config.loader import load_credentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import ArbDirection, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.advisor import run_capital_efficiency_advisor
from funding_arb.risk.ledger import RiskLedger
from funding_arb.risk.v2 import RiskPolicy


async def check(symbols, policy_source=None, *, run_advisor=False):
    creds = load_credentials(VenueId.OKX)
    if creds.simulated or not all((creds.api_key, creds.api_secret, creds.passphrase)):
        raise RuntimeError("OKX live read access is required")
    gateway = OkxExchangeGateway(ExchangeConfig(), creds, AsyncEventBus())

    async def deny_write(*args, **kwargs):
        raise RuntimeError("Exchange writes disabled in acceptance check")

    gateway.http.post = deny_write
    await gateway.connect()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = RiskLedger(Path(tmp) / "acceptance.sqlite3")
            if policy_source:
                uri = Path(policy_source).resolve().as_uri() + "?mode=ro"
                with sqlite3.connect(uri, uri=True) as db:
                    policy = db.execute("SELECT policy FROM risk_state").fetchone()[0]
                ledger.save(RiskPolicy.model_validate_json(policy))
            for symbol in symbols:
                try:
                    r = await assess(
                        gateway,
                        ledger,
                        Simulation(symbol=symbol, direction=ArbDirection.NEGATIVE),
                        Decimal("20"),
                        compare=True,
                    )
                    fields = (
                        "ts_ms",
                        "symbol",
                        "current_mm",
                        "equity",
                        "imr_pct",
                        "available",
                        "max_open_usdt",
                        "complete_pairs",
                        "reasons",
                        "bottleneck",
                        "primary_bottleneck",
                        "limit_origin",
                        "actionable_remediation",
                        "borrow_limit_source",
                        "constraints",
                        "capacity_breakdown",
                        "minimum_open",
                        "borrow_leverage",
                        "perp_leverage",
                        "usd_per_usdt",
                        "account_bound",
                    )
                    print(
                        json.dumps({k: r.get(k) for k in fields}, ensure_ascii=False, default=str),
                        flush=True,
                    )
                except Exception as exc:
                    print(
                        json.dumps(
                            dict(symbol=symbol, error=type(exc).__name__, reason=str(exc)),
                            ensure_ascii=False,
                        ),
                        flush=True,
                    )
                    raise
            if run_advisor:
                adv = await run_capital_efficiency_advisor(
                    gateway, ledger, symbol=symbols[0] if symbols else None
                )
                print(json.dumps({"advisor": adv}, ensure_ascii=False, default=str), flush=True)
    finally:
        await gateway.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("symbols", nargs="+")
    p.add_argument("--policy-source")
    p.add_argument("--advisor", action="store_true")
    args = p.parse_args()
    asyncio.run(check(args.symbols, args.policy_source, run_advisor=args.advisor))
