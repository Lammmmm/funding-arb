"""One-shot OKX read-only acceptance check. Uses the current service credential configuration."""

import argparse
import asyncio
import json
import tempfile
from decimal import Decimal
from pathlib import Path

from funding_arb.config.loader import load_credentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import ArbDirection, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import RiskLedger


async def check(symbols, policy_source=None):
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
                ledger.save(RiskLedger(policy_source).snapshot()["policy"])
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
                        "constraints",
                        "minimum_open",
                        "borrow_leverage",
                        "perp_leverage",
                        "usd_per_usdt",
                        "account_bound",
                    )
                    print(
                        json.dumps({k: r[k] for k in fields}, ensure_ascii=False, default=str),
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
    finally:
        await gateway.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("symbols", nargs="+")
    p.add_argument("--policy-source")
    args = p.parse_args()
    asyncio.run(check(args.symbols, args.policy_source))
