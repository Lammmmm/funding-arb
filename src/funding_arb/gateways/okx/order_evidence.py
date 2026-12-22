"""Read-only evidence for old, never-filled market entry intents.

An order-not-found response alone is insufficient. Only an entirely empty
execution window, no live orders, and an unchanged account baseline can settle one.
"""

import asyncio
from decimal import Decimal

from funding_arb.core.enums import InstrumentType
from funding_arb.core.exceptions import OrderNotFoundError
from funding_arb.core.types import now_ms


async def verify_empty_entry(
    gateway, symbol: str, client_id: str, sent_ts_ms: int, *,
    baseline_spot: Decimal = Decimal("0"), baseline_perp: Decimal = Decimal("0"),
    baseline_ts_ms: int | None = None,
):
    checked = now_ms()
    # Stay comfortably inside OKX's three-day trade history coverage. A short
    # network delay must never be confused with a rejected order.
    if not 60_000 <= checked - sent_ts_ms <= 2 * 86400_000:
        return None

    existing = baseline_spot < 0 < baseline_perp
    if (baseline_spot or baseline_perp) and not existing:
        return None
    ccy = symbol.removesuffix("-USDT")
    expected_spot = baseline_spot
    if existing:
        if not baseline_ts_ms or not 0 < baseline_ts_ms <= sent_ts_ms:
            return None
        # Existing cross-margin debt grows when interest is capitalized.
        # Require official debits, never infer interest from the observed delta.
        bills = await gateway.get_interest_accrued(ccy, limit=100)
        interest = {
            (str(row["ts"]), str(row.get("liab")), str(row["interest"])): Decimal(row["interest"])
            for row in bills
            if row.get("ccy") == ccy and row.get("type") == "2"
            and row.get("mgnMode") == "cross" and not row.get("instId")
            and baseline_ts_ms <= int(row["ts"]) <= checked and Decimal(row["interest"]) > 0
        }
        expected_spot -= sum(interest.values(), Decimal("0"))

    async def absent():
        try:
            await gateway.get_order(symbol, InstrumentType.MARGIN, client_order_id=client_id)
        except OrderNotFoundError as exc:
            return exc.code == "51603"
        return False

    async def unchanged():
        health, balances = await gateway.get_account_health_and_balances()
        if not 0 <= now_ms() - health.ts_ms <= 20_000:
            return False
        balance = balances.get(ccy)
        if existing:
            if balance is None or balance.frozen_balance_base:
                return False
            # OKX balance quantities are rounded at the last decimal places.
            if any(abs(q - expected_spot) > Decimal("1e-10") for q in (
                balance.equity_base, balance.cash_balance_base, -balance.liability_base,
            )):
                return False
            return await gateway.get_net_position_base(symbol + "-SWAP", InstrumentType.PERP) == baseline_perp
        if balance is not None and (
            balance.equity_base or balance.cash_balance_base or balance.liability_base
            or balance.interest_base or balance.frozen_balance_base
        ):
            return False
        return await gateway.get_net_position_base(symbol + "-SWAP", InstrumentType.PERP) == 0

    if not await absent() or not await unchanged():
        return None
    queries = []
    # Cross-account spot auto-borrow fills may be reported under SPOT. Verify
    # both classifications, without treating a failed/unsupported GET as empty.
    for kind in ("SPOT", "MARGIN"):
        for endpoint in ("orders-pending", "orders-history", "fills-history"):
            params = {"instType": kind, "instId": symbol, "limit": "100"}
            if endpoint != "orders-pending":
                params.update(begin=str(sent_ts_ms - 2000), end=str(checked))
            queries.append((endpoint, kind, params))
    if existing:
        for endpoint in ("orders-pending", "orders-history", "fills-history"):
            params = {"instType": "SWAP", "instId": symbol + "-SWAP", "limit": "100"}
            if endpoint != "orders-pending":
                params.update(begin=str(sent_ts_ms - 2000), end=str(checked))
            queries.append((endpoint, "SWAP", params))
    results = await asyncio.gather(*(
        gateway.http.get(
            "/api/v5/trade/" + endpoint, params=params, auth=True, require_data_list=True,
        )
        for endpoint, _, params in queries
    ))
    # Any event (even another order) makes this special-case proof unsuitable.
    # No truncated pages, approximate matching, or inferred fill quantities.
    if any(rows for rows in results):
        return None
    if not await absent() or not await unchanged():
        return None
    return dict(
        kind="verified_empty_entry", client_order_id=client_id, symbol=symbol,
        window_begin_ms=sent_ts_ms - 2000, window_end_ms=checked,
        checked_ts_ms=now_ms(), flat_before_and_after=not existing,
        expected_spot=str(expected_spot), expected_perp=str(baseline_perp),
        empty_queries=[f"{kind}/{endpoint}" for endpoint, kind, _ in queries],
    )
