"""Read-only evidence for old, never-filled market entry intents.

An order-not-found response alone is insufficient. Only an entirely empty
execution window, no live orders, and zero balances/positions can settle one.
"""

import asyncio

from funding_arb.core.enums import InstrumentType
from funding_arb.core.exceptions import OrderNotFoundError
from funding_arb.core.types import now_ms


async def verify_empty_entry(gateway, symbol: str, client_id: str, sent_ts_ms: int):
    checked = now_ms()
    # Stay comfortably inside OKX's three-day trade history coverage. A short
    # network delay must never be confused with a rejected order.
    if not 60_000 <= checked - sent_ts_ms <= 2 * 86400_000:
        return None

    async def absent():
        try:
            await gateway.get_order(symbol, InstrumentType.MARGIN, client_order_id=client_id)
        except OrderNotFoundError:
            return True
        return False

    async def flat():
        health, balances = await gateway.get_account_health_and_balances()
        if not 0 <= now_ms() - health.ts_ms <= 20_000:
            return False
        balance = balances.get(symbol.removesuffix("-USDT"))
        if balance is not None and (
            balance.equity_base or balance.cash_balance_base or balance.liability_base
            or balance.interest_base or balance.frozen_balance_base
        ):
            return False
        return await gateway.get_net_position_base(symbol + "-SWAP", InstrumentType.PERP) == 0

    if not await absent() or not await flat():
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
    if not await absent() or not await flat():
        return None
    return dict(
        kind="verified_empty_entry", client_order_id=client_id, symbol=symbol,
        window_begin_ms=sent_ts_ms - 2000, window_end_ms=checked,
        checked_ts_ms=now_ms(), flat_before_and_after=True,
        empty_queries=[f"{kind}/{endpoint}" for endpoint, kind, _ in queries],
    )
