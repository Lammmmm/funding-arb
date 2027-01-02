"""Verify one terminal task's reservation against its persisted legs and OKX."""

from decimal import Decimal

from funding_arb.core.enums import ArbAction, ArbDirection, InstrumentType, OrderSide, TaskState
from funding_arb.core.precision import base_qty_to_exchange_size, exchange_size_to_base_qty
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.interest import balance_rounding, cross_interest_since


async def terminal_reservation_settled(gw, store, owner: str) -> bool:
    """Caller must hold the owner's executor lock until the ledger is updated."""
    rec = await store.load_task_record(owner)
    if (not rec or rec.state not in {TaskState.COMPLETED, TaskState.HALTED}
            or rec.action != ArbAction.OPEN
            or rec.baseline_spot_base is None or rec.baseline_perp_base is None):
        return False
    orders = await store.load_task_orders(owner)
    spot = perp = Decimal(0)
    meta = await gw.get_instrument_meta(rec.perp_symbol, InstrumentType.PERP)
    for record in orders:
        order = record.order
        if record.submission_unknown or not order.status.is_terminal:
            return False
        qty = order.filled_qty_base * (1 if order.side == OrderSide.BUY else -1)
        if order.symbol == rec.spot_symbol and order.inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}:
            spot += qty
        elif order.symbol == rec.perp_symbol and order.inst_type == InstrumentType.PERP:
            perp += qty
        else:
            return False
        if order.fee_ccy == meta.base_ccy:
            spot -= order.fee_paid

    # Interest is account debt, never hedge execution. Check the task's own
    # fills separately so a debit cannot hide a tradeable residual.
    _, tradeable = base_qty_to_exchange_size(abs(spot + perp), meta, strict_min_check=False)
    if tradeable:
        return False
    negative = rec.direction == ArbDirection.NEGATIVE
    parts = ((rec.spot_symbol, InstrumentType.MARGIN if negative else InstrumentType.SPOT),
             (rec.perp_symbol, InstrumentType.PERP))
    balances = []
    for symbol, kind in parts:
        if await gw.get_open_orders(symbol, kind):
            return False
        balances.append(await gw.get_net_position_base(symbol, kind))
    if balances[1] != rec.baseline_perp_base + perp:
        return False
    expected = rec.baseline_spot_base + spot
    spot_meta = await gw.get_instrument_meta(rec.spot_symbol, InstrumentType.SPOT)
    tolerance = min(exchange_size_to_base_qty(spot_meta.lot_size, spot_meta), balance_rounding(expected))
    if abs(expected - balances[0]) > tolerance:
        if not negative or not orders or not rec.baseline_captured_ts_ms or balances[0] > expected:
            return False
        interest = await cross_interest_since(gw, meta.base_ccy, rec.baseline_captured_ts_ms, now_ms())
        if not interest or abs(expected - interest - balances[0]) > tolerance:
            return False

    health = await gw.get_account_health()
    last_update = max([rec.updated_ts_ms, *(r.order.updated_ts_ms for r in orders)])
    if not (0 <= now_ms() - health.ts_ms <= 20000 and health.ts_ms >= last_update):
        return False
    for value, (symbol, kind) in zip(balances, parts, strict=True):
        if await gw.get_net_position_base(symbol, kind) != value or await gw.get_open_orders(symbol, kind):
            return False
    return True
