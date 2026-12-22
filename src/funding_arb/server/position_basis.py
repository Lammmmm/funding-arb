"""Read-only basis valuation from audited orders; never updates execution risk state."""

from decimal import Decimal

from funding_arb.core.enums import ArbDirection, InstrumentType, OrderSide
from funding_arb.core.precision import compute_net_fill_delta
from funding_arb.core.types import PersistedOrderRecord
from funding_arb.server.schemas import dec_to_str, quantize_str
from funding_arb.strategy.premium import compute_basis_pnl_usdt

_ZERO = Decimal("0")


def position_basis_fields(
    *,
    orders: list[PersistedOrderRecord],
    direction: ArbDirection,
    spot_qty: Decimal,
    perp_qty: Decimal,
    spot_price: Decimal | None,
    perp_price: Decimal | None,
    audit_fee_ccy: str | None = None,
) -> dict:
    """Value remaining matched inventory using moving-average entry prices.

    Closing/recovery orders reduce inventory at its entry cost; a fully closed leg
    resets that cost. Only the quantity covered by BOTH audited legs is valued.
    Unmatched exposure, funding, interest and trading fees are separate components.
    With audit_fee_ccy (base currency), also net base fees out of quantity and
    allocate entry fees over remaining inventory for the read-only observer.
    """
    fields = {
        "entry_spot_vwap": None,
        "entry_perp_vwap": None,
        "entry_premium_pct": None,
        "entry_premium_bps": None,
        "entry_basis_pnl_usdt": None,
        "basis_floating_pnl_usd": None,
        "basis_pnl_scope": "unavailable",
        "basis_verified_qty_base": "0",
        "basis_paired_qty_base": "0",
        "basis_coverage_pct": None,
        "basis_pnl_note": "",
    }
    if not spot_qty.is_finite() or not perp_qty.is_finite():
        fields["basis_pnl_note"] = "持仓数量无效"
        return fields
    if spot_qty * perp_qty > _ZERO:
        fields["basis_pnl_note"] = "双腿同向，无法计算对冲基差盈亏"
        return fields
    paired_qty = min(abs(spot_qty), abs(perp_qty))
    fields["basis_paired_qty_base"] = dec_to_str(paired_qty)
    if paired_qty == _ZERO:
        fields.update(
            basis_floating_pnl_usd="0.0000", basis_pnl_scope="unpaired",
            basis_pnl_note="无已配对双腿；单腿价格盈亏未计入基差",
        )
        return fields
    if any(p is None or not p.is_finite() or p <= _ZERO for p in (spot_price, perp_price)):
        fields["basis_pnl_note"] = "现货或永续实时价格未获取"
        return fields

    # Native order IDs deduplicate copies found in different local audit stores.
    unique = {}
    for rec in orders:
        order = rec.order
        key = (order.venue, order.symbol, order.exchange_order_id or order.client_order_id)
        unique[key] = rec
    fees = {"spot": _ZERO, "perp": _ZERO}
    quantities = {"spot": _ZERO, "perp": _ZERO}
    costs: dict[str, Decimal | None] = {"spot": _ZERO, "perp": _ZERO}
    for rec in sorted(unique.values(), key=lambda r: (
        r.order.created_ts_ms, r.order.updated_ts_ms, r.order.client_order_id,
    )):
        order = rec.order
        qty = order.filled_qty_base
        if not qty.is_finite() or qty < _ZERO:
            fields["basis_pnl_note"] = "历史成交数量无效"
            return fields
        if qty == _ZERO:
            continue
        leg = "perp" if order.inst_type == InstrumentType.PERP else "spot"
        entry_side = (
            OrderSide.BUY if (leg == "perp") == (direction == ArbDirection.NEGATIVE)
            else OrderSide.SELL
        )
        old_qty = quantities[leg]
        if audit_fee_ccy:
            qty = abs(compute_net_fill_delta(order, audit_fee_ccy))
        if order.side == entry_side:
            price = order.avg_fill_price
            if audit_fee_ccy:
                if order.fee_ccy.upper() == audit_fee_ccy:
                    fees[leg] += order.fee_paid * price
                elif order.fee_ccy.upper() == "USDT":
                    fees[leg] += order.fee_paid
                else:
                    fields["basis_pnl_note"] = "开仓手续费币种缺失或无法折算"
                    return fields
            quantities[leg] += qty
            if costs[leg] is None or not price.is_finite() or price <= _ZERO:
                costs[leg] = None
            else:
                costs[leg] += qty * price
        elif qty >= old_qty:
            quantities[leg], costs[leg], fees[leg] = _ZERO, _ZERO, _ZERO
        else:
            quantities[leg] -= qty
            fees[leg] *= quantities[leg] / old_qty
            if costs[leg] is not None:
                costs[leg] *= quantities[leg] / old_qty

    verified_qty = min(paired_qty, quantities["spot"], quantities["perp"])
    if verified_qty <= _ZERO:
        fields["basis_pnl_note"] = "缺少本轮双腿开仓成交记录"
        return fields
    if any(costs[leg] is None for leg in costs):
        fields["basis_pnl_note"] = "历史开仓成交均价缺失，不能以当前价格代替"
        return fields
    open_spot = costs["spot"] / quantities["spot"]
    open_perp = costs["perp"] / quantities["perp"]
    entry_prem_rate = (open_perp - open_spot) / open_spot
    entry_basis_pnl = (
        (open_spot - open_perp) * verified_qty
        if direction == ArbDirection.NEGATIVE
        else (open_perp - open_spot) * verified_qty
    )
    pnl = compute_basis_pnl_usdt(
        qty_base=verified_qty, direction=direction,
        open_spot_price=open_spot, open_perp_price=open_perp,
        close_spot_price=spot_price, close_perp_price=perp_price,
    )
    if audit_fee_ccy:
        fields["open_fee_per_base"] = dec_to_str(sum(fees[k] / quantities[k] for k in fees))
    coverage = verified_qty / paired_qty * Decimal("100")
    partial = verified_qty < paired_qty
    fields.update(
        entry_spot_vwap=dec_to_str(open_spot),
        entry_perp_vwap=dec_to_str(open_perp),
        entry_premium_pct=quantize_str(entry_prem_rate * Decimal("100"), 4),
        entry_premium_bps=quantize_str(entry_prem_rate * Decimal("10000"), 2),
        entry_basis_pnl_usdt=quantize_str(entry_basis_pnl, 4),
        basis_floating_pnl_usd=quantize_str(pnl, 4),
        basis_pnl_scope="partial" if partial else "full",
        basis_verified_qty_base=dec_to_str(verified_qty),
        basis_coverage_pct=quantize_str(coverage, 2),
        basis_spot_open_price=dec_to_str(open_spot),
        basis_perp_open_price=dec_to_str(open_perp),
        basis_spot_price=dec_to_str(spot_price),
        basis_perp_price=dec_to_str(perp_price),
        basis_pnl_note=(
            f"仅已核实 {quantize_str(coverage, 2)}% 配对仓位；其余历史成本缺失"
            if partial else "当前已配对仓位；不含资金费、借币利息、手续费及未对冲敞口盈亏"
        ),
    )
    return fields
