"""Compare two hypothetical exits of the exact same hedged position."""

from decimal import Decimal as D

from funding_arb.core.enums import ArbDirection
from funding_arb.strategy.premium import compute_basis_pnl_usdt


def comparison(row, end, funding):
    direction = ArbDirection(row["direction"])
    q = D(row["qty_base"])
    spot, perp = D(end["spot"]), D(end["perp"])
    rate, mark = D(funding["rate"]), D(funding["mark"])
    if min(q, spot, perp, mark) <= 0 or not rate.is_finite():
        raise ValueError("无效复盘价格或费率")
    if row["quote_ms"] < funding["previous_ms"]:
        raise ValueError("期间存在额外结算")
    start_spot, start_perp = D(row["exit_spot"]), D(row["exit_perp"])
    change = compute_basis_pnl_usdt(
        qty_base=q,
        direction=direction,
        open_spot_price=start_spot,
        open_perp_price=start_perp,
        close_spot_price=spot,
        close_perp_price=perp,
    )
    # Common opening costs cancel. Legacy rows have no bps, so freeze exit fees.
    fee_delta = (
        q
        * (
            (spot - start_spot) * D(row.get("maker_bps", 0))
            + (perp - start_perp) * D(row.get("taker_bps", 0))
        )
        / 10000
    )
    fee = q * mark * rate * (-1 if direction == ArbDirection.NEGATIVE else 1)
    interest = D(row["interest_usdt"])
    carry = fee - interest
    edge = change - fee_delta + carry
    early = D(row["net_usdt"])
    return dict(
        early_usdt=early,
        late_usdt=early + edge,
        edge_usdt=edge,
        basis_change_usdt=change - fee_delta,
        fee_delta_usdt=fee_delta,
        settled_funding_usdt=fee,
        net_carry_usdt=carry,
        realized_rate=rate,
        mark=mark,
        source=end["source"],
        end_ms=end["ts_ms"],
        end_spot=spot,
        end_perp=perp,
        winner="持有" if edge > 0 else "提前平仓" if edge < 0 else "持平",
    )
