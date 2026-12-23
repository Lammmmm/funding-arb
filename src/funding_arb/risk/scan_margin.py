"""Read-only, one-candidate-at-a-time sizing for the OKX opportunities table."""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.core.types import AccountHealth
from funding_arb.risk.v2 import Coin, RiskPolicy, ZERO, tier_at


@dataclass(frozen=True)
class ScanEstimate:
    loan_rate: Decimal | None = None
    swap_rate: Decimal | None = None
    amount: Decimal | None = None  # single-leg USDT
    income: Decimal | None = None  # annualized USDT
    combined: Decimal | None = None  # percentage points on the same account equity
    note: str = ""


def estimate_addition(
    coin: Coin, health: AccountHealth, policy: RiskPolicy, *, reverse: bool,
    fx: Decimal, step: Decimal, minimum: Decimal, limit: Decimal | None,
    net_apr: Decimal, blocked: str = "",
) -> ScanEstimate:
    """Reprice the entire existing leg at each new tier. Search integer paired lots."""
    c = coin
    equity, mm = health.adjusted_equity_usd, health.margin_ratio
    initial = health.initial_margin_usd
    if (not equity or equity <= ZERO or initial is None or initial < ZERO
            or min(c.px, c.mark, fx, step) <= ZERO or (mm is not None and mm <= ZERO)
            or (mm is None and health.maintenance_margin_usd)):
        raise ValueError("invalid account or price")
    debt, perp = c.debt, abs(c.perp)
    loan = tier_at(c.margin_tiers, debt).mm if reverse else ZERO
    swap = tier_at(c.perp_tiers, perp).mm
    if blocked or limit is None:
        return ScanEstimate(loan, swap, note=blocked or "额度未核实")

    room = min(limit, c.perp_tiers[-1].end - perp)
    if reverse:
        room = min(room, c.margin_tiers[-1].end - debt)
    elif c.discounts:
        # Beyond the last published collateral tier the discount is unknown, so stop there.
        room = min(room, c.discounts[-1][0] - c.spot)
    if policy.coin_cap:
        room = min(room, policy.coin_cap / c.px - max(perp, abs(c.spot)))
    denominator = equity / mm if mm else ZERO
    available = health.available_margin_usd - equity * policy.reserve_pct / 100
    old_mm, old_im, old_liq = c.margins(debt, perp, c.px, c.mark)

    def fits(qty):
        new_mm, new_im, new_liq = c.margins(debt + qty if reverse else debt, perp + qty, c.px, c.mark)
        cost = qty * (c.px + c.mark) * c.fee
        if not reverse:
            # A cash spot purchase replaces USDT with its discounted collateral value.
            cost += (qty - (c.discounted(c.spot + qty) - c.discounted(c.spot))) * c.px
        after = equity - cost
        return (
            after >= policy.post_open * (denominator + new_mm - old_mm + new_liq - old_liq)
            and (initial + new_im - old_im) * 100 < after * policy.max_imr_pct
            and new_im - old_im + cost <= available
            and (not policy.coin_mm_cap or new_mm <= policy.coin_mm_cap)
        )

    lo, hi = 0, int(max(ZERO, room) // step)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if fits(step * mid):
            lo = mid
        else:
            hi = mid - 1
    if mm and policy.level(mm) == "cautious":
        lo = int(lo * policy.cautious_pct / 100)
    qty = step * lo
    if qty < minimum or qty * c.px < policy.min_partial_open_usd:
        qty = ZERO
    amount = qty * c.px / fx
    income = amount * net_apr / 100
    loan = tier_at(c.margin_tiers, debt + qty).mm if reverse else ZERO
    swap = tier_at(c.perp_tiers, perp + qty).mm
    note = f"开仓后账户 MM 底线 {policy.post_open * 100:g}%"
    if not qty:
        note = "当前可借量为零" if reverse and limit == ZERO else "保证金、现金或额度不足一笔"
    return ScanEstimate(loan, swap, amount, income, income * fx * 100 / equity, note)
