"""Read-only sizing of additions to the current OKX reverse basket."""

from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN

from funding_arb.core.precision import truncate_to_step
from funding_arb.core.types import AccountHealth
from funding_arb.risk.v2 import Coin, RiskPolicy, ZERO

D = Decimal


@dataclass(frozen=True)
class ReverseHolding:
    coin: Coin
    step: Decimal
    minimum: Decimal
    borrow: Decimal | None

    @property
    def paired(self) -> Decimal:
        return min(-self.coin.spot, self.coin.debt, self.coin.perp)

    def limit(self, inventory: bool) -> Decimal:
        c = self.coin
        # A higher tier may require a leverage change. Never assume one.
        loan = max((t.end for t in c.margin_tiers if t.max_leverage >= c.spot_lever), default=ZERO)
        swap = max((t.end for t in c.perp_tiers if t.max_leverage >= c.perp_lever), default=ZERO)
        room = min(loan - c.debt, swap - c.perp)
        if inventory:
            if self.borrow is None:
                raise ValueError("unconfirmed loan")
            room = min(room, self.borrow)
        return truncate_to_step(room, self.step)


@dataclass(frozen=True)
class BasketEstimate:
    amount_usdt: Decimal
    projected_mm: Decimal
    allocations_usdt: dict[str, Decimal]
    constraint: str


def size_reverse_basket(
    health: AccountHealth,
    holdings: list[ReverseHolding],
    policy: RiskPolicy,
    usd_per_usdt: Decimal,
    *,
    inventory: bool,
) -> BasketEstimate:
    """Scale paired base quantities, with one shared account budget and discrete lots.

    Freeze each coin at its leverage/tier limit and scale the rest. In the
    inventory scenario also cap each coin at its confirmed max-loan quantity.
    """
    equity, mm, initial = health.adjusted_equity_usd, health.margin_ratio, health.initial_margin_usd
    if (
        not holdings
        or not equity
        or equity <= 0
        or not mm
        or mm <= 0
        or initial is None
        or initial < 0
        or usd_per_usdt <= 0
        or equity / mm < health.maintenance_margin_usd * D(".999")
    ):
        raise ValueError("incomplete account margin data")
    if any(h.paired <= 0 or h.coin.px <= 0 or h.coin.mark <= 0 for h in holdings):
        raise ValueError("invalid reverse holding")
    # Official mgnRatio captures the entire portfolio, including other positions,
    # outstanding orders and liquidation fees. Only add marginal requirements.
    denominator = equity / mm
    available = max(
        ZERO, health.available_margin_usd * D(".995") - equity * policy.reserve_pct / 100
    )
    limits = [h.limit(inventory) for h in holdings]
    ratios = [cap / h.paired for h, cap in zip(holdings, limits)]
    high = max(ratios).next_plus()
    baseline = [c.margins(c.debt, c.perp, c.px, c.mark) for c in (h.coin for h in holdings)]

    def project(scale):
        maintenance, added_initial, fees = ZERO, ZERO, ZERO
        amounts = {}
        for h, cap, old in zip(holdings, limits, baseline):
            c = h.coin
            qty = truncate_to_step(min(cap, scale * h.paired), h.step)
            if qty < h.minimum or not qty:
                continue
            # Tier changes reprice the entire leg. With negative spot equity
            # the sale proceeds offset the added debt at the same index.
            new = c.margins(c.debt + qty, c.perp + qty, c.px, c.mark)
            maintenance += new[0] - old[0] + new[2] - old[2]
            added_initial += new[1] - old[1]
            fees += qty * (c.px + c.mark) * c.fee
            amounts[c.symbol] = qty * c.px / usd_per_usdt
        after = equity - fees
        ratio = after / (denominator + maintenance)
        reason = None
        if ratio < policy.post_open:
            reason = "开仓后 MM 底线"
        elif (initial + added_initial) * 100 >= policy.max_imr_pct * after:
            reason = "初始保证金上限"
        elif added_initial + fees > available:
            reason = "可用保证金及预留"
        return reason, ratio, amounts

    lo = ZERO
    reason, ratio, amounts = project(high)
    if reason:
        # Every candidate is rounded down and evaluated again after rounding.
        for _ in range(80):
            mid = (lo + high) / 2
            if mid == lo or mid == high:
                break
            blocked, _, _ = project(mid)
            if blocked:
                high, reason = mid, blocked
            else:
                lo = mid
        _, ratio, amounts = project(lo)
    else:
        lo = high
        reason = "可借量或杠杆档位" if inventory else "当前杠杆档位"
    if policy.level(mm) == "cautious" and policy.cautious_pct < 100:
        # Cap total notional even when some coins have already saturated.
        cap = sum(amounts.values(), ZERO) * policy.cautious_pct / 100
        hi, lo = lo, ZERO
        for _ in range(80):
            mid = (lo + hi) / 2
            if sum(project(mid)[2].values(), ZERO) <= cap:
                lo = mid
            else:
                hi = mid
        _, ratio, amounts = project(lo)
        reason = "谨慎开仓比例"
    return BasketEstimate(
        sum(amounts.values(), ZERO).quantize(D(".01"), rounding=ROUND_DOWN),
        ratio,
        amounts,
        reason,
    )
