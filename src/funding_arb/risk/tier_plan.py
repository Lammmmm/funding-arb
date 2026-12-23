"""Split the free account margin between coins when every margin tier reprices a whole leg.

OKX charges the maintenance rate of the tier a leg *ends* in on the entire leg. A small
addition that crosses a boundary therefore raises the margin of everything already held.
Sizing each coin alone cannot see that the same margin may earn more elsewhere, so this
module compares all candidates on one shared budget. Read-only: nothing here sends orders.
"""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_CEILING

from funding_arb.core.precision import truncate_to_step
from funding_arb.core.types import AccountHealth
from funding_arb.risk.v2 import ONE, ZERO, Coin, RiskPolicy, Tier, tier_at

D = Decimal
# Smaller additions are not worth a separate round of orders.
MIN_ADDITION_USDT = D("200")
# Crossing a tier for pocket money uses up room a better coin may need later, so margin
# is charged at 0.5 USDT of expected profit per 100 USD.
MARGIN_CHARGE = D("0.005")
# OKX asks more margin for thinner coins. In 89 days none of the coins at 4% or less had a
# perpetual more than 1.8% below spot, while others reached 19% to 65%. The cap for one
# coin therefore shrinks as the maintenance rate it ends at rises.
CAP_SHARES = ((D("0.04"), D("1")), (D("0.12"), D("0.5")), (D("Infinity"), D("0.25")))
# Budget resolution. Rounded up per coin, so a plan can never overspend.
GRID = 240
SIZES_PER_COIN = 24


@dataclass(frozen=True, slots=True)
class Leg:
    tiers: tuple[Tier, ...]
    qty: Decimal  # base
    unit_usd: Decimal

    @property
    def rate(self) -> Decimal:
        return tier_at(self.tiers, self.qty).mm


@dataclass(frozen=True, slots=True)
class TierStatus:
    rate: Decimal  # maintenance rate of all legs together
    numbers: tuple[tuple[int, int], ...]  # tier in use and tier count, by leg
    room: Decimal  # base that still fits before a leg moves up
    next_rate: Decimal | None = None  # None: the last published tier ends there
    jump_usd: Decimal | None = None  # maintenance added by the crossing itself
    cut: Decimal | None = None  # base to close to drop one tier
    cut_rate: Decimal | None = None
    cut_freed_usd: Decimal | None = None


def coin_cap(cap_usdt: Decimal, rate: Decimal) -> Decimal:
    """Largest single-leg position, existing one included, for a pair at this margin rate."""
    return cap_usdt * next(share for ceiling, share in CAP_SHARES if rate <= ceiling)


def tier_status(legs: Sequence[Leg]) -> TierStatus:
    """Where a pair sits on its tier ladders and what one step up or down would do."""
    if not legs:
        raise ValueError("no legs")
    current = [tier_at(leg.tiers, leg.qty) for leg in legs]
    index = [leg.tiers.index(tier) for leg, tier in zip(legs, current)]
    rate = sum((t.mm for t in current), ZERO)
    room = min(t.end - leg.qty for leg, t in zip(legs, current))

    next_rate, jump = rate, ZERO
    for leg, tier, i in zip(legs, current, index):
        if tier.end - leg.qty > room:
            continue
        if i + 1 == len(leg.tiers):
            next_rate = jump = None
            break
        step = leg.tiers[i + 1].mm - tier.mm
        next_rate += step
        jump += (leg.qty + room) * leg.unit_usd * step

    cuts = [leg.qty - leg.tiers[i - 1].end for leg, i in zip(legs, index) if i]
    cut = cut_rate = freed = None
    if cuts:
        cut = min(cuts)
        after = [tier_at(leg.tiers, max(ZERO, leg.qty - cut)).mm for leg in legs]
        cut_rate = sum(after, ZERO)
        freed = sum((leg.qty * t.mm - max(ZERO, leg.qty - cut) * mm) * leg.unit_usd
                    for leg, t, mm in zip(legs, current, after))
    return TierStatus(rate, tuple((i + 1, len(leg.tiers)) for leg, i in zip(legs, index)),
                      room, next_rate, jump, cut, cut_rate, freed)


@dataclass(frozen=True, slots=True)
class Candidate:
    coin: Coin
    reverse: bool
    step: Decimal
    minimum: Decimal
    limit: Decimal  # base: borrow quota, or what free USDT can buy
    profit: Decimal  # expected USDT per USDT of single-leg notional over the trade, after costs
    # Debt keeps growing with interest. Without this margin a leg sized to the very end of
    # a tier would move up by itself within hours.
    debt_growth: Decimal = ZERO


@dataclass(frozen=True, slots=True)
class Addition:
    symbol: str
    order: int
    qty: Decimal
    amount: Decimal  # single-leg USDT
    profit: Decimal  # USDT over the whole trade, after costs
    margin_usd: Decimal  # added maintenance, including repricing of what is already held
    rate: Decimal
    mm: Decimal  # account ratio once this and every earlier addition is done


@dataclass(frozen=True, slots=True)
class _Need:
    maintenance: Decimal
    liquidation: Decimal
    initial: Decimal
    cost: Decimal
    cash: Decimal  # share of the free USDT


class _Sizer:
    """Marginal account effect of adding to one coin."""

    def __init__(self, c: Candidate, fx: Decimal):
        self.c, self.fx = c, fx
        coin = c.coin
        self.perp = abs(coin.perp)
        self.held = max(self.perp, abs(coin.spot), coin.debt)
        self.before = coin.margins(coin.debt, self.perp, coin.px, coin.mark)
        self.after = coin if not c.reverse else replace(coin, margin_tiers=tuple(
            replace(t, end=t.end / (ONE + c.debt_growth)) for t in coin.margin_tiers))

    def ends(self):
        """Sizes at which a leg reaches the end of a tier, the last one being a hard stop."""
        coin = self.after
        loan = [t.end - coin.debt for t in coin.margin_tiers] if self.c.reverse else []
        swap = [t.end - self.perp for t in coin.perp_tiers]
        spot = [end - coin.spot for end, _ in coin.discounts] if not self.c.reverse else []
        return loan, swap, spot

    def tiers(self, qty):
        coin, debt = self.after, self.c.coin.debt + (qty if self.c.reverse else ZERO)
        return tier_at(coin.margin_tiers, debt), tier_at(coin.perp_tiers, self.perp + qty)

    def rate(self, qty):
        loan, swap = self.tiers(qty)
        return (loan.mm if self.c.reverse else ZERO) + swap.mm

    def need(self, qty):
        coin = self.after
        new = coin.margins(coin.debt + (qty if self.c.reverse else ZERO), self.perp + qty,
                           coin.px, coin.mark)
        cost = qty * (coin.px + coin.mark) * coin.fee
        cash = ZERO
        if not self.c.reverse:
            # Spot bought with USDT only counts at its collateral discount.
            cost += (qty - coin.discounted(coin.spot + qty) + coin.discounted(coin.spot)) * coin.px
            cash = qty / self.c.limit
        return _Need(new[0] - self.before[0], new[2] - self.before[2], new[1] - self.before[1], cost, cash)

    def amount(self, qty):
        return qty * self.c.coin.px / self.fx

    def score(self, qty, need):
        return self.amount(qty) * self.c.profit - need.maintenance * MARGIN_CHARGE


def _largest(low: int, high: int, fits) -> int:
    while low < high:
        mid = (low + high + 1) // 2
        if fits(mid):
            low = mid
        else:
            high = mid - 1
    return low


def plan_additions(
    candidates: Sequence[Candidate], health: AccountHealth, policy: RiskPolicy, *,
    target_mm: Decimal, fx: Decimal, coin_cap_usdt: Decimal | None = None,
) -> list[Addition]:
    """Pick the additions with the highest expected profit that keep the account at target.

    Every coin may stop at any tier boundary, or partway through a tier when the budget
    runs out there. A multiple-choice knapsack over those sizes weighs all coins at once.
    """
    equity, ratio, initial = health.adjusted_equity_usd, health.margin_ratio, health.initial_margin_usd
    if (not equity or equity <= ZERO or initial is None or initial < ZERO or fx <= ZERO
            or (ratio is not None and ratio <= ZERO) or (ratio is None and health.maintenance_margin_usd)):
        raise ValueError("invalid account")
    floor = max(target_mm, policy.post_open)
    # The official ratio already covers every other position, order and liquidation fee.
    used = equity / ratio if ratio else ZERO
    budgets = (
        equity - floor * used,
        equity * policy.max_imr_pct / 100 - initial,
        health.available_margin_usd - equity * policy.reserve_pct / 100,
        ONE,
    )
    if min(budgets) <= ZERO:
        return []

    def shares(n: _Need):
        return (
            (floor * (n.maintenance + n.liquidation) + n.cost) / budgets[0],
            (n.initial + n.cost * policy.max_imr_pct / 100) / budgets[1],
            (n.initial + n.cost) / budgets[2],
            n.cash,
        )

    options = []  # (sizer, [(grid units, score, qty)])
    for c in candidates:
        if c.profit <= ZERO or c.limit <= ZERO:
            continue
        s = _Sizer(c, fx)
        coin = c.coin
        room = min([c.limit] + [leg[-1] for leg in s.ends() if leg])
        if policy.coin_cap:
            room = min(room, policy.coin_cap / coin.px - s.held)

        def fits(lots, s=s, step=c.step):
            qty = step * lots
            need = s.need(qty)
            return (
                max(shares(need)) <= ONE
                and (not coin_cap_usdt or s.amount(s.held + qty) <= coin_cap(coin_cap_usdt, s.rate(qty)))
                and (not policy.coin_mm_cap or s.before[0] + need.maintenance <= policy.coin_mm_cap)
            )

        most = _largest(0, int(max(ZERO, room) // c.step), fits)
        least = max(c.minimum, MIN_ADDITION_USDT * fx / coin.px)
        sizes = {c.step * (most * k // SIZES_PER_COIN) for k in range(1, SIZES_PER_COIN + 1)}
        sizes |= {truncate_to_step(end, c.step) for leg in s.ends() for end in leg
                  if ZERO < end <= c.step * most}
        rows = []
        for qty in sorted(q for q in sizes if q >= least):
            need = s.need(qty)
            score = s.score(qty, need)
            if score > ZERO:
                units = (max(shares(need)) * GRID).to_integral_value(ROUND_CEILING)
                rows.append((max(1, int(units)), score, qty))
        if rows:
            options.append((s, rows))

    best: list = [(ZERO, ())] * (GRID + 1)
    for i, (_, rows) in enumerate(options):
        new = list(best)
        for budget in range(1, GRID + 1):
            for units, score, qty in rows:
                if units <= budget:
                    prior = best[budget - units]
                    if prior[0] + score > new[budget][0]:
                        new[budget] = (prior[0] + score, prior[1] + ((i, qty),))
        best = new

    chosen = {i: qty for i, qty in best[GRID][1]}
    needs = {i: options[i][0].need(qty) for i, qty in chosen.items()}

    def total_fits(items):
        return all(sum(col) <= ONE for col in zip(*(shares(n) for n in items)))

    # Spend what the grid rounding left over, without entering another tier.
    ranked = sorted(chosen, key=lambda i: -options[i][0].score(chosen[i], needs[i]) / max(
        needs[i].maintenance, D("0.01")))
    for i in ranked:
        s, qty = options[i][0], chosen[i]
        tiers, step = s.tiers(qty), s.c.step
        cap = options[i][1][-1][2]
        others = [n for j, n in needs.items() if j != i]

        def extends(lots, s=s, step=step, tiers=tiers, others=others):
            size = step * lots
            return s.tiers(size) == tiers and total_fits([*others, s.need(size)])

        chosen[i] = step * _largest(int(qty // step), int(cap // step), extends)
        needs[i] = s.need(chosen[i])

    result, extra, cost = [], ZERO, ZERO
    for order, i in enumerate(ranked, start=1):
        s, qty, need = options[i][0], chosen[i], needs[i]
        extra += need.maintenance + need.liquidation
        cost += need.cost
        result.append(Addition(
            s.c.coin.symbol, order, qty, s.amount(qty), s.amount(qty) * s.c.profit,
            need.maintenance, s.rate(qty), (equity - cost) / (used + extra),
        ))
    return result
