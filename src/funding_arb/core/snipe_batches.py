"""Quote-currency budgets shared by market-snipe execution and read-only planning."""

from dataclasses import dataclass
from decimal import ROUND_DOWN, ROUND_UP, Decimal

from funding_arb.core.precision import truncate_to_step

ZERO = Decimal("0")
INITIAL_BATCH = Decimal("500")
# With orders resting, a smaller unlocked rest waits until they have sold.
MIN_LOCK_USDT = Decimal("50")
# OKX takes 20 orders per request. Up to 14 full slices leave enough for the halves after them.
LADDER_ORDERS, FULL_SLICES = 20, 14


def ladder(total: Decimal, smallest: Decimal, cap: Decimal | None = None) -> list[Decimal]:
    """Split into slices of 500 USDT and halves of the last one, for one request.

    The exchange takes the orders in turn. Whatever the pool holds, those that fit add up
    to all of it but less than the smallest one, so no second try is needed to find out.
    """
    size = max(INITIAL_BATCH, (total / FULL_SLICES).to_integral_value(rounding=ROUND_UP))
    cap = size if cap is None else min(cap, size)
    sizes: list[Decimal] = []
    left = total
    while len(sizes) < LADDER_ORDERS - 1 and left >= smallest * 2:
        sizes.append(min(cap, (left / 2).to_integral_value(rounding=ROUND_DOWN)))
        left -= sizes[-1]
    sizes.append(min(left, cap))
    return sizes


# Of what OKX still lends the account of a coin, a little is left for a change of the price.
# Less than the second number is not worth another catch: the limit counts as reached.
LOAN_USE, LEAST_LOAN_USDT = Decimal("0.99"), Decimal("100")


@dataclass(frozen=True, slots=True)
class LoanLimit:
    """How many coins OKX lends this account at most, whatever its pool holds."""

    quota: Decimal
    used: Decimal
    price: Decimal  # USDT per coin
    sold: Decimal  # coins the task had sold by then

    @property
    def free_usdt(self) -> Decimal:
        return max(ZERO, self.quota - self.used) * self.price


@dataclass(frozen=True, slots=True)
class BatchLimits:
    cap: Decimal | None = None
    step: Decimal = ZERO
    minimum: Decimal = ZERO

    def next_budget(self, remaining: Decimal, desired: Decimal) -> Decimal:
        """One constant-time decision. Never reduce a probe or add an order."""
        budget = min(remaining, desired)
        if self.cap is not None:
            if self.cap <= ZERO:
                raise ValueError("交易所单笔交易限额无效，未发送订单")
            budget = min(budget, self.cap)
        tail = remaining - budget
        if budget == desired == INITIAL_BATCH or not ZERO < tail < min(INITIAL_BATCH, budget / 4):
            return budget
        # Only the last two orders change. The second uses the exact quote
        # remainder, and must fit even after doubling the smaller first fill.
        first = remaining / 2
        if self.step:
            first = truncate_to_step(first, self.step)
        second = remaining - first
        if first >= self.minimum and second <= min(budget, first * 2):
            return first
        return budget

    def plan(self, remaining: Decimal, desired: Decimal = INITIAL_BATCH) -> dict:
        """Project full fills with stable rules. Compress long runs at the cap."""
        segments = []
        count = 0
        balanced = False
        while remaining > ZERO:
            amount = self.next_budget(remaining, desired)
            if amount <= ZERO or amount < max(self.minimum, self.step):
                break
            balanced |= amount < min(remaining, desired, self.cap or remaining)
            repeats = 1
            if amount == self.cap:
                # Leave the final full slice and its possible tail to next_budget.
                repeats = max(1, int(remaining // amount) - 1)
            if segments and segments[-1]["amount_usdt"] == amount:
                segments[-1]["count"] += repeats
            else:
                segments.append(dict(amount_usdt=amount, count=repeats))
            count += repeats
            remaining -= amount * repeats
            desired = amount * 2
        return dict(
            order_cap_usdt=self.cap,
            next_batch_usdt=segments[0]["amount_usdt"] if segments else ZERO,
            segments=segments,
            batch_count=count,
            tail_balanced=balanced,
            residual_usdt=remaining,
        )

    def plan_limits(self, remaining: Decimal) -> dict:
        """Project one market order that finds quota, then limit orders for all the rest."""
        if self.cap is not None and self.cap <= ZERO:
            raise ValueError("交易所单笔交易限额无效，未发送订单")
        segments = []

        def add(amount, repeats=1):
            nonlocal remaining
            if segments and segments[-1]["amount_usdt"] == amount:
                segments[-1]["count"] += repeats
            else:
                segments.append(dict(amount_usdt=amount, count=repeats))
            remaining -= amount * repeats

        floor = max(self.minimum, self.step)
        first = min(remaining, INITIAL_BATCH, self.cap or remaining)
        if first > ZERO and first >= floor:
            add(first)
        while segments and remaining > ZERO and remaining >= floor:
            # Many full requests in a row, for a target far above the limit per order.
            full = int(remaining // self.cap) - 2 * LADDER_ORDERS if self.cap else 0
            if full > 0:
                add(self.cap, full)
            for amount in ladder(remaining, max(self.minimum, MIN_LOCK_USDT), self.cap):
                add(amount)
        return dict(
            order_cap_usdt=self.cap,
            next_batch_usdt=segments[0]["amount_usdt"] if segments else ZERO,
            segments=segments,
            batch_count=sum(s["count"] for s in segments),
            tail_balanced=False,
            residual_usdt=remaining,
        )
