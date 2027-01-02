"""Account-level policy and OKX cross-currency projections. Monetary inputs are Decimal."""

from dataclasses import dataclass, field, replace
from decimal import ROUND_CEILING, ROUND_DOWN, Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from funding_arb.core.enums import ArbDirection
from funding_arb.core.precision import truncate_to_step

D = Decimal
ZERO = D("0")
ONE = D("1")
HUNDRED = D("100")
CENT = D(".01")
SCENARIOS = {
    "light": ((D("-.2"), D(".2")), D(".01")),
    "standard": ((D("-.2"), D(".2")), D(".015")),
    "medium": ((D("-.5"), D(".5")), D(".02")),
    "extreme_up": ((ONE,), D(".04")),
    "tail_up": ((D("2"),), D(".05")),
    "extreme_down": ((D("-.8"),), D(".04")),
}
_EXTREME_SCENARIOS = frozenset({"extreme_up", "tail_up", "extreme_down"})


class RiskPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    normal: Decimal = D("5.0")
    post_open: Decimal = Field(default=D("5.0"), gt=D("1"))
    reduce: Decimal = Field(default=D("3.0"), ge=D("1.1"))
    emergency: Decimal = Field(default=D("2.0"), gt=0)
    recovery: Decimal = D("5.0")
    max_imr_pct: Decimal = Field(default=D("100"), gt=0, le=100)
    reserve_pct: Decimal = Field(default=D("0"), ge=0, lt=100)
    stress_hard_gate: bool = False
    stress_floor: Decimal = Field(default=D("3"), ge=3)
    extreme_stress_floor: Decimal = Field(default=D("3"), ge=D("1.2"), le=D("10"))
    concentration_pct: Decimal = Field(default=D("100"), gt=0, le=100)
    cautious_pct: Decimal = Field(default=D("100"), gt=0, le=100)
    single_coin_equity_mult: Decimal | None = Field(default=None, gt=0)
    single_coin_mm_budget_pct: Decimal | None = Field(default=None, gt=0, le=100)
    bootstrap_notional_mult: Decimal = Field(default=D("2.5"), ge=0)
    min_partial_open_usd: Decimal = Field(default=ZERO, ge=0)
    coin_cap: Decimal | None = Field(default=None, gt=0)
    coin_mm_cap: Decimal | None = Field(default=None, gt=0)
    coin_stress_loss_cap: Decimal | None = Field(default=None, gt=0)
    max_coins: int | None = Field(default=None, ge=1)
    enforced: tuple[str, ...] = ("standard", "extreme_up")

    @model_validator(mode="after")
    def check_thresholds(self):
        if not (
            self.emergency < self.reduce < self.post_open
            and self.reduce < self.normal <= self.recovery
        ):
            raise ValueError(
                "Require emergency < reduce < post_open and reduce < normal <= recovery"
            )
        if "standard" not in self.enforced or set(self.enforced) - SCENARIOS.keys():
            raise ValueError("Standard stress is mandatory; unknown scenario")
        return self

    def scenario_floor(self, scenario_name: str) -> Decimal:
        """Return the minimum allowed MM ratio for a given stress scenario."""
        if scenario_name in _EXTREME_SCENARIOS:
            return max(self.reduce, self.extreme_stress_floor)
        return self.stress_floor

    def level(self, mm: Decimal) -> str:
        top = max(self.normal, self.post_open)
        for floor, label in (
            (top, "normal"),
            (self.post_open, "cautious"),
            (self.reduce, "warning"),
            (self.emergency, "reduce"),
        ):
            if mm >= floor:
                return label
        return "emergency"


PRESETS = {
    "balanced": RiskPolicy(),
    "conservative": RiskPolicy(
        normal=D("6.0"),
        post_open=D("6.0"),
        reduce=D("3.5"),
        emergency=D("2.5"),
        recovery=D("6.0"),
        max_imr_pct=D("100"),
        reserve_pct=D("0"),
        stress_hard_gate=False,
        stress_floor=D("3.5"),
        extreme_stress_floor=D("3.5"),
        concentration_pct=D("100"),
        cautious_pct=D("100"),
        single_coin_equity_mult=None,
        single_coin_mm_budget_pct=None,
        bootstrap_notional_mult=D("2.0"),
        enforced=("standard", "medium", "extreme_up"),
    ),
    "aggressive": RiskPolicy(
        normal=D("5.0"),
        post_open=D("5.0"),
        reduce=D("3.0"),
        emergency=D("2.0"),
        recovery=D("5.0"),
        max_imr_pct=D("100"),
        reserve_pct=D("0"),
        stress_hard_gate=False,
        stress_floor=D("3.0"),
        extreme_stress_floor=D("3.0"),
        concentration_pct=D("100"),
        cautious_pct=D("100"),
        single_coin_equity_mult=None,
        single_coin_mm_budget_pct=None,
        bootstrap_notional_mult=D("3.0"),
        enforced=("standard", "extreme_up"),
    ),
}


@dataclass(frozen=True)
class Tier:
    end: Decimal
    mm: Decimal
    im: Decimal
    max_leverage: Decimal


def tier_at(tiers: tuple[Tier, ...], qty: Decimal) -> Tier:
    for tier in tiers:
        if qty <= tier.end:
            return tier
    raise ValueError("仓位超过交易所公布的最高档位")


@dataclass(frozen=True)
class Coin:
    symbol: str
    spot: Decimal  # signed base equity, with accrued debt included
    debt: Decimal  # gross liability for maintenance calculation
    perp: Decimal  # signed base position
    px: Decimal  # USD per base
    mark: Decimal
    discounts: tuple[tuple[Decimal, Decimal], ...]
    margin_tiers: tuple[Tier, ...]  # ceilings normalized into base currency
    perp_tiers: tuple[Tier, ...]
    perp_lever: Decimal
    spot_lever: Decimal
    fee: Decimal  # conservative taker cost per leg

    accrued_interest: Decimal = ZERO
    borrow_apr: Decimal = ZERO
    funding_apr: Decimal = ZERO
    market_borrow_lever: Decimal | None = None
    inst_perp_max_lever: Decimal | None = None
    leg_fees: tuple[Decimal, Decimal] | None = None  # taker rates of spot and perp

    @property
    def effective_perp_max_lever(self) -> Decimal:
        """Maximum cross leverage supported by the perp instrument before tier clamping."""
        return self.inst_perp_max_lever or self.perp_tiers[0].max_leverage

    @property
    def effective_margin_max_lever(self) -> Decimal:
        """Maximum cross leverage supported by the margin market before tier clamping."""
        return min(
            self.margin_tiers[0].max_leverage,
            self.market_borrow_lever or self.margin_tiers[0].max_leverage,
        )

    def discounted(self, qty: Decimal) -> Decimal:
        if qty <= 0:
            return qty
        result = floor = ZERO
        for ceiling, rate in self.discounts:
            result += (min(qty, ceiling) - floor) * rate
            if qty <= ceiling:
                return result
            floor = ceiling
        raise ValueError(f"{self.symbol}: collateral tiers incomplete")

    def margins(self, debt: Decimal, perp: Decimal, price: Decimal, mark: Decimal):
        m = tier_at(self.margin_tiers, debt)
        p = tier_at(self.perp_tiers, abs(perp))
        dn, pn = debt * price, abs(perp) * mark
        return (
            dn * m.mm + pn * p.mm,
            dn * max(m.im, ONE / self.spot_lever) + pn * max(p.im, ONE / self.perp_lever),
            (dn + pn) * self.fee,
        )


@dataclass(frozen=True)
class CloseActivity:
    """What new entries have to know about the closes that are running."""

    symbols: frozenset[str] = frozenset()
    blocked: bool = False  # unclear what one of them has done, or its hedge is late
    resting_usdt: Decimal = ZERO  # value of their open orders


@dataclass(frozen=True)
class Frame:
    equity: Decimal
    available: Decimal
    imr: Decimal
    mmr: Decimal
    mm: Decimal | None  # None only for verified zero maintenance and no positions
    ts_ms: int
    coins: tuple[Coin, ...]
    borrow_cap: Decimal
    book_cap: Decimal
    exchange_cap: Decimal
    free_cash: Decimal
    issues: tuple[str, ...] = ()
    balance_ts: int = 0
    step_usd: Decimal = ZERO
    minimum_usd: Decimal = ZERO
    market_max_loan_lever: Decimal | None = None
    borrow_surplus_usd: Decimal | None = None
    borrow_limit_source: str | None = None
    order_size_cap_usd: Decimal | None = None
    spot_max_size_usd: Decimal | None = None
    swap_max_size_usd: Decimal | None = None
    pending_order_symbols: tuple[str, ...] = ()
    # Renewal-only reuse of exchange-reported reservations, never fresh opening capacity.
    renewal_cash_credit_usd: Decimal = ZERO
    renewal_borrow_credit_usd: Decimal = ZERO
    renewal_imr_credit_usd: Decimal = ZERO
    # Market entry cache metadata, independent of the financial projection.
    funding_valid_until_ms: int | None = field(default=None, compare=False)
    # How many coins OKX lends this account at most, by its VIP level, and how many it has lent.
    loan_quota: Decimal | None = None
    loan_used: Decimal | None = None


def with_inflight_reservations(
    frame: Frame,
    *,
    imr_usd: Decimal,
    mmr_usd: Decimal,
    cash_usd: Decimal = ZERO,
    fees_usd: Decimal = ZERO,
) -> Frame:
    """Apply marginal IMR, MMR, spot cash, and fee burdens of concurrent in-flight batches."""
    imr_add = max(ZERO, imr_usd)
    mmr_add = max(ZERO, mmr_usd)
    cash_use = max(ZERO, cash_usd)
    fee_use = max(ZERO, fees_usd)
    if imr_add == ZERO and mmr_add == ZERO and cash_use == ZERO and fee_use == ZERO:
        return frame
    eff_eq = max(ZERO, frame.equity - fee_use)
    orig_liq = max(ZERO, frame.equity / frame.mm - frame.mmr) if frame.mm else ZERO
    eff_imr = max(ZERO, frame.imr + imr_add)
    eff_mmr = max(ZERO, frame.mmr + mmr_add)
    eff_avail = max(ZERO, frame.available - imr_add - cash_use - fee_use)
    eff_free_cash = max(ZERO, frame.free_cash - cash_use - fee_use)
    denom = eff_mmr + orig_liq
    eff_mm = (eff_eq / denom) if denom > ZERO else frame.mm
    return replace(
        frame,
        equity=eff_eq,
        available=eff_avail,
        imr=eff_imr,
        mmr=eff_mmr,
        mm=eff_mm,
        free_cash=eff_free_cash,
    )


@dataclass(frozen=True)
class Projection:
    equity: Decimal
    maintenance: Decimal
    liquidation_fee: Decimal
    initial: Decimal
    delta: Decimal
    gross: Decimal
    fees: Decimal
    spot_assets: Decimal
    debt_value: Decimal
    perp_pnl_change: Decimal
    basis_pnl: Decimal

    @property
    def mm(self):
        denom = self.maintenance + self.liquidation_fee
        return self.equity / denom if denom > 0 else None


def static_reference(
    equity, initial, available, official_mm, gross, perp_lever, loan_lever, policy
):
    """Static diagnostic using constant equity and average maintenance plus liquidation fees."""
    if not official_mm or gross <= 0 or equity <= 0:
        return None
    denominator = equity / official_mm
    marginal_mm = 2 * denominator / gross
    marginal_im = ONE / perp_lever + ONE / loan_lever

    def room(floor):
        return max(ZERO, (equity / floor - denominator) / marginal_mm)

    return dict(
        reduction_floor=room(policy.reduce),
        opening_floor=room(policy.post_open),
        available=max(ZERO, available - equity * policy.reserve_pct / HUNDRED) / marginal_im,
        initial=max(ZERO, equity * policy.max_imr_pct / HUNDRED - initial) / marginal_im,
    )


class Evaluator:
    """Anchor current values to OKX, then apply per-coin collateral/P&L and tier deltas."""

    def __init__(self, frame: Frame, coin: str, direction: ArbDirection, policy: RiskPolicy):
        self.f, self.symbol, self.direction, self.p = frame, coin, direction, policy
        self.assets = {x.symbol: x for x in frame.coins}
        self.target = self.assets[coin]
        self.sign = ONE if direction == ArbDirection.POSITIVE else -ONE

    def project(self, amount: Decimal, move=ZERO, basis=ZERO, only=None, *, first_leg=None) -> Projection:
        f = self.f
        eq, mmr, imr = f.equity, f.mmr, f.imr
        liq = max(ZERO, f.equity / f.mm - f.mmr) if f.mm else ZERO
        delta = gross = fees = ZERO
        assets = debt_value = pnl = basis_pnl = ZERO
        for c in f.coins:
            change = amount * self.sign / c.px if c.symbol == self.symbol else ZERO
            spot_change = ZERO if first_leg == "perp" else change
            perp_change = ZERO if first_leg == "spot" else -change
            spot, perp = c.spot + spot_change, c.perp + perp_change
            debt = max(ZERO, c.debt + max(-spot, ZERO) - max(-c.spot, ZERO))
            price, mark = c.px, c.mark
            if only is None or only == c.symbol:
                price *= ONE + move
                mark *= (ONE + move) * (ONE - basis if perp >= 0 else ONE + basis)
            if move or basis:
                interest = debt * c.borrow_apr / (HUNDRED * 365)
                debt += interest
                spot -= interest
            assets += max(ZERO, spot + debt) * price
            debt_value += debt * price
            pnl += perp * (mark - c.mark)
            if only is None or only == c.symbol:
                basis_pnl += perp * (mark - c.mark * (ONE + move))
            old_mm, old_im, old_fee = c.margins(c.debt, c.perp, c.px, c.mark)
            new_mm, new_im, new_fee = c.margins(debt, perp, price, mark)
            fees += (abs(spot_change)*c.px + abs(perp_change)*c.mark) * c.fee
            eq += (
                c.discounted(spot) * price
                - c.discounted(c.spot) * c.px
                - spot_change * c.px
                + perp * (mark - c.mark)
            )
            mmr += new_mm - old_mm
            imr += new_im - old_im
            liq += new_fee - old_fee
            gross += abs(spot) * price + abs(perp) * mark
            delta += spot * price + perp * mark
        return Projection(
            eq - fees,
            max(ZERO, mmr),
            max(ZERO, liq),
            max(ZERO, imr),
            delta,
            gross,
            fees,
            assets,
            debt_value,
            pnl,
            basis_pnl,
        )

    def stress(self, amount, scenarios):
        results = {}
        for name in scenarios:
            moves, basis = SCENARIOS[name]
            worst = None
            for move in moves:
                for coin in (None, *self.assets):
                    v = self.project(amount, move, basis, coin)
                    if worst is None or (
                        v.mm is not None and (worst["mm"] is None or v.mm < worst["mm"])
                    ):
                        worst = dict(
                            scope=coin or "ALL",
                            move=move,
                            basis=basis,
                            mm=v.mm,
                            equity=v.equity,
                            maintenance=v.maintenance,
                            initial=v.initial,
                            liquidation_fee=v.liquidation_fee,
                            delta=v.delta,
                            spot_assets=v.spot_assets,
                            debt=v.debt_value,
                            perp_pnl_change=v.perp_pnl_change,
                            basis_pnl=v.basis_pnl,
                        )
            results[name] = worst
        return results

    def paired_values(self):
        return {
            c.symbol: min(abs(c.spot), abs(c.perp)) * c.px if c.spot * c.perp < 0 else ZERO
            for c in self.f.coins
        }

    def minimum_for_diversification(self):
        # Monotonic diversification allows incremental builds without requiring single-shot dilution.
        return ZERO

    def account_capacity_bound(self):
        return None

    def opening_margin_budget(self, amount, *, slice_usd=None, paired_hedge_buffer=False):
        del slice_usd, paired_hedge_buffer
        f, p = self.f, self.p
        projected = self.project(amount)
        initial = max(ZERO, projected.initial - f.imr)
        cash = amount if self.sign > ZERO else ZERO
        base_reserve = max(ZERO, f.equity * p.reserve_pct / HUNDRED)
        effective_available = max(ZERO, f.available * D("0.995"))
        return dict(
            paired_initial_usd=initial,
            fees_usd=projected.fees,
            cash_usd=cash,
            hedge_initial_already_included_usd=ZERO,
            hedge_total_buffer_usd=ZERO,
            additional_hedge_buffer_usd=ZERO,
            base_reserve_usd=base_reserve,
            effective_reserve_usd=base_reserve,
            required_usd=initial + cash + projected.fees + base_reserve,
            available_usd=f.available,
            effective_available_usd=effective_available,
        )

    def check_single_batch_liquidation_safety(
        self, batch_usd: Decimal, floor: Decimal = D("1.5")
    ) -> tuple[bool, Decimal | None]:
        """Verify an actual single-batch fill survives +-5% single-leg shock above liquidation danger."""
        if batch_usd <= ZERO:
            return True, self.f.mm
        worst_mm: Decimal | None = None
        for leg in ("spot", "perp"):
            for shock in (D("-.05"), D(".05")):
                first = self.project(batch_usd, shock, D(".015"), self.symbol, first_leg=leg)
                if first.equity <= ZERO:
                    return False, ZERO
                if first.mm is not None:
                    if worst_mm is None or first.mm < worst_mm:
                        worst_mm = first.mm
                    if first.mm < floor:
                        return False, worst_mm
        return True, worst_mm

    def _compute_limits_with_details(self, *, slice_usd: Decimal | None = None,
                                     paired_hedge_buffer: bool = False):
        f, p, c = self.f, self.p, self.target
        sign = self.sign
        levels = self.paired_values()
        total, own = sum(levels.values(), ZERO), levels[c.symbol]
        share = p.concentration_pct / HUNDRED
        cap = max(ZERO, (c.perp_tiers[-1].end - abs(c.perp)) * c.px)

        # Layer 1: Single-coin absolute notional & maintenance-margin budget (opt-in).
        abs_notional_cap = (
            max(ZERO, p.single_coin_equity_mult * f.equity)
            if p.single_coin_equity_mult is not None
            else None
        )
        if p.coin_cap is not None:
            abs_notional_cap = (
                p.coin_cap if abs_notional_cap is None else min(abs_notional_cap, p.coin_cap)
            )
        abs_room = max(ZERO, abs_notional_cap - own) if abs_notional_cap is not None else cap

        mm_budget = (
            max(ZERO, (f.equity / p.reduce) * (p.single_coin_mm_budget_pct / HUNDRED))
            if p.single_coin_mm_budget_pct is not None
            else None
        )
        if p.coin_mm_cap is not None:
            mm_budget = p.coin_mm_cap if mm_budget is None else min(mm_budget, p.coin_mm_cap)

        # Layer 2: Bootstrap exemption + Monotonic diversification rule (when share < 100%).
        min_coins = int((ONE / share).to_integral_value(rounding=ROUND_CEILING))
        count = sum(1 for x in levels.values() if x > 0)
        in_bootstrap = (total < p.bootstrap_notional_mult * f.equity) or (count < min_coins)
        rel_room = None
        room = abs_room
        if share < ONE:
            largest = max(levels.values(), default=ZERO)
            rel_room = max(ZERO, (share * total - own) / (ONE - share))
            if total and own < largest and largest > share * total:
                rel_room = max(rel_room, largest - own)
            elif in_bootstrap and (not total or total == own):
                seed = abs_notional_cap if abs_notional_cap is not None else f.equity * share
                rel_room = max(rel_room, seed - own)
            room = min(room, rel_room)
        if p.max_coins and count + int(not own) > p.max_coins:
            room = ZERO
        opposite_side_block = sign * c.spot < 0 or sign * c.perp > 0
        if opposite_side_block:
            room = ZERO  # opening against an existing opposite-side pair must be a close
        single_coin_cap_active = bool(
            p.concentration_pct < HUNDRED
            or p.single_coin_equity_mult is not None
            or p.single_coin_mm_budget_pct is not None
            or p.coin_cap is not None
            or p.coin_mm_cap is not None
            or p.coin_stress_loss_cap is not None
            or p.max_coins is not None
            or opposite_side_block
        )

        def allowed(x, kind):
            v = self.project(x)
            if kind == "MM":
                return v.equity > 0 and (v.mm is None or v.mm >= p.post_open)
            if kind == "MM_reduce":
                return v.equity > 0 and (v.mm is None or v.mm >= p.reduce)
            if kind == "IMR":
                return v.equity > 0 and v.initial * HUNDRED < p.max_imr_pct * v.equity
            if kind == "available_raw":
                cash_cost = x if sign > 0 else ZERO
                needed = max(ZERO, v.initial - f.imr) + cash_cost + v.fees
                return needed <= max(ZERO, f.available * D("0.995")) and cash_cost <= f.free_cash
            if kind == "available":
                budget = self.opening_margin_budget(
                    x, slice_usd=slice_usd, paired_hedge_buffer=paired_hedge_buffer
                )
                return (
                    budget["required_usd"] <= budget["effective_available_usd"]
                    and budget["cash_usd"] <= f.free_cash
                )
            if kind == "concentration":
                if x > room:
                    return False
                qty = sign * x / c.px
                mm, _, _ = c.margins(max(ZERO, c.debt - min(ZERO, qty)), c.perp - qty, c.px, c.mark)
                if mm_budget is not None and mm > mm_budget:
                    return False
                if p.coin_stress_loss_cap:
                    return all(
                        v.equity - self.project(x, shock, D(".015"), c.symbol).equity
                        <= p.coin_stress_loss_cap
                        for shock in SCENARIOS["standard"][0]
                    )
                return True
            if kind == "stress_standard":
                return all(
                    r["equity"] > 0 and (r["mm"] is None or r["mm"] >= p.stress_floor)
                    for r in self.stress(x, ("standard",)).values()
                )
            if kind == "stress_extreme":
                return all(
                    r["equity"] > 0 and (r["mm"] is None or r["mm"] >= p.scenario_floor("extreme_up"))
                    for r in self.stress(x, ("extreme_up",)).values()
                )
            return all(
                r["equity"] > 0 and (r["mm"] is None or r["mm"] >= (max(p.reduce, p.scenario_floor(name)) if name in p.enforced else p.reduce))
                for name, r in self.stress(x, SCENARIOS).items()
            )

        def bound(kind):
            # A cent is the display and admission quantum in single-leg USD notional.
            lo, hi = 0, int(cap * 100)
            while lo < hi:
                mid = (lo + hi + 1) // 2
                try:
                    ok = allowed(D(mid) / 100, kind)
                except ValueError:
                    ok = False
                if ok:
                    lo = mid
                else:
                    hi = mid - 1
            return D(lo) / 100

        limits: dict[str, Decimal | None] = {
            "MM": bound("MM"),
            "IMR": bound("IMR") if p.max_imr_pct < HUNDRED else None,
            "available": bound("available"),
            "stress": bound("stress"),
            "single_leg": None,
        }
        stress_reference_capacity = limits["stress"]
        if not p.stress_hard_gate:
            limits["stress"] = None  # Read-only diagnostic; never gates opening capacity.
        limits["concentration"] = bound("concentration") if single_coin_cap_active else None
        mm_reduce = bound("MM_reduce")
        avail_raw = bound("available_raw")
        stress_standard = bound("stress_standard")
        stress_extreme = bound("stress_extreme")

        published_tier_cap = cap
        if sign < 0:
            published_tier_cap = min(
                published_tier_cap,
                max(ZERO, (c.margin_tiers[-1].end - c.debt) * c.px),
            )
            if f.borrow_surplus_usd is not None:
                published_tier_cap = min(published_tier_cap, max(ZERO, f.borrow_surplus_usd))

        tier_cap = published_tier_cap
        if (
            self.target.perp_lever > c.perp_tiers[0].max_leverage
            or sign < 0
            and c.spot_lever > c.margin_tiers[0].max_leverage
        ):
            tier_cap = ZERO
        else:
            perp_end = max(t.end for t in c.perp_tiers if t.max_leverage >= c.perp_lever)
            tier_cap = min(tier_cap, max(ZERO, perp_end - abs(c.perp)) * c.px)
            if sign < 0:
                loan_end = max(t.end for t in c.margin_tiers if t.max_leverage >= c.spot_lever)
                tier_cap = min(tier_cap, max(ZERO, loan_end - c.debt) * c.px)

        # Preserve synthetic Frame(..., exchange_cap=0) unit-test overrides while
        # ensuring live OKX single-order limits (`order_size_cap_usd`) never clip total capacity.
        if f.order_size_cap_usd is None and f.exchange_cap < tier_cap:
            exchange_total_cap = min(published_tier_cap, tier_cap, max(ZERO, f.exchange_cap))
        else:
            exchange_total_cap = min(published_tier_cap, tier_cap)

        limits.update(
            borrow=f.borrow_cap if sign < 0 else None,
            depth=f.book_cap,
            exchange=exchange_total_cap,
            published_tier=published_tier_cap,
            current_tier=tier_cap,
            order_size_cap=f.order_size_cap_usd,
        )
        details = dict(
            mm_theoretical_usdt=mm_reduce,
            mm_post_open_usdt=limits["MM"],
            mm_stress_standard_usdt=stress_standard,
            mm_stress_extreme_usdt=stress_extreme,
            mm_stress_usdt=stress_reference_capacity,
            avail_raw_exchange_usdt=avail_raw,
            tier_cap_usdt=tier_cap,
            published_tier_cap_usdt=published_tier_cap,
            in_bootstrap=in_bootstrap,
            abs_notional_room_usd=abs_room,
            rel_notional_room_usd=rel_room,
            single_coin_mm_budget_usd=mm_budget,
        )
        return limits, details

    def limits(self, *, slice_usd: Decimal | None = None):
        limits, _ = self._compute_limits_with_details(slice_usd=slice_usd)
        return limits

    def leverage_tier_diagnostics(self, required_usd: Decimal) -> list[dict]:
        """Explain quantity ceilings independently of available account margin."""
        c = self.target
        if required_usd <= ZERO:
            return []
        checks = [("perp", "永续", c.perp_tiers, c.perp_lever, abs(c.perp), c.mark)]
        if self.sign < 0:
            checks.append(("borrow", "借币", c.margin_tiers, c.spot_lever, c.debt, c.px))
        result = []
        for leg, label, tiers, leverage, current_qty, price in checks:
            eligible = [t.end for t in tiers if t.max_leverage >= leverage]
            ceiling = max(eligible, default=ZERO)
            room = max(ZERO, ceiling - current_qty) * c.px
            if required_usd <= room:
                continue
            projected_qty = current_qty + required_usd / c.px
            projected_tier = next((t for t in tiers if projected_qty <= t.end), None)
            recommended = (
                max(ONE, min(leverage, projected_tier.max_leverage).to_integral_value(rounding=ROUND_DOWN))
                if projected_tier is not None else None
            )
            extra_initial = None
            if recommended is not None:
                current_tier = tier_at(tiers, current_qty)
                extra_initial = current_qty * price * (
                    max(current_tier.im, ONE / recommended) - max(current_tier.im, ONE / leverage)
                )
            message = (
                f"{c.symbol} {label}杠杆阶梯受限：当前 {leverage}x，"
                f"已有 {current_qty} 币，当前杠杆最多 {ceiling} 币，新增空间约 {room:.2f} USD"
            )
            if recommended is None:
                message += "；完整目标超过公开最高仓位档位，需减小目标"
            else:
                message += (
                    f"；完整目标需将{label}杠杆降至 {recommended}x 或更低，"
                    f"存量初始保证金预计增加 {extra_initial:.2f} USD，调整后须重新核验账户容量"
                )
            result.append(dict(
                leg=leg, symbol=c.symbol, current_leverage=leverage,
                current_qty_base=current_qty, max_qty_base=ceiling, remaining_usd=room,
                projected_qty_base=projected_qty, recommended_leverage=recommended,
                additional_existing_initial_usd=extra_initial, message=message,
            ))
        return result

    def _build_remediation(
        self, bottleneck: str, limits: dict, details: dict, required_usd: Decimal = ZERO,
    ) -> list[str]:
        f = self.f
        if bottleneck == "exchange" and details["tier_cap_usdt"] <= f.exchange_cap:
            tier_details = self.leverage_tier_diagnostics(required_usd)
            return [d["message"] for d in tier_details] or [
                "当前杠杆对应的币数量档位限制新增仓位；降低对应杠杆可扩大数量上限，调整后需复核保证金"
            ]
        hints: list[str] = []
        leverage_candidates: list[str] = []
        for coin_item in f.coins:
            try:
                p_tier = tier_at(coin_item.perp_tiers, abs(coin_item.perp))
                rec_perp = int(min(p_tier.max_leverage, coin_item.effective_perp_max_lever))
                if coin_item.perp_lever < rec_perp and (abs(coin_item.perp) > 0 or coin_item.symbol == self.symbol):
                    leverage_candidates.append(
                        f"{coin_item.symbol} 永续 {coin_item.perp_lever}x->{rec_perp}x"
                    )
            except ValueError:
                pass
            if coin_item.debt > 0 or (coin_item.symbol == self.symbol and self.sign < 0):
                try:
                    buf_debt = min(coin_item.debt * D("1.03"), coin_item.margin_tiers[-1].end)
                    m_tier = tier_at(coin_item.margin_tiers, buf_debt)
                    rec_spot = int(min(m_tier.max_leverage, coin_item.effective_margin_max_lever))
                    if coin_item.spot_lever < rec_spot:
                        leverage_candidates.append(
                            f"{coin_item.symbol} 借币 {coin_item.spot_lever}x->{rec_spot}x"
                        )
                except ValueError:
                    pass

        if bottleneck in ("exchange", "available", "IMR"):
            if leverage_candidates:
                hints.append(
                    "可在 OKX 手动上调杠杆以释放闲置 IMR：" + "、".join(leverage_candidates[:4])
                )
            if bottleneck == "available" and details["avail_raw_exchange_usdt"] > limits["available"]:
                hints.append("系统预留了双腿 Taker 对冲安全缓冲，可缩小单笔切片或提高存量杠杆释放 availEq")
        elif bottleneck == "borrow":
            if f.borrow_limit_source == "account_margin":
                msg = "OKX max-loan 受账户可用保证金×借币杠杆截断"
                if leverage_candidates:
                    msg += "，手动调整杠杆释放 IMR 后可放大可借额度（" + "、".join(leverage_candidates[:3]) + "）"
                hints.append(msg)
            elif f.borrow_limit_source == "account_surplus_limit":
                hints.append("受账户/VIP 借币剩余限额 (surplusLmt) 限制，请更换标的或提升限额")
            else:
                hints.append("交易所借币池实时可借余量不足，可启用抢币队列等待短暂释放或分批吃单")
        elif bottleneck == "concentration":
            hints.append("目标币种触及单币绝对上限/维持保证金预算或稳态占比上限，建议分散至其他低集中度标的")
        elif bottleneck == "single_leg":
            hints.append("一腿先成交时压力 MM 不足，核对现有净敞口和本批次规模")
        elif bottleneck in ("MM", "stress"):
            hints.append("触及维持保证金率或极端行情压测底线，建议分散配置低 MMR 主流标的并控制总杠杆")
        elif bottleneck == "depth":
            hints.append("当前盘口滑点内深度不足，可降低单批切片规模或等待流动性恢复")
        return hints

    def report(
        self,
        amount,
        now_ms,
        *,
        other_reserved_usd: Decimal = ZERO,
        slice_usd: Decimal | None = None,
        symbol_reserved_usd: Decimal | None = None,
        paired_hedge_buffer: bool = False,
        other_inflight_imr_usd: Decimal | None = None,
        other_inflight_mmr_usd: Decimal | None = None,
        other_inflight_cash_usd: Decimal = ZERO,
        other_inflight_fees_usd: Decimal = ZERO,
        actual_batch_usd: Decimal | None = None,
    ):
        del symbol_reserved_usd
        f, p = self.f, self.p
        if f.equity <= 0:
            raise ValueError("账户有效权益必须为正")

        has_marginal = other_inflight_imr_usd is not None or other_inflight_mmr_usd is not None
        if has_marginal:
            res_imr = max(ZERO, other_inflight_imr_usd or ZERO)
            res_mmr = max(ZERO, other_inflight_mmr_usd or ZERO)
            res_cash = max(ZERO, other_inflight_cash_usd)
            res_fees = max(ZERO, other_inflight_fees_usd)
        elif other_reserved_usd > ZERO:
            base_proj = self.project(ZERO)
            res_proj = self.project(other_reserved_usd)
            res_imr = max(ZERO, res_proj.initial - base_proj.initial)
            res_mmr = max(ZERO, res_proj.maintenance - base_proj.maintenance)
            res_cash = other_reserved_usd if self.sign > ZERO else ZERO
            res_fees = max(ZERO, res_proj.fees)
        else:
            res_imr = res_mmr = res_cash = res_fees = ZERO

        has_other_inflight = (
            res_imr > ZERO or res_mmr > ZERO or res_cash > ZERO or res_fees > ZERO
        )
        if has_other_inflight:
            adj_frame = with_inflight_reservations(
                f, imr_usd=res_imr, mmr_usd=res_mmr, cash_usd=res_cash, fees_usd=res_fees
            )
            eff_ev = Evaluator(adj_frame, self.symbol, self.direction, p)
        else:
            adj_frame = f
            eff_ev = self

        eff_f = eff_ev.f
        reasons = list(eff_f.issues)
        level = p.level(eff_f.mm) if eff_f.mm is not None else "normal"
        snapshot_age_ms = now_ms - eff_f.ts_ms
        if snapshot_age_ms > 20_000:
            reasons.append(
                f"风控快照已过期（最旧数据距今 {snapshot_age_ms} 毫秒，上限 20000 毫秒），等待重新采样"
            )
        elif snapshot_age_ms < 0:
            reasons.append(
                f"风控快照时间领先本机 {-snapshot_age_ms} 毫秒，请检查交易所校时"
            )
        if eff_f.equity <= 0 or (eff_f.mm is None and eff_f.mmr > 0):
            reasons.append("有效权益或官方 MM 缺失")
        if eff_f.mm is not None and eff_f.mm < p.post_open:
            reasons.append(
                f"实时 MM {eff_f.mm * HUNDRED:.1f}% 低于开仓底线 {p.post_open * HUNDRED:.0f}%"
            )
        if p.max_imr_pct < HUNDRED and eff_f.imr * HUNDRED >= p.max_imr_pct * eff_f.equity:
            reasons.append("IMR 达到占用上限")

        limits, details = eff_ev._compute_limits_with_details(
            slice_usd=slice_usd, paired_hedge_buffer=paired_hedge_buffer
        )
        total_keys = ("MM", "available", "exchange", "IMR", "concentration", "stress")
        total_valid = {k: limits[k] for k in total_keys if limits.get(k) is not None}
        sorted_limits = sorted(total_valid.items(), key=lambda kv: (kv[1], kv[0]))
        bottleneck = min(reversed(total_valid), key=total_valid.get)
        limiting_constraint = bottleneck
        capacity = max(ZERO, total_valid[bottleneck])
        if level == "cautious":
            capacity *= p.cautious_pct / HUNDRED
        capacity = ZERO if reasons else capacity.quantize(CENT, rounding=ROUND_DOWN)
        if eff_f.step_usd:
            capacity = truncate_to_step(capacity, eff_f.step_usd)

        unreserved_capacity = capacity
        if has_other_inflight:
            unres_limits, _ = self._compute_limits_with_details(
                slice_usd=slice_usd, paired_hedge_buffer=paired_hedge_buffer
            )
            unres_valid = {k: unres_limits[k] for k in total_keys if unres_limits.get(k) is not None}
            unreserved_capacity = max(ZERO, min(unres_valid.values()))
            if eff_f.step_usd:
                unreserved_capacity = truncate_to_step(unreserved_capacity, eff_f.step_usd)

        minimum = eff_f.minimum_usd
        if capacity < minimum:
            if 0 < capacity < minimum:
                reasons.append("剩余额度不足以满足双腿最小委托数量")
            if has_other_inflight and unreserved_capacity >= minimum:
                bottleneck = "reserved"
            elif ZERO < capacity < minimum:
                bottleneck = "exchange"
            capacity = ZERO

        if actual_batch_usd is not None and actual_batch_usd > ZERO:
            batch_safe, worst_batch_mm = eff_ev.check_single_batch_liquidation_safety(
                actual_batch_usd, D("1.5")
            )
            if not batch_safe:
                reasons.append(
                    f"单批成交瞬时 5% 反向冲击预计 MM={worst_batch_mm * HUNDRED:.1f}% < 150%，禁止发出本批"
                )
                capacity = ZERO
                bottleneck = "single_batch_liquidation"

        before_stress = eff_ev.stress(ZERO, SCENARIOS)
        if p.stress_hard_gate and limits.get("stress") == ZERO:
            failing = [
                (s["mm"], name, s)
                for name, s in before_stress.items()
                if s["mm"] is not None
                and s["mm"] < (p.scenario_floor(name) if name in p.enforced else p.reduce)
            ]
            if failing:
                ratio, name, state = min(failing, key=lambda item: item[0])
                reasons.append(
                    f"现仓压力 MM {ratio * HUNDRED:.1f}%（{state['scope']}，价格冲击 {state['move'] * HUNDRED:+.0f}%），低于安全线"
                )
            else:
                reasons.append("新增仓位未通过组合压力测试")

        if capacity == 0 and not reasons:
            if bottleneck == "reserved":
                reasons.append(
                    f"其他在途批次占用保证金 (IMR+{res_imr:.2f}U / MMR+{res_mmr:.2f}U)，"
                    f"{limiting_constraint} 剩余容量不足双腿最小委托数量，等待对账或额度释放"
                )
            else:
                reasons.append(f"{bottleneck} 约束下可新增规模为零")

        immediate_batch_cap = min(
            [
                v
                for v in (
                    capacity,
                    limits.get("borrow"),
                    limits.get("depth"),
                    eff_f.order_size_cap_usd,
                )
                if v is not None
            ],
            default=capacity,
        )
        if eff_f.step_usd:
            immediate_batch_cap = truncate_to_step(immediate_batch_cap, eff_f.step_usd)

        origin_map = {
            "MM": ("internal", f"开仓底线 (MM >= {p.post_open * HUNDRED:.0f}%)"),
            "stress": ("internal", "系统风控 (极端压力测试)"),
            "IMR": ("internal", "系统风控 (IMR 上限)"),
            "available": ("exchange", "物理可用保证金 (availEq)"),
            "exchange": ("exchange", "交易所梯度上限"),
            "borrow": ("exchange", "交易所借币池瞬时余量"),
            "concentration": ("internal", "系统风控 (组合分散)"),
            "depth": ("mixed", "盘口深度"),
            "reserved": ("internal", "在途批次预占"),
            "single_batch_liquidation": ("internal", "单批瞬时强平保护"),
        }
        limit_origin, limit_origin_label = origin_map.get(bottleneck, ("internal", "系统风控"))
        secondary_bottlenecks = [
            dict(key=k, usd=v, origin=origin_map.get(k, ("internal", ""))[0])
            for k, v in sorted_limits
            if k != bottleneck
        ]
        required_usd = max(amount, slice_usd or ZERO)
        remediation = eff_ev._build_remediation(bottleneck, limits, details, required_usd)

        capacity_breakdown = [
            dict(
                key="mm_floor_capacity",
                label=f"MM {p.post_open * HUNDRED:.0f}% 底线允许最大新增规模",
                origin="internal",
                origin_label=f"唯一开仓红线 (MM >= {p.post_open * HUNDRED:.0f}%)",
                usd=limits["MM"],
                mm_theoretical_usdt=details["mm_theoretical_usdt"],
                mm_post_open_usdt=details["mm_post_open_usdt"],
                mm_stress_standard_usdt=details["mm_stress_standard_usdt"],
                mm_stress_extreme_usdt=details["mm_stress_extreme_usdt"],
                mm_stress_usdt=details["mm_stress_usdt"],
            ),
            dict(
                key="avail_margin",
                label="梯度对齐后物理可用保证金允许规模",
                origin="exchange",
                origin_label="交易所可用保证金 (availEq × 99.5%)",
                usd=limits["available"],
                avail_raw_exchange_usdt=details["avail_raw_exchange_usdt"],
            ),
            dict(
                key="published_tier_cap",
                label="交易所最高公开梯度总上限",
                origin="exchange",
                origin_label="交易所最高公开梯度",
                usd=details["published_tier_cap_usdt"],
                current_tier_cap_usdt=details["tier_cap_usdt"],
                tier_cap_usdt=details["tier_cap_usdt"],
                order_size_cap_usd=eff_f.order_size_cap_usd,
                avail_raw_exchange_usdt=details["avail_raw_exchange_usdt"],
            ),
            dict(
                key="immediate_batch_liquidity",
                label="当前单批盘口/借币池即时可吃规模",
                origin="mixed",
                origin_label="单批瞬时流动性（仅决定切片，不拒总目标）",
                usd=immediate_batch_cap,
                borrow_quota_usd=limits["borrow"],
                depth_usd=limits["depth"],
                order_size_cap_usd=eff_f.order_size_cap_usd,
                executable_usdt=capacity,
                other_reserved_usd=other_reserved_usd,
            ),
        ]

        before = eff_ev.project(ZERO)
        after = eff_ev.project(amount)
        values = eff_ev.paired_values()
        paired = sum(values.values(), ZERO)
        change = amount * eff_ev.sign / eff_ev.target.px
        spot, perp = eff_ev.target.spot + change, eff_ev.target.perp - change
        projected_paired = (
            paired
            - values[self.symbol]
            + (min(abs(spot), abs(perp)) * eff_ev.target.px if spot * perp < 0 else ZERO)
        )
        forecast_stress = eff_ev.stress(amount, SCENARIOS)
        stress_alerts = []
        for name, result in forecast_stress.items():
            floor = p.scenario_floor(name) if name in p.enforced else p.reduce
            if result["equity"] <= ZERO or (result["mm"] is not None and result["mm"] < floor):
                stress_alerts.append(dict(
                    scenario=name, mm=result["mm"], floor=floor, scope=result["scope"],
                    move=result["move"], equity=result["equity"],
                ))
        return dict(
            max_open=capacity,
            minimum_open=minimum,
            immediate_batch_cap_usd=immediate_batch_cap,
            complete_pairs=int(capacity / 1000),
            constraints=limits,
            capacity_breakdown=capacity_breakdown,
            account_bound=eff_ev.account_capacity_bound(),
            static_reference=static_reference(
                eff_f.equity,
                eff_f.imr,
                eff_f.available,
                eff_f.mm,
                before.gross,
                eff_ev.target.perp_lever,
                eff_ev.target.spot_lever,
                p,
            ),
            set_leverage={"perp": eff_ev.target.perp_lever, "spot": eff_ev.target.spot_lever},
            current_delta=before.delta,
            gross_leverage=before.gross / eff_f.equity,
            paired_leverage=paired / eff_f.equity,
            net_delta_leverage=abs(before.delta) / eff_f.equity,
            projected_initial=after.initial,
            current_standard_stress_mm=before_stress["standard"]["mm"],
            projected_paired_leverage=projected_paired / after.equity if after.equity > 0 else None,
            projected_net_delta_leverage=abs(after.delta) / after.equity if after.equity > 0 else None,
            reasons=reasons,
            bottleneck=bottleneck,
            primary_bottleneck=bottleneck,
            secondary_bottlenecks=secondary_bottlenecks,
            limit_origin=limit_origin,
            limit_origin_label=limit_origin_label,
            actionable_remediation=remediation,
            exchange_tier_limits=eff_ev.leverage_tier_diagnostics(required_usd),
            other_reserved_usd=other_reserved_usd,
            other_inflight_imr_usd=res_imr,
            other_inflight_mmr_usd=res_mmr,
            borrow_limit_source=eff_f.borrow_limit_source,
            borrow_surplus_usd=eff_f.borrow_surplus_usd,
            level=level,
            current_mm=eff_f.mm,
            equity=eff_f.equity,
            available=eff_f.available,
            imr_pct=eff_f.imr * HUNDRED / eff_f.equity,
            current_initial=eff_f.imr,
            reserve=eff_f.equity * p.reserve_pct / HUNDRED,
            opening_margin_budget=eff_ev.opening_margin_budget(
                amount, slice_usd=slice_usd, paired_hedge_buffer=paired_hedge_buffer
            ),
            projected_mm=after.mm,
            projected_imr_pct=after.initial * HUNDRED / after.equity if after.equity > 0 else None,
            projected_delta=after.delta,
            projected_gross_leverage=after.gross / after.equity if after.equity > 0 else None,
            stress=forecast_stress,
            stress_hard_gate=p.stress_hard_gate,
            stress_reference_capacity_usd=details["mm_stress_usdt"],
            stress_alerts=stress_alerts,
            ts_ms=eff_f.ts_ms,
        )

    def fast_admit_burst(
        self,
        cumulative_usd: Decimal,
        live_unhedged_plus_batch_usd: Decimal,
        now_ms_val: int,
        *,
        other_inflight_imr_usd: Decimal = ZERO,
        other_inflight_mmr_usd: Decimal = ZERO,
        other_inflight_cash_usd: Decimal = ZERO,
        other_inflight_fees_usd: Decimal = ZERO,
    ) -> dict[str, Any]:
        """O(1) pure-memory burst check: avoids binary searches, stress scenarios, and threads."""
        f, p, c = self.f, self.p, self.target
        if (
            p.stress_hard_gate
            or p.concentration_pct < HUNDRED
            or p.single_coin_equity_mult is not None
            or p.single_coin_mm_budget_pct is not None
            or p.coin_cap is not None
            or p.coin_mm_cap is not None
            or p.coin_stress_loss_cap is not None
            or p.max_coins is not None
            or p.cautious_pct < HUNDRED
        ):
            return {"ok": False, "reason_code": "policy_slow_path"}

        res_imr = max(ZERO, other_inflight_imr_usd)
        res_mmr = max(ZERO, other_inflight_mmr_usd)
        res_cash = max(ZERO, other_inflight_cash_usd)
        res_fees = max(ZERO, other_inflight_fees_usd)
        if res_imr > ZERO or res_mmr > ZERO or res_cash > ZERO or res_fees > ZERO:
            eff_f = with_inflight_reservations(
                f,
                imr_usd=res_imr,
                mmr_usd=res_mmr,
                cash_usd=res_cash,
                fees_usd=res_fees,
            )
            eff_ev = Evaluator(eff_f, self.symbol, self.direction, p)
        else:
            eff_f = f
            eff_ev = self

        snapshot_age_ms = now_ms_val - eff_f.ts_ms
        if not 0 <= snapshot_age_ms <= 20000:
            return {"ok": False, "reason_code": "stale_frame"}
        if eff_f.issues:
            return {"ok": False, "reason_code": "frame_issues"}
        if eff_f.equity <= ZERO or (eff_f.mm is None and eff_f.mmr > ZERO):
            return {"ok": False, "reason_code": "invalid_equity"}
        if eff_f.mm is not None and eff_f.mm < p.post_open:
            return {"ok": False, "reason_code": "mm_below_floor"}
        if p.max_imr_pct < HUNDRED and eff_f.imr * HUNDRED >= p.max_imr_pct * eff_f.equity:
            return {"ok": False, "reason_code": "imr_cap"}
        if self.sign * c.spot < ZERO or self.sign * c.perp > ZERO:
            return {"ok": False, "reason_code": "opposite_side_block"}

        published_tier_cap = max(ZERO, (c.perp_tiers[-1].end - abs(c.perp)) * c.px)
        if self.sign < 0:
            published_tier_cap = min(
                published_tier_cap,
                max(ZERO, (c.margin_tiers[-1].end - c.debt) * c.px),
            )
            if eff_f.borrow_surplus_usd is not None:
                published_tier_cap = min(published_tier_cap, max(ZERO, eff_f.borrow_surplus_usd))

        current_tier_cap = published_tier_cap
        if (
            c.perp_lever > c.perp_tiers[0].max_leverage
            or (self.sign < 0 and c.spot_lever > c.margin_tiers[0].max_leverage)
        ):
            current_tier_cap = ZERO
        else:
            perp_end = max(t.end for t in c.perp_tiers if t.max_leverage >= c.perp_lever)
            current_tier_cap = min(current_tier_cap, max(ZERO, perp_end - abs(c.perp)) * c.px)
            if self.sign < 0:
                loan_end = max(t.end for t in c.margin_tiers if t.max_leverage >= c.spot_lever)
                current_tier_cap = min(current_tier_cap, max(ZERO, loan_end - c.debt) * c.px)

        if cumulative_usd > current_tier_cap or (
            eff_f.order_size_cap_usd is None and cumulative_usd > eff_f.exchange_cap
        ):
            return {
                "ok": False,
                "reason_code": "tier_cap",
                "tier_cap_usd": current_tier_cap,
                "published_tier_cap_usd": published_tier_cap,
            }

        try:
            after = eff_ev.project(cumulative_usd)
        except ValueError:
            return {
                "ok": False,
                "reason_code": "tier_cap",
                "tier_cap_usd": current_tier_cap,
                "published_tier_cap_usd": published_tier_cap,
            }

        if after.equity <= ZERO or (after.mm is not None and after.mm < p.post_open):
            return {"ok": False, "reason_code": "mm_floor"}
        if p.max_imr_pct < HUNDRED and after.initial * HUNDRED >= p.max_imr_pct * after.equity:
            return {"ok": False, "reason_code": "imr_cap"}

        delta_imr = max(ZERO, after.initial - eff_f.imr)
        delta_mmr = max(ZERO, after.maintenance - eff_f.mmr)
        cumulative_fees = max(ZERO, after.fees)
        cash_cost = cumulative_usd if self.sign > ZERO else ZERO
        base_reserve = max(ZERO, eff_f.equity * p.reserve_pct / HUNDRED)
        required_usd = delta_imr + cash_cost + cumulative_fees + base_reserve
        effective_available = max(ZERO, eff_f.available * D("0.995"))
        if required_usd > effective_available or cash_cost > eff_f.free_cash:
            return {"ok": False, "reason_code": "available"}

        single_batch_ok, worst_batch_mm = eff_ev.check_single_batch_liquidation_safety(
            live_unhedged_plus_batch_usd, D("1.5")
        )
        if not single_batch_ok:
            return {"ok": False, "reason_code": "single_batch_liquidation"}

        return {
            "ok": True,
            "projected_mm": after.mm,
            "cumulative_imr_usd": delta_imr,
            "cumulative_mmr_usd": delta_mmr,
            "cumulative_fees_usd": cumulative_fees,
            "tier_cap_usd": current_tier_cap,
            "published_tier_cap_usd": published_tier_cap,
            "single_batch_worst_mm": worst_batch_mm,
        }
