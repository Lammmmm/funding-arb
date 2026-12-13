"""Account-level policy and OKX cross-currency projections. Monetary inputs are Decimal."""

from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_DOWN, Decimal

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
    normal: Decimal = D("4")
    post_open: Decimal = D("3.4")
    reduce: Decimal = Field(default=D("3"), ge=3)
    emergency: Decimal = Field(default=D("2"), gt=0)
    recovery: Decimal = D("4")
    max_imr_pct: Decimal = Field(default=D("92"), gt=0, le=100)
    reserve_pct: Decimal = Field(default=D("8"), ge=0, lt=100)
    stress_hard_gate: bool = True
    stress_floor: Decimal = Field(default=D("3"), ge=3)
    extreme_stress_floor: Decimal = Field(default=D("3"), ge=D("1.2"), le=D("10"))
    concentration_pct: Decimal = Field(default=D("35"), gt=0, le=100)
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
        if not self.emergency < self.reduce < self.post_open <= self.normal <= self.recovery:
            raise ValueError("Require emergency < reduce < post_open <= normal <= recovery")
        if "standard" not in self.enforced or set(self.enforced) - SCENARIOS.keys():
            raise ValueError("Standard stress is mandatory; unknown scenario")
        return self

    def scenario_floor(self, scenario_name: str) -> Decimal:
        """Return the minimum allowed MM ratio for a given stress scenario."""
        if scenario_name in _EXTREME_SCENARIOS:
            return max(self.reduce, self.extreme_stress_floor)
        return self.stress_floor

    def level(self, mm: Decimal) -> str:
        for floor, label in (
            (self.normal, "normal"),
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
        normal=D("6"),
        post_open=D("4.5"),
        reduce=D("3.5"),
        emergency=D("2.5"),
        recovery=D("6"),
        max_imr_pct=D("80"),
        reserve_pct=D("15"),
        stress_floor=D("3.5"),
        extreme_stress_floor=D("3.5"),
        concentration_pct=D("30"),
        cautious_pct=D("75"),
        single_coin_equity_mult=D("1.0"),
        single_coin_mm_budget_pct=D("35"),
        bootstrap_notional_mult=D("2.0"),
        enforced=("standard", "medium", "extreme_up"),
    ),
    "aggressive": RiskPolicy(
        normal=D("3.5"),
        post_open=D("3.2"),
        reduce=D("3"),
        emergency=D("2"),
        recovery=D("3.5"),
        max_imr_pct=D("94"),
        reserve_pct=D("6"),
        stress_floor=D("3"),
        extreme_stress_floor=D("3"),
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
    raise ValueError("position exceeds published tiers")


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
        f, c, p = self.f, self.target, self.p
        projected = self.project(amount)
        initial = max(ZERO, projected.initial - f.imr)
        cash = amount if self.sign > ZERO else ZERO
        base_reserve = max(ZERO, f.equity * p.reserve_pct / HUNDRED)
        included = hedge_total = extra = ZERO
        if slice_usd is not None and slice_usd > ZERO and amount > ZERO:
            part = min(amount, slice_usd)
            if paired_hedge_buffer:
                before = tier_at(c.perp_tiers, abs(c.perp))
                next_perp = c.perp - self.sign * part / c.px
                after = tier_at(c.perp_tiers, abs(next_perp))
                old_im = abs(c.perp) * c.mark * max(before.im, ONE / c.perp_lever)
                new_im = abs(next_perp) * c.mark * max(after.im, ONE / c.perp_lever)
                included = max(ZERO, new_im - old_im)
                hedge_total = included * D("1.5")
                extra = hedge_total - included
            else:
                tier = tier_at(c.perp_tiers, abs(c.perp) + part / c.px)
                extra = hedge_total = part * max(tier.im, ONE / c.perp_lever) * D("1.5")
        reserve = max(base_reserve, extra)
        return dict(
            paired_initial_usd=initial,
            fees_usd=projected.fees,
            cash_usd=cash,
            hedge_initial_already_included_usd=included,
            hedge_total_buffer_usd=hedge_total,
            additional_hedge_buffer_usd=extra,
            base_reserve_usd=base_reserve,
            effective_reserve_usd=reserve,
            required_usd=initial + cash + projected.fees + reserve,
            available_usd=f.available,
        )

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
                return needed <= f.available and cash_cost <= f.free_cash
            if kind == "available":
                budget = self.opening_margin_budget(
                    x, slice_usd=slice_usd, paired_hedge_buffer=paired_hedge_buffer
                )
                return budget['required_usd'] <= f.available and budget['cash_usd'] <= f.free_cash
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
            if kind == "single_leg":
                for leg in ("spot", "perp"):
                    for shock in (D("-.05"), D(".05")):
                        first = self.project(x, shock, D(".015"), self.symbol, first_leg=leg)
                        if first.equity <= 0 or (first.mm is not None and first.mm < p.reduce):
                            return False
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

        limits = {k: bound(k) for k in ("MM", "IMR", "available", "stress", "single_leg")}
        stress_reference_capacity = limits["stress"]
        if not p.stress_hard_gate:
            limits["stress"] = None  # Still evaluated and reported; no portfolio-stress admission cap.
        limits["concentration"] = bound("concentration") if single_coin_cap_active else None
        mm_reduce = bound("MM_reduce")
        avail_raw = bound("available_raw")
        stress_standard = bound("stress_standard")
        stress_extreme = bound("stress_extreme")

        tier_cap = cap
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

        limits.update(
            borrow=f.borrow_cap if sign < 0 else None,
            depth=f.book_cap,
            exchange=min(f.exchange_cap, tier_cap),
        )
        details = dict(
            mm_theoretical_usdt=mm_reduce,
            mm_post_open_usdt=limits["MM"],
            mm_stress_standard_usdt=stress_standard,
            mm_stress_extreme_usdt=stress_extreme,
            mm_stress_usdt=stress_reference_capacity,
            avail_raw_exchange_usdt=avail_raw,
            tier_cap_usdt=tier_cap,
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
                rec_perp = min(int(p_tier.max_leverage), 10)
                if coin_item.perp_lever < rec_perp and (abs(coin_item.perp) > 0 or coin_item.symbol == self.symbol):
                    leverage_candidates.append(
                        f"{coin_item.symbol} 永续 {coin_item.perp_lever}x->{rec_perp}x"
                    )
            except ValueError:
                pass
            if coin_item.debt > 0 or (coin_item.symbol == self.symbol and self.sign < 0):
                try:
                    m_idx, m_tier = next(
                        (idx, t)
                        for idx, t in enumerate(coin_item.margin_tiers, start=1)
                        if coin_item.debt <= t.end
                    )
                    max_m = int(m_tier.max_leverage)
                    if m_idx > 1 and max_m > 1 and (m_tier.max_leverage - max_m) < D("0.5"):
                        rec_spot = max_m - 1
                    else:
                        rec_spot = min(max_m, 10)
                    rec_spot = min(rec_spot, 10, int(coin_item.market_borrow_lever or m_tier.max_leverage))
                    if coin_item.spot_lever < rec_spot:
                        leverage_candidates.append(
                            f"{coin_item.symbol} 借币 {coin_item.spot_lever}x->{rec_spot}x"
                        )
                except (ValueError, StopIteration):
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
    ):
        f, p = self.f, self.p
        reasons = list(f.issues)
        level = p.level(f.mm) if f.mm is not None else "normal"
        snapshot_age_ms = now_ms - f.ts_ms
        if snapshot_age_ms > 20_000:
            reasons.append(
                f"风控快照已过期（最旧数据距今 {snapshot_age_ms} 毫秒，上限 20000 毫秒），等待重新采样"
            )
        elif snapshot_age_ms < 0:
            reasons.append(
                f"风控快照时间领先本机 {-snapshot_age_ms} 毫秒，请检查交易所校时"
            )
        if f.equity <= 0 or f.mm is None and f.mmr > 0:
            reasons.append("有效权益或官方 MM 缺失")
        if f.mm is not None and f.mm < p.post_open:
            reasons.append("实时 MM 低于开仓线")
        if f.imr * HUNDRED >= p.max_imr_pct * f.equity:
            reasons.append("IMR 达到占用上限")
        if f.equity <= 0:
            raise ValueError("账户有效权益必须为正")
        limits, details = self._compute_limits_with_details(
            slice_usd=slice_usd, paired_hedge_buffer=paired_hedge_buffer
        )
        valid = {k: v for k, v in limits.items() if v is not None}
        sorted_limits = sorted(valid.items(), key=lambda kv: (kv[1], kv[0]))
        # Margin and portfolio risk share an account. An unrelated symbol does
        # not consume this symbol's order-size limit, depth or loan quota.
        # None retains the historical conservative deduction for every limit.
        local_limits = {"borrow", "depth", "exchange", "concentration"}
        reserved = {
            k: max(ZERO, symbol_reserved_usd)
            if symbol_reserved_usd is not None and k in local_limits
            else max(ZERO, other_reserved_usd)
            for k in valid
        }
        remaining_limits = {k: v - reserved[k] for k, v in valid.items()}
        bottleneck = min(reversed(valid), key=remaining_limits.get)
        limiting_constraint = bottleneck
        capacity = max(ZERO, remaining_limits[bottleneck])
        if level == "cautious":
            capacity *= p.cautious_pct / HUNDRED
        capacity = ZERO if reasons else capacity.quantize(CENT, rounding=ROUND_DOWN)
        if f.step_usd:
            capacity = truncate_to_step(capacity, f.step_usd)
        minimum = f.minimum_usd
        if capacity < minimum:
            if 0 < capacity < minimum:
                reasons.append("剩余额度不足以满足双腿最小委托数量")
            if valid[bottleneck] >= minimum and reserved[bottleneck] > ZERO:
                bottleneck = "reserved"
            elif ZERO < capacity < minimum:
                bottleneck = "exchange"
            capacity = ZERO
        before_stress = self.stress(ZERO, SCENARIOS)
        if limits["stress"] == ZERO:
            failing = [(s["mm"], name, s) for name, s in before_stress.items()
                       if s["mm"] is not None and s["mm"] < (p.scenario_floor(name) if name in p.enforced else p.reduce)]
            if failing:
                ratio, name, state = min(failing, key=lambda item: item[0])
                reasons.append(f"现仓压力 MM {ratio*HUNDRED:.1f}%（{state['scope']}，价格冲击 {state['move']*HUNDRED:+.0f}%），低于安全线")
            else:
                reasons.append("新增仓位未通过组合压力测试")
        if limits["single_leg"] == ZERO:
            reasons.append("单腿先成交压力测试未达到减仓安全线")
        if capacity == 0 and not reasons:
            if bottleneck == "reserved":
                reasons.append(
                    f"在途任务预占 {reserved[limiting_constraint]:.2f} USD，"
                    f"{limiting_constraint} 约束容量 {valid[limiting_constraint]:.2f} USD，"
                    "扣除预占后不足双腿最小委托数量，等待对账或额度恢复"
                )
            else:
                reasons.append(f"{bottleneck} 约束下可新增规模为零")

        origin_map = {
            "MM": ("internal", "系统风控 (核心安全线)"),
            "stress": ("internal", "系统风控 (极端压力测试)"),
            "IMR": ("internal", "系统风控 (对冲缓冲)"),
            "available": ("mixed", "交易所强制 + 系统缓冲"),
            "exchange": ("exchange", "交易所强制"),
            "borrow": ("exchange", "交易所强制 (借币池/保证金)"),
            "concentration": ("internal", "系统风控 (组合分散)"),
            "depth": ("mixed", "盘口深度"),
            "reserved": ("internal", "在途任务预占"),
            "single_leg": ("internal", "单腿成交压力"),
        }
        limit_origin, limit_origin_label = origin_map.get(bottleneck, ("internal", "系统风控"))
        secondary_bottlenecks = [
            dict(key=k, usd=v, origin=origin_map.get(k, ("internal", ""))[0])
            for k, v in sorted_limits
            if k != bottleneck
        ]
        required_usd = max(amount, slice_usd or ZERO)
        remediation = self._build_remediation(bottleneck, limits, details, required_usd)

        capacity_breakdown = [
            dict(
                key="mm_capacity",
                label="MM 约束理论最大容量",
                origin="internal",
                origin_label="系统风控 (核心安全线)",
                usd=details["mm_theoretical_usdt"],
                mm_theoretical_usdt=details["mm_theoretical_usdt"],
                mm_post_open_usdt=details["mm_post_open_usdt"],
                mm_stress_standard_usdt=details["mm_stress_standard_usdt"],
                mm_stress_extreme_usdt=details["mm_stress_extreme_usdt"],
                mm_stress_usdt=details["mm_stress_usdt"],
            ),
            dict(
                key="imr_cap",
                label="IMR 上限约束最大容量",
                origin="internal",
                origin_label="系统风控 (对冲缓冲)",
                usd=limits["IMR"],
            ),
            dict(
                key="avail_margin",
                label="可用保证金约束最大容量",
                origin="mixed",
                origin_label="交易所强制 + 系统缓冲",
                usd=limits["available"],
                avail_raw_exchange_usdt=details["avail_raw_exchange_usdt"],
            ),
            dict(
                key="exchange_allowed",
                label="交易所允许最大容量",
                origin="exchange",
                origin_label="交易所强制",
                usd=limits["exchange"],
                tier_cap_usdt=details["tier_cap_usdt"],
                order_size_cap_usd=f.order_size_cap_usd,
                avail_raw_exchange_usdt=details["avail_raw_exchange_usdt"],
            ),
            dict(
                key="borrow_quota",
                label="实际可借币额度",
                origin="exchange",
                origin_label="交易所强制 (借币池/保证金)",
                usd=limits["borrow"],
                borrow_limit_source=f.borrow_limit_source,
                borrow_surplus_usd=f.borrow_surplus_usd,
            ),
            dict(
                key="concentration",
                label="集中度约束容量",
                origin="internal",
                origin_label="系统风控 (组合分散)",
                usd=limits["concentration"],
                in_bootstrap=details["in_bootstrap"],
                abs_notional_room_usd=details["abs_notional_room_usd"],
                single_coin_mm_budget_usd=details["single_coin_mm_budget_usd"],
            ),
            dict(
                key="depth_executable",
                label="盘口深度与最终实际可执行容量",
                origin="mixed",
                origin_label="综合可执行结果",
                usd=limits["depth"],
                executable_usdt=capacity,
                other_reserved_usd=other_reserved_usd,
            ),
        ]

        before = self.project(ZERO)
        after = self.project(amount)
        values = self.paired_values()
        paired = sum(values.values(), ZERO)
        change = amount * self.sign / self.target.px
        spot, perp = self.target.spot + change, self.target.perp - change
        projected_paired = (
            paired
            - values[self.symbol]
            + (min(abs(spot), abs(perp)) * self.target.px if spot * perp < 0 else ZERO)
        )
        forecast_stress = self.stress(amount, SCENARIOS)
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
            complete_pairs=int(capacity / 1000),
            constraints=limits,
            capacity_breakdown=capacity_breakdown,
            account_bound=self.account_capacity_bound(),
            static_reference=static_reference(
                f.equity,
                f.imr,
                f.available,
                f.mm,
                before.gross,
                self.target.perp_lever,
                self.target.spot_lever,
                p,
            ),
            set_leverage={"perp": self.target.perp_lever, "spot": self.target.spot_lever},
            current_delta=before.delta,
            gross_leverage=before.gross / f.equity,
            paired_leverage=paired / f.equity,
            net_delta_leverage=abs(before.delta) / f.equity,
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
            exchange_tier_limits=self.leverage_tier_diagnostics(required_usd),
            other_reserved_usd=other_reserved_usd,
            borrow_limit_source=f.borrow_limit_source,
            borrow_surplus_usd=f.borrow_surplus_usd,
            level=level,
            current_mm=f.mm,
            equity=f.equity,
            available=f.available,
            imr_pct=f.imr * HUNDRED / f.equity,
            current_initial=f.imr,
            reserve=f.equity * p.reserve_pct / HUNDRED,
            opening_margin_budget=self.opening_margin_budget(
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
            ts_ms=f.ts_ms,
        )
