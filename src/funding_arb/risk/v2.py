"""Account-level policy and OKX cross-currency projections. Monetary inputs are Decimal."""

from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal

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


class RiskPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    normal: Decimal = D("5")
    post_open: Decimal = D("4")
    reduce: Decimal = Field(default=D("3"), ge=3)
    emergency: Decimal = Field(default=D("2"), gt=0)
    recovery: Decimal = D("5")
    max_imr_pct: Decimal = Field(default=D("85"), gt=0, le=100)
    reserve_pct: Decimal = Field(default=D("5"), ge=0, lt=100)
    stress_floor: Decimal = Field(default=D("3"), ge=3)
    concentration_pct: Decimal = Field(default=D("35"), gt=0, le=100)
    cautious_pct: Decimal = Field(default=D("50"), gt=0, le=100)
    coin_cap: Decimal | None = Field(default=None, gt=0)
    coin_mm_cap: Decimal | None = Field(default=None, gt=0)
    coin_stress_loss_cap: Decimal | None = Field(default=None, gt=0)
    max_coins: int | None = Field(default=None, ge=1)
    enforced: tuple[str, ...] = ("standard",)

    @model_validator(mode="after")
    def check_thresholds(self):
        if not self.emergency < self.reduce < self.post_open <= self.normal <= self.recovery:
            raise ValueError("Require emergency < reduce < post_open <= normal <= recovery")
        if "standard" not in self.enforced or set(self.enforced) - SCENARIOS.keys():
            raise ValueError("Standard stress is mandatory; unknown scenario")
        return self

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
        normal=8,
        post_open=6,
        reduce=4,
        emergency="2.5",
        recovery=8,
        max_imr_pct=75,
        reserve_pct=10,
        stress_floor=4,
        concentration_pct=25,
    ),
    "aggressive": RiskPolicy(
        normal=4, post_open="3.5", recovery=4, max_imr_pct=90, reserve_pct=3, concentration_pct=50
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

    def project(self, amount: Decimal, move=ZERO, basis=ZERO, only=None) -> Projection:
        f = self.f
        eq, mmr, imr = f.equity, f.mmr, f.imr
        liq = max(ZERO, f.equity / f.mm - f.mmr) if f.mm else ZERO
        delta = gross = fees = ZERO
        assets = debt_value = pnl = basis_pnl = ZERO
        for c in f.coins:
            change = amount * self.sign / c.px if c.symbol == self.symbol else ZERO
            spot, perp = c.spot + change, c.perp - change
            debt = max(ZERO, c.debt + max(-spot, ZERO) - max(-c.spot, ZERO))
            price, mark = c.px, c.mark
            if only is None or only == c.symbol:
                price *= ONE + move
                mark *= (ONE + move) * (ONE - basis if perp >= 0 else ONE + basis)
            assets += max(ZERO, spot + debt) * price
            debt_value += debt * price
            pnl += perp * (mark - c.mark)
            if only is None or only == c.symbol:
                basis_pnl += perp * (mark - c.mark * (ONE + move))
            old_mm, old_im, old_fee = c.margins(c.debt, c.perp, c.px, c.mark)
            new_mm, new_im, new_fee = c.margins(debt, perp, price, mark)
            fees += abs(change) * (c.px + c.mark) * c.fee
            eq += (
                c.discounted(spot) * price
                - c.discounted(c.spot) * c.px
                - change * c.px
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
        values = self.paired_values()
        other = max((v for k, v in values.items() if k != self.symbol), default=ZERO)
        return max(ZERO, other * HUNDRED / self.p.concentration_pct - sum(values.values()))

    def account_capacity_bound(self):
        # If the number of existing pairs cannot satisfy the share cap, adding to
        # any of them still leaves at least one above the cap (pigeonhole bound).
        values = [v for v in self.paired_values().values() if v > 0]
        fraction = self.p.concentration_pct / HUNDRED
        if not values or len(values) * fraction >= ONE or not self.f.market_max_loan_lever:
            return None
        required = max(values) / fraction - sum(values)
        positive = max(ZERO, self.f.available - self.f.equity * self.p.reserve_pct / HUNDRED)
        negative = (
            max(ZERO, self.f.equity * self.p.max_imr_pct / HUNDRED - self.f.imr)
            * self.f.market_max_loan_lever
        )
        return dict(
            existing_pairs=len(values),
            minimum_new_coin_usd=required,
            positive_upper_usd=positive,
            negative_upper_usd=negative,
            market_max_loan_lever=self.f.market_max_loan_lever,
            zero_for_all=max(positive, negative) < required,
        )

    def limits(self):
        f, p, c = self.f, self.p, self.target
        sign = self.sign
        levels = self.paired_values()
        total, own = sum(levels.values(), ZERO), levels[c.symbol]
        share = p.concentration_pct / HUNDRED
        cap = max(ZERO, (c.perp_tiers[-1].end - abs(c.perp)) * c.px)
        room = max(ZERO, (share * total - own) / (ONE - share)) if share < ONE else cap
        count = sum(x > 0 for x in levels.values())
        for other in f.coins:
            if other.symbol == c.symbol:
                continue
            if p.coin_cap and levels[other.symbol] > p.coin_cap:
                room = ZERO
            if (
                p.coin_mm_cap
                and other.margins(other.debt, other.perp, other.px, other.mark)[0] > p.coin_mm_cap
            ):
                room = ZERO
            if p.coin_stress_loss_cap and any(
                f.equity - self.project(ZERO, move, D(".015"), other.symbol).equity
                > p.coin_stress_loss_cap
                for move in SCENARIOS["standard"][0]
            ):
                room = ZERO
        if p.max_coins and count + int(not own) > p.max_coins:
            room = ZERO
        if p.coin_cap:
            room = min(room, max(ZERO, p.coin_cap - own))
        if sign * c.spot < 0 or sign * c.perp > 0:
            room = ZERO  # opening against an existing opposite-side pair must be a close

        def allowed(x, kind):
            v = self.project(x)
            if kind == "MM":
                return v.equity > 0 and (v.mm is None or v.mm >= p.post_open)
            if kind == "IMR":
                return v.equity > 0 and v.initial * HUNDRED < p.max_imr_pct * v.equity
            if kind == "available":
                cash_cost = x if sign > 0 else ZERO
                needed = max(ZERO, v.initial - f.imr) + cash_cost + v.fees
                return (
                    needed <= f.available - f.equity * p.reserve_pct / HUNDRED
                    and cash_cost <= f.free_cash
                )
            if kind == "concentration":
                if x > room:
                    return False
                qty = sign * x / c.px
                mm, _, _ = c.margins(max(ZERO, c.debt - min(ZERO, qty)), c.perp - qty, c.px, c.mark)
                if p.coin_mm_cap and mm > p.coin_mm_cap:
                    return False
                if p.coin_stress_loss_cap:
                    return all(
                        v.equity - self.project(x, shock, D(".015"), c.symbol).equity
                        <= p.coin_stress_loss_cap
                        for shock in SCENARIOS["standard"][0]
                    )
                return True
            return all(
                r["equity"] > 0 and (r["mm"] is None or r["mm"] >= p.stress_floor)
                for r in self.stress(x, p.enforced).values()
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

        limits = {k: bound(k) for k in ("MM", "IMR", "available", "stress", "concentration")}
        if (
            self.target.perp_lever > c.perp_tiers[0].max_leverage
            or sign < 0
            and c.spot_lever > c.margin_tiers[0].max_leverage
        ):
            cap = ZERO
        else:
            perp_end = max(t.end for t in c.perp_tiers if t.max_leverage >= c.perp_lever)
            cap = min(cap, max(ZERO, perp_end - abs(c.perp)) * c.px)
            if sign < 0:
                loan_end = max(t.end for t in c.margin_tiers if t.max_leverage >= c.spot_lever)
                cap = min(cap, max(ZERO, loan_end - c.debt) * c.px)
        limits.update(
            borrow=f.borrow_cap if sign < 0 else None,
            depth=f.book_cap,
            exchange=min(f.exchange_cap, cap),
        )
        return limits

    def report(self, amount, now_ms):
        f, p = self.f, self.p
        reasons = list(f.issues)
        level = p.level(f.mm) if f.mm is not None else "normal"
        if not 0 <= now_ms - f.ts_ms <= 20_000:
            reasons.append("账户快照已过期或时间戳异常")
        if f.equity <= 0 or f.mm is None and f.mmr > 0:
            reasons.append("有效权益或官方 MM 缺失")
        if f.mm is not None and f.mm < p.post_open:
            reasons.append("实时 MM 低于开仓线")
        if f.imr * HUNDRED >= p.max_imr_pct * f.equity:
            reasons.append("IMR 达到占用上限")
        if f.equity <= 0:
            raise ValueError("账户有效权益必须为正")
        limits = self.limits()
        valid = {k: v for k, v in limits.items() if v is not None}
        bottleneck = min(reversed(valid), key=valid.get)
        capacity = valid[bottleneck]
        if level == "cautious":
            capacity *= p.cautious_pct / HUNDRED
        capacity = ZERO if reasons else capacity.quantize(CENT, rounding=ROUND_DOWN)
        if f.step_usd:
            capacity = truncate_to_step(capacity, f.step_usd)
        minimum = max(self.minimum_for_diversification(), f.minimum_usd)
        if capacity < minimum:
            if minimum == f.minimum_usd:
                reasons.append("剩余额度不足以满足双腿最小委托数量")
                bottleneck = "exchange"
            else:
                reasons.append("剩余额度不足以将已有币种稀释至集中度上限")
                bottleneck = "concentration"
            capacity = ZERO
        if capacity == 0 and not reasons:
            reasons.append(f"{bottleneck} 约束下可新增规模为零")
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
        before_stress = self.stress(ZERO, p.enforced)
        forecast_stress = self.stress(amount, SCENARIOS)
        return dict(
            max_open=capacity,
            minimum_open=minimum,
            complete_pairs=int(capacity / 1000),
            constraints=limits,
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
            current_delta=before.delta,
            gross_leverage=before.gross / f.equity,
            paired_leverage=paired / f.equity,
            projected_initial=after.initial,
            current_standard_stress_mm=before_stress["standard"]["mm"],
            projected_paired_leverage=projected_paired / after.equity if after.equity > 0 else None,
            reasons=reasons,
            bottleneck=bottleneck,
            level=level,
            current_mm=f.mm,
            equity=f.equity,
            available=f.available,
            imr_pct=f.imr * HUNDRED / f.equity,
            current_initial=f.imr,
            reserve=f.equity * p.reserve_pct / HUNDRED,
            projected_mm=after.mm,
            projected_imr_pct=after.initial * HUNDRED / after.equity if after.equity > 0 else None,
            projected_delta=after.delta,
            projected_gross_leverage=after.gross / after.equity if after.equity > 0 else None,
            stress=forecast_stress,
            ts_ms=f.ts_ms,
        )
