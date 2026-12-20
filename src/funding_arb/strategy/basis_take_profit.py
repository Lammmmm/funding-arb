"""Read-only simulation. All percentages use (perpetual - spot) / spot."""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.config.schema import QuotingConfig
from funding_arb.core.enums import ArbDirection, OrderSide
from funding_arb.core.types import InstrumentMeta, OrderBookSnapshot
from funding_arb.strategy.basis_window import BAR, HOUR, timing
from funding_arb.strategy.premium import compute_basis_pnl_usdt
from funding_arb.strategy.quoter import (
    MakerQuoter,
    close_perp_value,
    close_premium_block_reason,
    premium_book_ready,
)

D = Decimal
BUFFER_BPS = D("2")


@dataclass(frozen=True)
class Entry:
    qty: Decimal
    spot: Decimal
    perp: Decimal
    fee_per_base: Decimal


def carry_rates(pair, detail, now):
    cut, settle, _ = timing(pair, now)
    if pair.get("funding_rate") is None:
        raise ValueError("等待有效资金费率")
    negative = pair["direction"] == ArbDirection.NEGATIVE
    funding = D(pair["funding_rate"]) * (-1 if negative else 1)
    hours = (settle + BAR) // HOUR - now // HOUR if negative else 0
    borrow = D(0)
    if negative:
        apr = D(pair.get("borrow_apr_pct") or "0")
        if apr <= 0:
            if not detail["borrow_rate_confirmed"]:
                raise ValueError("借币利率未核实")
            apr = D(detail["borrow_apr_pct"])
        if apr < 0:
            raise ValueError("借币利率无效")
        borrow = apr * hours / 876000
    return dict(
        funding=funding,
        borrow=borrow,
        interest_hours=hours,
        bar_ms=cut,
        settle_ms=settle,
        horizon_ms=settle + BAR,
    )


def decision(hold, carry, change, net, favorable, noise, buffer):
    if hold > noise:
        if max(carry, change) <= 0:
            return "成本占优"
        return "套利持有" if carry >= change else "等待回归"
    if hold >= -buffer:
        return "观望"
    if net <= 0:
        return "退出观察"
    return "止盈候选" if favorable else "未到有利区间"


def exit_quote(direction, q, spot, perp, meta, now):
    """Quote the same base quantity at either end of a paper comparison."""
    if not all(premium_book_ready(book, now) for book in (spot, perp)):
        raise ValueError("等待双腿实时盘口")
    if abs(spot.ts_ms - perp.ts_ms) > 1000:
        raise ValueError("双腿盘口时间差超过一秒")
    negative = direction == ArbDirection.NEGATIVE
    side = OrderSide.BUY if negative else OrderSide.SELL
    price = MakerQuoter(QuotingConfig()).compute_maker_price(spot, side, meta)
    if min(q, price) <= 0:
        raise ValueError("数量、价格或费率无效")
    value = close_perp_value(perp, side, q)
    if value is None:
        raise ValueError("永续深度不足以覆盖核实仓位")
    return side, price, value


def simulate(
    *,
    direction: ArbDirection,
    entry: Entry,
    stats: dict,
    spot: OrderBookSnapshot,
    perp: OrderBookSnapshot,
    meta: InstrumentMeta,
    maker_bps: Decimal,
    taker_bps: Decimal,
    pair: dict,
    detail: dict,
    now: int,
) -> dict:
    """Condition on a hypothetical Maker fill and require full hedge depth."""
    q = entry.qty
    negative = direction == ArbDirection.NEGATIVE
    if min(entry.spot, entry.perp) <= 0 or max(abs(maker_bps), abs(taker_bps)) >= 10000:
        raise ValueError("数量、价格或费率无效")
    side, price, value = exit_quote(direction, q, spot, perp, meta, now)
    hedge = value / q
    maker, taker = maker_bps / 10000, taker_bps / 10000
    fees = q * (entry.fee_per_base + price * maker) + value * taker
    net = (
        compute_basis_pnl_usdt(
            qty_base=q,
            direction=direction,
            open_spot_price=entry.spot,
            open_perp_price=entry.perp,
            close_spot_price=price,
            close_perp_price=hedge,
        )
        - fees
    )
    rates = carry_rates(pair, detail, now)
    mark = D(pair.get("mark_price") or "0")
    notional = price * q
    funding = q * (mark if mark > 0 else perp.mid_price) * rates.pop("funding")
    interest = notional * rates.pop("borrow")
    carry = funding - interest
    bp = notional / 10000
    # The available amount is an account limit, not guaranteed future liquidity.
    available = pair.get("borrow_available_base")
    shortfall = D(0)
    if negative:
        shortfall = max(D(0), q - max(D(0), D(available or "0")))
    reserve = shortfall * price * (max(maker, D(0)) + max(taker, D(0)))
    noise = BUFFER_BPS * bp
    buffer = noise + reserve
    scenarios = {}
    for mode, sample in stats.items():
        favorable = (
            sample["favorable"]
            and close_premium_block_reason(
                spot_price=price,
                spot_side=side,
                perp_book=perp,
                qty_base=q,
                target_pct=sample["threshold_pct"],
            )
            is None
        )
        estimates = {}
        for key, change in (sample["rates"] | {"flat": D(0)}).items():
            contribution = notional * change
            outcomes = {}
            for cost in (0, 2, 5, -2, -5):
                hold = carry + contribution - cost * bp
                outcomes[str(cost)] = dict(
                    hold_usdt=hold,
                    decision=decision(hold, carry, contribution, net, favorable, noise, buffer),
                )
            estimates[key] = dict(change_usdt=contribution, outcomes=outcomes)
        scenarios[mode] = dict(
            rank=sample["rank"],
            samples=sample["samples"],
            favorable=favorable,
            threshold_pct=sample["threshold_pct"],
            estimates=estimates,
        )
    default = scenarios["smooth"]["estimates"].get("50")
    outcome = default["outcomes"]["0"] if default else dict(hold_usdt=None, decision="样本不足")
    return dict(
        **rates,
        **outcome,
        qty_base=q,
        entry_pct=(entry.perp - entry.spot) * 100 / entry.spot,
        current_pct=(hedge - price) * 100 / price,
        net_usdt=net,
        exit_spot=price,
        exit_perp=hedge,
        maker_bps=maker_bps,
        taker_bps=taker_bps,
        indicated_rate=pair["funding_rate"],
        observed_ms=now,
        fees_usdt=fees,
        funding_usdt=funding,
        interest_usdt=interest,
        carry_usdt=carry,
        change_usdt=default and default["change_usdt"],
        scenarios=scenarios,
        noise_usdt=noise,
        buffer_usdt=buffer,
        reserve_usdt=reserve,
        inventory=(
            "额度未知" if available is None else "暂无可借" if D(available) <= 0 else "可借不足"
        )
        if shortfall
        else "",
        hit=outcome["decision"] == "止盈候选",
        quote_ms=min(spot.ts_ms, perp.ts_ms),
    )
