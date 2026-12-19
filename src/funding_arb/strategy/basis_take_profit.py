"""Read-only simulation. All percentages use (perpetual - spot) / spot."""

from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from funding_arb.config.schema import QuotingConfig
from funding_arb.core.enums import ArbDirection, OrderSide
from funding_arb.core.types import InstrumentMeta, OrderBookSnapshot, PremiumPoint
from funding_arb.strategy.premium import compute_basis_pnl_usdt
from funding_arb.strategy.quoter import (
    MakerQuoter,
    close_perp_value,
    close_premium_block_reason,
    premium_book_ready,
)

D = Decimal
HOUR = 3_600_000
DAYS = 7
MIN_NET_RATE = D("0.002")


@dataclass(frozen=True)
class Entry:
    qty: Decimal
    spot: Decimal
    perp: Decimal
    fee_per_base: Decimal


def calibrate(points: tuple[PremiumPoint, ...], direction: ArbDirection, now: int) -> dict:
    """Use only completed, paired hourly bars. Require >= 80% of each window."""
    hour = now // HOUR * HOUR
    samples = {
        p.ts_ms: p.premium_pct
        for p in points
        if hour - 168 * HOUR <= p.ts_ms < hour and p.ts_ms % HOUR == 0
    }
    if not samples or max(samples) < hour - 2 * HOUR:
        raise ValueError("基差历史过期")
    percentile = 75 if direction == ArbDirection.NEGATIVE else 25
    result = {"percentile": percentile, "last_bar_ms": max(samples)}
    for n in (24, 168):
        values = sorted(v for ts, v in samples.items() if ts >= hour - n * HOUR)
        if len(values) * 5 < n * 4:
            raise ValueError("近期基差样本不足")
        result[f"count_{n}h"] = len(values)
        result[f"p_{n}h"] = values[(len(values) - 1) * percentile // 100]
    result["best_7d_pct"] = (max if percentile == 75 else min)(samples.values())
    result["historical_pct"] = (result["p_24h"] + result["p_168h"]) / 2
    return result


def daily_carry_rates(pair: dict, detail: dict, now: int) -> tuple[Decimal, Decimal]:
    """Next settlement at the current rate, remaining periods at blended 1d/3d rates."""
    interval = D(pair["interval_hours"] or "0")
    until = (pair["next_funding_ts_ms"] or 0) - now
    if not (0 < interval <= 24 and 0 < until <= interval * HOUR) or pair["funding_rate"] is None:
        raise ValueError("等待有效资金费率与结算时间")
    windows = {w["window_days"]: w for w in detail["windows"]}
    if any(
        n not in windows
        or D(windows[n]["covered_days"]) < D("0.8") * n
        or not windows[n]["settlement_count"]
        for n in (1, 3)
    ):
        raise ValueError("资金费历史不足")
    hist_daily = sum(D(windows[n]["directional_cumulative_rate_pct"]) / n for n in (1, 3)) / 200
    negative = pair["direction"] == ArbDirection.NEGATIVE
    current = D(pair["funding_rate"]) * (-1 if negative else 1)
    periods = 1 + (D(DAYS * 24 * HOUR - until) // (interval * HOUR))
    funding = (current + (periods - 1) * hist_daily * interval / 24) / DAYS
    borrow = D(0)
    if negative:
        # A missing portfolio rate is serialized as zero. Require a second source in that case.
        apr = D(pair.get("borrow_apr_pct") or "0")
        if apr <= 0:
            if not detail["borrow_rate_confirmed"]:
                raise ValueError("借币利率未核实")
            apr = D(detail["borrow_apr_pct"])
        if apr < 0:
            raise ValueError("借币利率无效")
        borrow = apr / 36500
    return funding, borrow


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
    funding: Decimal,
    borrow: Decimal,
    now: int,
) -> dict:
    """Condition on a hypothetical Maker fill and require full hedge depth."""
    if not all(premium_book_ready(book, now) for book in (spot, perp)):
        raise ValueError("等待双腿实时盘口")
    if abs(spot.ts_ms - perp.ts_ms) > 1000:
        raise ValueError("双腿盘口时间差超过一秒")
    negative = direction == ArbDirection.NEGATIVE
    side = OrderSide.BUY if negative else OrderSide.SELL
    price = MakerQuoter(QuotingConfig()).compute_maker_price(spot, side, meta)
    q = entry.qty
    if min(q, price, entry.spot, entry.perp) <= 0 or abs(taker_bps) >= 10000:
        raise ValueError("数量、价格或费率无效")
    value = close_perp_value(perp, side, q)
    if value is None:
        raise ValueError("永续深度不足以覆盖核实仓位")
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
    daily = q * (perp.mid_price * funding - price * borrow)
    floor = max(price * q * MIN_NET_RATE, DAYS * daily)
    # Solve the exact signed spread equation, including the target-dependent hedge fee.
    sign = 1 if negative else -1
    spread = entry.perp - entry.spot
    needed = floor / q + entry.fee_per_base + price * (maker + taker) + sign * spread
    min_pct = needed * 100 / ((sign - taker) * price)
    target = (max if negative else min)(min_pct, stats["historical_pct"])
    target = target.quantize(D("0.000001"), rounding=ROUND_CEILING if negative else ROUND_FLOOR)
    required = q * (
        (sign - taker) * price * target / 100
        - sign * spread
        - entry.fee_per_base
        - price * (maker + taker)
    )
    block = close_premium_block_reason(
        spot_price=price,
        spot_side=side,
        perp_book=perp,
        qty_base=q,
        target_pct=target,
    )
    return dict(
        qty_base=q,
        entry_pct=spread * 100 / entry.spot,
        close_premium_pct=target,
        current_pct=(hedge - price) * 100 / price,
        net_usdt=net,
        fees_usdt=fees,
        target_usdt=required,
        daily_usdt=daily,
        days=net / daily if daily > 0 else None,
        outside_history=sign * (target - stats["best_7d_pct"]) > 0,
        hit=block is None and net >= floor,
        quote_ms=min(spot.ts_ms, perp.ts_ms),
    )
