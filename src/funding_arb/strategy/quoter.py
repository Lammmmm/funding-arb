"""
Smart Maker Quoter: computes Post-Only limit prices, checks entry/exit basis gates,
and determines when active Maker orders should be amended to chase the top of book.
"""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.config.schema import QuotingConfig
from funding_arb.core.enums import OrderSide, PricingMode
from funding_arb.core.precision import round_price_to_tick
from funding_arb.core.types import InstrumentMeta, OrderBookSnapshot, OrderState, PriceLevel

BPS_DIVISOR = Decimal("10000")
PREMIUM_BOOK_MAX_AGE_MS = 3000


@dataclass(frozen=True, slots=True)
class QuoteProposal:
    """Computed Maker quote decision."""

    allowed_by_basis: bool
    basis_bps: Decimal
    target_price: Decimal | None
    reason: str = ""


def compute_effective_basis_bps(
    *,
    buy_leg_price: Decimal,
    sell_leg_price: Decimal,
) -> Decimal:
    """
    Compute execution spread / basis benefit in basis points (bps) for ANY pair of legs:
        effective_basis_bps = (sell_leg_price - buy_leg_price) / buy_leg_price * 10000

    Why this formula generalizes cleanly across all 4 arbitrage quadrants:
    - Positive Open  (Buy Spot, Sell Perp): `(perp_bid - spot_buy_px) / spot_buy_px * 1e4`
      > 0 means Perp trades at a premium (contango) -> we EARN extra spread on entry!
    - Positive Close (Sell Spot, Buy Perp): `(spot_sell_px - perp_ask) / perp_ask * 1e4`
      > 0 means Spot trades higher than Perp -> we EARN spread on exit!
    - Negative Open  (Sell Margin, Buy Perp): `(spot_sell_px - perp_ask) / perp_ask * 1e4`
      > 0 means Perp trades at a discount (backwardation) -> favorable entry!
    - Negative Close (Buy Margin, Sell Perp): `(perp_bid - spot_buy_px) / spot_buy_px * 1e4`
    """
    if buy_leg_price <= Decimal("0"):
        raise ValueError(f"buy_leg_price must be > 0, got {buy_leg_price}")
    return ((sell_leg_price - buy_leg_price) / buy_leg_price) * BPS_DIVISOR


def premium_book_ready(book: OrderBookSnapshot, now: int) -> bool:
    return (
        book.best_bid is not None and book.best_ask is not None
        and 0 < book.best_bid.price < book.best_ask.price
        and 0 <= now - book.ts_ms <= PREMIUM_BOOK_MAX_AGE_MS
    )


def close_perp_value(
    perp_book: OrderBookSnapshot, spot_side: OrderSide, qty_base: Decimal,
) -> Decimal | None:
    """Total hedge value in quote currency, or None if not fully covered."""
    reverse = spot_side == OrderSide.BUY
    remaining = qty_base
    perp_value = Decimal("0")
    for level in (perp_book.bids if reverse else perp_book.asks):
        if level.price <= 0 or level.qty_base <= 0:
            continue
        take = min(remaining, level.qty_base)
        perp_value += take * level.price
        remaining -= take
        if not remaining:
            break
    return None if remaining else perp_value


def close_premium_block_reason(
    *, spot_price: Decimal, spot_side: OrderSide, perp_book: OrderBookSnapshot,
    qty_base: Decimal, target_pct: Decimal,
) -> str | None:
    """Match the spot Maker slice against executable perp depth, in base units."""
    if spot_price <= 0 or qty_base <= 0:
        return "等待有效平仓数量和价格"
    reverse = spot_side == OrderSide.BUY
    perp_value = close_perp_value(perp_book, spot_side, qty_base)
    if perp_value is None:
        return "永续盘口深度不足，等待完整切片"
    # Compare notionals before division so an exact boundary passes in either direction.
    spot_value = spot_price * qty_base
    spread = (perp_value - spot_value) * 100
    limit = spot_value * target_pct
    if (spread < limit if reverse else spread > limit):
        op = "≥" if reverse else "≤"
        return f"可执行溢价 {spread / spot_value:.6f}%，等待 {op} {target_pct}%"
    return None


def compute_close_premium_limit_price(
    *,
    perp_book: OrderBookSnapshot,
    spot_side: OrderSide,
    qty_base: Decimal,
    target_pct: Decimal,
    tick_size: Decimal,
    maker_book: OrderBookSnapshot | None = None,
    post_only: bool = True,
) -> Decimal | None:
    """
    Invert the exact `close_premium_block_reason` inequality to find the most aggressive
    tick-aligned Maker limit price that passes `target_pct` (and Post-Only when requested).
    """
    hundred = Decimal("100")
    denom_factor = hundred + target_pct
    if qty_base <= Decimal("0") or tick_size <= Decimal("0") or denom_factor <= Decimal("0"):
        return None
    perp_value = close_perp_value(perp_book, spot_side, qty_base)
    if perp_value is None or perp_value <= Decimal("0"):
        return None

    reverse = spot_side == OrderSide.BUY

    def _passes(px: Decimal) -> bool:
        if px <= Decimal("0"):
            return False
        spot_value = px * qty_base
        spread = (perp_value - spot_value) * hundred
        limit = spot_value * target_pct
        return spread >= limit if reverse else spread <= limit

    raw_limit = (perp_value * hundred) / (qty_base * denom_factor)
    aligned = round_price_to_tick(raw_limit, tick_size, spot_side, aggressive=False)

    # Guard against 28-digit Decimal division rounding right at a tick boundary.
    if reverse:
        if aligned > Decimal("0") and not _passes(aligned):
            aligned -= tick_size
        elif aligned > Decimal("0") and _passes(aligned + tick_size):
            aligned += tick_size
    else:
        if aligned > Decimal("0") and not _passes(aligned):
            aligned += tick_size
        elif aligned > tick_size and _passes(aligned - tick_size):
            aligned -= tick_size

    if post_only and maker_book is not None:
        if reverse and maker_book.best_ask is not None and aligned >= maker_book.best_ask.price:
            aligned = round_price_to_tick(
                maker_book.best_ask.price - tick_size, tick_size, OrderSide.BUY, aggressive=False
            )
        elif (
            not reverse
            and maker_book.best_bid is not None
            and aligned <= maker_book.best_bid.price
        ):
            aligned = round_price_to_tick(
                maker_book.best_bid.price + tick_size, tick_size, OrderSide.SELL, aggressive=False
            )

    if aligned <= Decimal("0") or not _passes(aligned):
        return None
    return aligned


def compute_basis_limit_price(
    *,
    taker_book: OrderBookSnapshot,
    maker_side: OrderSide,
    min_acceptable_basis_bps: Decimal,
    tick_size: Decimal,
    maker_book: OrderBookSnapshot | None = None,
    post_only: bool = True,
) -> Decimal | None:
    """
    Invert `compute_effective_basis_bps >= min_acceptable_basis_bps` to find the most aggressive
    tick-aligned Maker limit price (respecting Post-Only when requested).
    """
    denom = BPS_DIVISOR + min_acceptable_basis_bps
    if tick_size <= Decimal("0") or denom <= Decimal("0"):
        return None

    if maker_side == OrderSide.BUY:
        if taker_book.best_bid is None or taker_book.best_bid.price <= Decimal("0"):
            return None
        sell_px = taker_book.best_bid.price

        def _passes_buy(px: Decimal) -> bool:
            if px <= Decimal("0"):
                return False
            return (
                compute_effective_basis_bps(buy_leg_price=px, sell_leg_price=sell_px)
                >= min_acceptable_basis_bps
            )

        raw_limit = (sell_px * BPS_DIVISOR) / denom
        aligned = round_price_to_tick(raw_limit, tick_size, OrderSide.BUY, aggressive=False)
        if aligned > Decimal("0") and not _passes_buy(aligned):
            aligned -= tick_size
        elif aligned > Decimal("0") and _passes_buy(aligned + tick_size):
            aligned += tick_size
        if post_only and maker_book is not None and maker_book.best_ask is not None:
            if aligned >= maker_book.best_ask.price:
                aligned = round_price_to_tick(
                    maker_book.best_ask.price - tick_size,
                    tick_size,
                    OrderSide.BUY,
                    aggressive=False,
                )
        if aligned <= Decimal("0") or not _passes_buy(aligned):
            return None
        return aligned

    if taker_book.best_ask is None or taker_book.best_ask.price <= Decimal("0"):
        return None
    buy_px = taker_book.best_ask.price

    def _passes_sell(px: Decimal) -> bool:
        if px <= Decimal("0"):
            return False
        return (
            compute_effective_basis_bps(buy_leg_price=buy_px, sell_leg_price=px)
            >= min_acceptable_basis_bps
        )

    raw_limit = (buy_px * denom) / BPS_DIVISOR
    aligned = round_price_to_tick(raw_limit, tick_size, OrderSide.SELL, aggressive=False)
    if aligned > Decimal("0") and not _passes_sell(aligned):
        aligned += tick_size
    elif aligned > tick_size and _passes_sell(aligned - tick_size):
        aligned -= tick_size
    if post_only and maker_book is not None and maker_book.best_bid is not None:
        if aligned <= maker_book.best_bid.price:
            aligned = round_price_to_tick(
                maker_book.best_bid.price + tick_size,
                tick_size,
                OrderSide.SELL,
                aggressive=False,
            )
    if aligned <= Decimal("0") or not _passes_sell(aligned):
        return None
    return aligned


def compute_decayed_close_premium_pct(
    *,
    base_target_pct: Decimal,
    spot_side: OrderSide,
    elapsed_ms: int,
    interval_sec: float | None,
    step_pct: Decimal | None,
    worst_pct: Decimal | None,
) -> tuple[Decimal, int]:
    """
    Compute step-relaxed close premium threshold after `elapsed_ms` active waiting time.
    Returns `(effective_target_pct, applied_steps)`.
    """
    if interval_sec is None or step_pct is None or worst_pct is None or elapsed_ms <= 0:
        return base_target_pct, 0
    interval_ms = int(Decimal(str(interval_sec)) * Decimal("1000"))
    if interval_ms <= 0:
        return base_target_pct, 0
    steps = elapsed_ms // interval_ms
    if steps <= 0:
        return base_target_pct, 0
    if spot_side == OrderSide.BUY:
        if worst_pct >= base_target_pct:
            return base_target_pct, 0
        effective = max(worst_pct, base_target_pct - step_pct * Decimal(steps))
        return effective, steps
    if worst_pct <= base_target_pct:
        return base_target_pct, 0
    effective = min(worst_pct, base_target_pct + step_pct * Decimal(steps))
    return effective, steps


def _select_external_anchor(
    levels: tuple[PriceLevel, ...],
    *,
    side: OrderSide,
    tick: Decimal,
    active_order: OrderState | None,
    min_anchor_notional_usdt: Decimal,
) -> Decimal:
    """
    Walk book levels from best inward, subtracting our own active order quantity if present,
    and return the first level whose cumulative external notional reaches `min_anchor_notional_usdt`.
    """
    own_touch = (
        active_order is not None
        and not active_order.status.is_terminal
        and active_order.side == side
        and active_order.remaining_qty_base > Decimal("0")
    )
    cum_notional = Decimal("0")
    last_external_price: Decimal | None = None
    for lv in levels:
        if lv.price <= Decimal("0") or lv.qty_base <= Decimal("0"):
            continue
        if own_touch and active_order is not None and lv.price == active_order.price:
            if lv.qty_base <= active_order.remaining_qty_base * Decimal("1.001"):
                ext_qty = Decimal("0")
            else:
                ext_qty = max(Decimal("0"), lv.qty_base - active_order.remaining_qty_base)
        else:
            ext_qty = lv.qty_base
        if ext_qty > Decimal("0"):
            cum_notional += lv.price * ext_qty
            last_external_price = lv.price
            if cum_notional >= min_anchor_notional_usdt:
                return lv.price
    if last_external_price is not None:
        return last_external_price
    return levels[0].price - tick if side == OrderSide.BUY else levels[0].price + tick


class MakerQuoter:
    """Stateless/pure Maker pricing and re-quoting calculator."""

    def __init__(self, config: QuotingConfig) -> None:
        self.config = config

    def compute_maker_price(
        self,
        book: OrderBookSnapshot,
        side: OrderSide,
        meta: InstrumentMeta,
        active_order: OrderState | None = None,
    ) -> Decimal:
        """Calculate passive Maker limit price guaranteed not to cross best opposite touch."""
        best_bid = book.best_bid
        best_ask = book.best_ask
        if best_bid is None or best_ask is None:
            raise ValueError(f"Orderbook for {meta.symbol} is empty or one-sided")

        tick = meta.tick_size
        mode = self.config.pricing_mode

        own_touch = (
            active_order is not None
            and not active_order.status.is_terminal
            and active_order.side == side
            and active_order.remaining_qty_base > Decimal("0")
        )
        bid_anchor, ask_anchor = best_bid.price, best_ask.price
        if mode == PricingMode.INSIDE_SPREAD and self.config.min_anchor_notional_usdt > Decimal("0"):
            if side == OrderSide.BUY:
                bid_anchor = _select_external_anchor(
                    book.bids,
                    side=side,
                    tick=tick,
                    active_order=active_order,
                    min_anchor_notional_usdt=self.config.min_anchor_notional_usdt,
                )
            else:
                ask_anchor = _select_external_anchor(
                    book.asks,
                    side=side,
                    tick=tick,
                    active_order=active_order,
                    min_anchor_notional_usdt=self.config.min_anchor_notional_usdt,
                )
        elif own_touch and active_order is not None:
            if (side == OrderSide.BUY and active_order.price == best_bid.price
                    and best_bid.qty_base <= active_order.remaining_qty_base * Decimal("1.001")):
                bid_anchor = book.bids[1].price if len(book.bids) > 1 else best_bid.price - tick
            elif (side == OrderSide.SELL and active_order.price == best_ask.price
                    and best_ask.qty_base <= active_order.remaining_qty_base * Decimal("1.001")):
                ask_anchor = book.asks[1].price if len(book.asks) > 1 else best_ask.price + tick

        if side == OrderSide.BUY:
            if mode == PricingMode.BEST_TOUCH:
                raw_px = best_bid.price
            elif mode == PricingMode.INSIDE_SPREAD:
                candidate = bid_anchor + tick
                raw_px = candidate if candidate < best_ask.price else best_bid.price
            else:  # OFFSET_BPS (positive offset_bps retreats deeper into passive book)
                raw_px = best_bid.price * (Decimal("1") - self.config.offset_bps / BPS_DIVISOR)
            aligned = round_price_to_tick(raw_px, tick, OrderSide.BUY, aggressive=False)
            # Post-only safety clamp: strictly below best_ask
            if self.config.post_only and aligned >= best_ask.price:
                aligned = best_ask.price - tick
            return aligned

        # OrderSide.SELL
        if mode == PricingMode.BEST_TOUCH:
            raw_px = best_ask.price
        elif mode == PricingMode.INSIDE_SPREAD:
            candidate = ask_anchor - tick
            raw_px = candidate if candidate > best_bid.price else best_ask.price
        else:
            raw_px = best_ask.price * (Decimal("1") + self.config.offset_bps / BPS_DIVISOR)
        aligned = round_price_to_tick(raw_px, tick, OrderSide.SELL, aggressive=False)
        if self.config.post_only and aligned <= best_bid.price:
            aligned = best_bid.price + tick
        return aligned

    def propose_quote(
        self,
        *,
        maker_book: OrderBookSnapshot,
        taker_book: OrderBookSnapshot,
        maker_side: OrderSide,
        maker_meta: InstrumentMeta,
        active_order: OrderState | None = None,
    ) -> QuoteProposal:
        """Compute Maker quote price and check whether current cross-leg basis meets threshold."""
        maker_px = self.compute_maker_price(maker_book, maker_side, maker_meta, active_order)
        if taker_book.best_bid is None or taker_book.best_ask is None:
            return QuoteProposal(False, Decimal("-9999"), None, "taker_book_empty")

        if maker_side == OrderSide.BUY:
            # Maker buys, so Taker will sell at taker best_bid
            buy_px = maker_px
            sell_px = taker_book.best_bid.price
        else:
            # Maker sells, so Taker will buy at taker best_ask
            sell_px = maker_px
            buy_px = taker_book.best_ask.price

        basis_bps = compute_effective_basis_bps(buy_leg_price=buy_px, sell_leg_price=sell_px)
        if basis_bps < self.config.min_acceptable_basis_bps:
            return QuoteProposal(
                allowed_by_basis=False,
                basis_bps=basis_bps,
                target_price=maker_px,
                reason=(
                    f"basis {basis_bps:.2f} bps < min_acceptable "
                    f"{self.config.min_acceptable_basis_bps:.2f} bps"
                ),
            )
        return QuoteProposal(
            allowed_by_basis=True,
            basis_bps=basis_bps,
            target_price=maker_px,
            reason="ok",
        )

    def should_requote(
        self,
        active_order: OrderState,
        desired_price: Decimal,
        now_ts_ms: int,
        last_requote_ts_ms: int,
        tick_size: Decimal | None = None,
    ) -> bool:
        """Decide whether an open Maker order should be amended to `desired_price`."""
        if active_order.price is None or active_order.price == desired_price:
            return False

        if now_ts_ms - last_requote_ts_ms < self.config.min_requote_interval_ms:
            return False

        chasing = (desired_price > active_order.price if active_order.side == OrderSide.BUY
                   else desired_price < active_order.price)
        if (self.config.chase_immediately_on_undercut and chasing
                and (tick_size is None or abs(desired_price - active_order.price) >= tick_size)):
            return True

        drift_bps = (abs(desired_price - active_order.price) / active_order.price) * BPS_DIVISOR
        return drift_bps >= self.config.requote_tolerance_bps
