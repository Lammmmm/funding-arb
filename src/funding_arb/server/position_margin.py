"""Isolated full-close projections on a single OKX cross-margin account snapshot."""

from decimal import Decimal

from funding_arb.risk.tier_plan import Leg, tier_status
from funding_arb.risk.v2 import ZERO
from funding_arb.server.schemas import quantize_str

D = Decimal


def tier_fields(status, usdt_per_base, *, reverse):
    """Response fields for a pair's place on the margin ladders, in single-leg USDT."""
    legs = [*status.numbers, (None, None)] if reverse else [(None, None), *status.numbers]
    (loan, loans), (swap, swaps) = legs[:2]
    has_cut = status.cut is not None
    return dict(
        loan_tier=loan, loan_tiers=loans, swap_tier=swap, swap_tiers=swaps,
        tier_pct=quantize_str(status.rate * 100),
        tier_room_usdt=quantize_str(status.room * usdt_per_base),
        tier_next_pct=quantize_str(status.next_rate * 100) if status.next_rate is not None else None,
        tier_jump_usd=quantize_str(status.jump_usd) if status.jump_usd is not None else None,
        tier_cut_usdt=quantize_str(status.cut * usdt_per_base) if has_cut else None,
        tier_cut_pct=quantize_str(status.cut_rate * 100) if has_cut else None,
        tier_cut_freed_usd=quantize_str(status.cut_freed_usd) if has_cut else None,
    )


def annotate_position(pair, health, balance, position, rules, fx, rates):
    """Value each leg independently. Account MMR is in USD, swap marks are in USDT."""
    spot_meta, swap_meta, loans, swaps = rules
    debt = balance.liability_base if balance else ZERO
    spot = balance.equity_base if balance else ZERO
    perp = abs(position.position_base) if position else ZERO
    if position and position.margin_mode != "cross":
        pair.margin_note = "逐仓不计入全仓 MM 测算"
        return
    if (debt and spot >= 0) or (spot and balance.equity_usd * spot <= 0) or (perp and position.mark_price <= 0):
        pair.margin_note = "双腿估值未核实"
        return

    loan_value = debt * (balance.equity_usd / spot) if debt else ZERO
    swap_value = perp * position.mark_price * fx if perp else ZERO
    legs = [Leg(loans, debt, loan_value / debt)] if debt else []
    legs += [Leg(swaps, perp, swap_value / perp)] if perp else []
    loan_mm = legs[0].rate if debt else ZERO
    swap_mm = legs[-1].rate if perp else ZERO
    margin = loan_value * loan_mm + swap_value * swap_mm
    total = health.maintenance_margin_usd
    pair.loan_mm_pct = quantize_str(loan_mm * 100)
    pair.swap_mm_pct = quantize_str(swap_mm * 100)
    pair.maintenance_pct = quantize_str((loan_mm + swap_mm) * 100)
    pair.maintenance_usd = quantize_str(margin)
    if legs:
        for name, value in tier_fields(tier_status(legs), legs[-1].unit_usd / fx, reverse=bool(debt)).items():
            setattr(pair, name, value)
    if total > 0:
        pair.maintenance_share_pct = quantize_str(margin * 100 / total)

    equity, ratio = health.adjusted_equity_usd, health.margin_ratio
    if not equity or equity <= 0:
        pair.margin_note = "缺少账户有效权益"
        return
    if pair.paired_annual_income_usdt is not None:
        pair.combined_apr_pct = quantize_str(D(pair.paired_annual_income_usdt) * fx * 100 / equity, 3)
    if not ratio or ratio <= 0 or total <= 0 or margin > total + D(".01"):
        pair.margin_note = "账户与持仓快照暂未对齐"
        return
    if not rates or rates.source != "account":
        pair.margin_note = "平仓费率未核实"
        return
    spot_rate = dict(rates.spot_group_taker_bps).get(spot_meta.fee_group_id if spot_meta else "", rates.spot_taker_bps)
    swap_rate = dict(rates.swap_group_taker_bps).get(swap_meta.fee_group_id if swap_meta else "", rates.swap_taker_bps)
    spot_value = abs(balance.equity_usd) if balance else ZERO
    fees = (spot_value * max(ZERO, spot_rate) + swap_value * max(ZERO, swap_rate)) / 10000
    # Mark P&L is already included. Converting a discounted positive asset to
    # USDT restores its haircut. Buying back a liability releases no haircut.
    haircut = ZERO
    if spot > 0:
        if balance.discount_equity_usd is None:
            pair.margin_note = "缺少现货抵押折算金额"
            return
        haircut = max(ZERO, spot_value - balance.discount_equity_usd)
    # Only the debt and swap contribute liquidation fees, not unlevered spot.
    liquidation = (loan_value * max(ZERO, spot_rate) + swap_value * max(ZERO, swap_rate)) / 10000
    pair.margin_note = f"按现价平掉该币双腿，预估手续费 {fees:.2f} USD，其他仓位不变，未计滑点"
    return pair, margin, liquidation, equity + haircut - fees


def project_closes(health, rows, *, complete):
    """Keep unrelated orders and liabilities in the denominator of every scenario."""
    if not rows:
        return
    total = health.maintenance_margin_usd
    ratio = health.margin_ratio
    extra = health.adjusted_equity_usd / ratio - total
    covered = (complete and not health.order_frozen_margin_usd
               and abs(sum(r[1] for r in rows) - total) <= D(".01"))
    fees = sum(r[2] for r in rows)
    for pair, margin, fee, after in rows:
        if extra < D("-.01") or after <= 0:
            pair.margin_note = "有效权益或维持保证金数据异常"
            continue
        # Anchor the effective liquidation allowance to OKX's unrounded ratio.
        # Allocate it only when all maintenance is accounted for.
        released = extra * fee / fees if covered and fees else min(max(ZERO, extra), fee)
        remaining = total - margin + max(ZERO, extra - released)
        if covered and len(rows) == 1 and margin > 0:
            pair.close_mm_unbounded = True
        elif remaining > 0:
            projected = after / remaining * 100
            pair.close_mm_pct = quantize_str(projected)
            pair.close_mm_gain_pp = quantize_str(projected - ratio * 100)
        else:
            pair.margin_note = "剩余维持保证金未核实"
