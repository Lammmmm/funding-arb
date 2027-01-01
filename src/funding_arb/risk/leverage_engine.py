"""Tier-aware bidirectional OKX cross-margin leverage planning and execution."""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import ROUND_DOWN, Decimal
from typing import Any, Callable

from loguru import logger

from funding_arb.core.enums import ArbDirection
from funding_arb.core.exceptions import GatewayError, LeverageSetupError
from funding_arb.risk.v2 import (
    CENT,
    ONE,
    ZERO,
    Coin,
    Evaluator,
    Frame,
    RiskPolicy,
    Tier,
    with_inflight_reservations,
)

D = Decimal

TARGET_BUFFER_PRIMARY = D("1.10")
TARGET_BUFFER_FALLBACK = D("1.02")
EXISTING_DEBT_INTEREST_BUFFER = D("1.03")


def _tier_index_at(tiers: tuple[Tier, ...], qty: Decimal) -> tuple[int, Tier]:
    for idx, tier in enumerate(tiers, start=1):
        if qty <= tier.end:
            return idx, tier
    raise ValueError("position exceeds published tiers")


@dataclass(frozen=True)
class LegTierPlan:
    symbol: str
    leg: str  # "perp" | "borrow"
    is_target: bool
    current_qty_base: Decimal
    pending_target_base: Decimal
    buffered_qty_base: Decimal
    current_tier_index: int
    projected_tier_index: int
    tier_end_base: Decimal
    tier_end_usd: Decimal
    next_tier_headroom_base: Decimal
    next_tier_headroom_usd: Decimal
    current_lever_ceiling_base: Decimal
    current_lever_headroom_base: Decimal
    current_lever_headroom_usd: Decimal
    current_leverage: Decimal
    tier_max_leverage: Decimal
    optimal_leverage: Decimal
    action: str  # "raise" | "lower" | "hold"
    imr_delta_usd: Decimal
    protected_by_pending_task: bool = False
    interest_buffer_applied: bool = False
    blocked_by_pending_orders: bool = False
    exceeds_published_tiers: bool = False
    reason: str = ""


@dataclass(frozen=True)
class PortfolioLeveragePlan:
    target_symbol: str | None
    target_direction: ArbDirection
    buffer_multiplier: Decimal
    used_tight_fallback: bool
    legs: tuple[LegTierPlan, ...]
    step_up_actions: tuple[LegTierPlan, ...]
    step_down_actions: tuple[LegTierPlan, ...]
    total_releasable_imr_usd: Decimal
    net_imr_delta_usd: Decimal
    simulated_imr_usd: Decimal
    simulated_available_usd: Decimal
    simulated_frame: Frame
    target_exceeds_published_tiers: bool
    admissible_after_plan: bool
    projected_mm_after_plan: Decimal | None
    avail_margin_max_open_after_plan_usd: Decimal
    summary: str


def _plan_leg(
    *,
    coin: Coin,
    leg: str,
    is_target: bool,
    current_qty: Decimal,
    pending_base: Decimal,
    add_base: Decimal,
    target_buf: Decimal,
    apply_interest_buf: bool,
    blocked_by_pending: bool,
    allow_increase: bool,
    allow_decrease: bool,
) -> tuple[LegTierPlan, Decimal]:
    tiers = coin.perp_tiers if leg == "perp" else coin.margin_tiers
    price = coin.mark if leg == "perp" else coin.px
    current_lever = coin.perp_lever if leg == "perp" else coin.spot_lever
    inst_max = (
        coin.effective_perp_max_lever
        if leg == "perp"
        else coin.effective_margin_max_lever
    )
    max_published_end = tiers[-1].end
    unbuffered_qty = current_qty + add_base + pending_base
    exceeds_published = unbuffered_qty > max_published_end

    if is_target and add_base > ZERO:
        desired_qty = current_qty + add_base * target_buf + pending_base * TARGET_BUFFER_PRIMARY
        buffered_qty = min(desired_qty, max_published_end) if not exceeds_published else max_published_end
        interest_buf_used = False
    elif pending_base > ZERO:
        desired_qty = current_qty + pending_base * TARGET_BUFFER_PRIMARY
        buffered_qty = min(desired_qty, max_published_end)
        interest_buf_used = False
    elif apply_interest_buf and current_qty > ZERO:
        buffered_qty = min(current_qty * EXISTING_DEBT_INTEREST_BUFFER, max_published_end)
        interest_buf_used = True
    else:
        buffered_qty = min(current_qty, max_published_end)
        interest_buf_used = False

    cur_idx, cur_tier = _tier_index_at(tiers, min(current_qty, max_published_end))
    proj_idx, proj_tier = _tier_index_at(tiers, buffered_qty)

    tier_max_dec = min(cur_tier.max_leverage, proj_tier.max_leverage, inst_max)
    optimal_lever = max(
        ONE,
        tier_max_dec.to_integral_value(rounding=ROUND_DOWN),
    )

    eligible_cur = [t.end for t in tiers if t.max_leverage >= current_lever]
    cur_lever_ceiling = max(eligible_cur, default=ZERO)
    cur_lever_headroom_base = max(ZERO, cur_lever_ceiling - current_qty)
    next_headroom_base = max(ZERO, proj_tier.end - buffered_qty)

    action = "hold"
    reason = "当前杠杆已与梯度最优整数倍数一致"
    if blocked_by_pending and optimal_lever != current_lever:
        action = "hold"
        reason = "该币种存在未终结挂单，跳过自动调杠杆"
    elif exceeds_published:
        action = "hold"
        reason = f"目标数量 {unbuffered_qty:.4f} 超过交易所公开最高梯度上限 {max_published_end:.4f}"
    elif optimal_lever < current_lever:
        if allow_decrease:
            action = "lower"
            reason = (
                f"当前 {current_lever}x 超过目标总量 {buffered_qty:.4f} 对应梯度上限 "
                f"{tier_max_dec}x，需降为 {optimal_lever}x 以释放梯度额度"
            )
        else:
            reason = "需降档但当前未开启降档权限"
    elif optimal_lever > current_lever:
        if allow_increase:
            action = "raise"
            if pending_base > ZERO:
                reason = (
                    f"保留待加仓任务 {pending_base:.4f} 保护后，仍可从 {current_lever}x 上调至 "
                    f"{optimal_lever}x 释放闲置 IMR"
                )
            else:
                reason = (
                    f"当前 {current_lever}x 低于当前安全梯度上限 {tier_max_dec}x，"
                    f"上调至 {optimal_lever}x 可释放闲置 IMR"
                )
        else:
            reason = "可上调但当前未开启升档权限"

    applied_lever = optimal_lever if action in {"raise", "lower"} else current_lever
    old_imr = current_qty * price * max(cur_tier.im, ONE / current_lever)
    new_imr = current_qty * price * max(cur_tier.im, ONE / applied_lever)
    imr_delta = new_imr - old_imr

    plan = LegTierPlan(
        symbol=coin.symbol,
        leg=leg,
        is_target=is_target,
        current_qty_base=current_qty,
        pending_target_base=pending_base,
        buffered_qty_base=buffered_qty,
        current_tier_index=cur_idx,
        projected_tier_index=proj_idx,
        tier_end_base=proj_tier.end,
        tier_end_usd=(proj_tier.end * price).quantize(CENT),
        next_tier_headroom_base=next_headroom_base,
        next_tier_headroom_usd=(next_headroom_base * price).quantize(CENT),
        current_lever_ceiling_base=cur_lever_ceiling,
        current_lever_headroom_base=cur_lever_headroom_base,
        current_lever_headroom_usd=(cur_lever_headroom_base * price).quantize(CENT),
        current_leverage=current_lever,
        tier_max_leverage=tier_max_dec,
        optimal_leverage=applied_lever,
        action=action,
        imr_delta_usd=imr_delta,
        protected_by_pending_task=pending_base > ZERO,
        interest_buffer_applied=interest_buf_used,
        blocked_by_pending_orders=blocked_by_pending,
        exceeds_published_tiers=exceeds_published,
        reason=reason,
    )
    return plan, applied_lever


def _build_candidate_plan(
    *,
    frame: Frame,
    policy: RiskPolicy,
    target_symbol: str | None,
    target_direction: ArbDirection,
    planned_remaining_base: Decimal,
    planned_remaining_usd: Decimal,
    target_buf: Decimal,
    pending_target_base_by_ccy: dict[str, Decimal],
    pending_borrow_base_by_ccy: dict[str, Decimal],
    pending_order_symbols: set[str],
    other_inflight_imr_usd: Decimal,
    other_inflight_mmr_usd: Decimal,
    other_inflight_cash_usd: Decimal,
    other_inflight_fees_usd: Decimal,
    allow_increase: bool,
    allow_decrease: bool,
    used_tight_fallback: bool,
) -> PortfolioLeveragePlan:
    leg_plans: list[LegTierPlan] = []
    new_coins: list[Coin] = []
    net_imr_delta = ZERO
    total_releasable = ZERO
    target_exceeds = False

    for c in frame.coins:
        sym = c.symbol.upper()
        is_target = target_symbol is not None and sym == target_symbol
        blocked = sym in pending_order_symbols
        pending_perp = ZERO if is_target else max(ZERO, pending_target_base_by_ccy.get(sym, ZERO))
        pending_debt = ZERO if is_target else max(ZERO, pending_borrow_base_by_ccy.get(sym, ZERO))

        include_perp = is_target or abs(c.perp) > ZERO or pending_perp > ZERO
        include_borrow = (
            (is_target and target_direction == ArbDirection.NEGATIVE)
            or c.debt > ZERO
            or pending_debt > ZERO
        )
        # Skip coins without a real margin market when debt == 0 and not target negative
        if include_borrow and c.debt == ZERO and c.margin_tiers and c.margin_tiers[0].end == D("Infinity") and c.margin_tiers[0].im == ONE:
            include_borrow = False

        new_perp_lever = c.perp_lever
        new_spot_lever = c.spot_lever

        if include_perp:
            p_plan, new_perp_lever = _plan_leg(
                coin=c,
                leg="perp",
                is_target=is_target,
                current_qty=abs(c.perp),
                pending_base=pending_perp,
                add_base=planned_remaining_base if is_target else ZERO,
                target_buf=target_buf,
                apply_interest_buf=False,
                blocked_by_pending=blocked,
                allow_increase=allow_increase,
                allow_decrease=allow_decrease,
            )
            leg_plans.append(p_plan)
            net_imr_delta += p_plan.imr_delta_usd
            if p_plan.imr_delta_usd < ZERO:
                total_releasable += -p_plan.imr_delta_usd
            if is_target and p_plan.exceeds_published_tiers:
                target_exceeds = True

        if include_borrow:
            m_plan, new_spot_lever = _plan_leg(
                coin=c,
                leg="borrow",
                is_target=is_target,
                current_qty=c.debt,
                pending_base=pending_debt,
                add_base=(
                    planned_remaining_base
                    if is_target and target_direction == ArbDirection.NEGATIVE
                    else ZERO
                ),
                target_buf=target_buf,
                apply_interest_buf=not is_target and pending_debt == ZERO,
                blocked_by_pending=blocked,
                allow_increase=allow_increase,
                allow_decrease=allow_decrease,
            )
            leg_plans.append(m_plan)
            net_imr_delta += m_plan.imr_delta_usd
            if m_plan.imr_delta_usd < ZERO:
                total_releasable += -m_plan.imr_delta_usd
            if is_target and m_plan.exceeds_published_tiers:
                target_exceeds = True

        new_coins.append(replace(c, perp_lever=new_perp_lever, spot_lever=new_spot_lever))

    sim_imr = max(ZERO, frame.imr + net_imr_delta)
    sim_avail = max(ZERO, frame.available - net_imr_delta)
    sim_frame = replace(
        frame,
        coins=tuple(new_coins),
        imr=sim_imr,
        available=sim_avail,
    )

    eval_sym = target_symbol or (frame.coins[0].symbol if frame.coins else "")
    admissible = not target_exceeds
    projected_mm: Decimal | None = frame.mm
    avail_margin_cap = ZERO
    if eval_sym and eval_sym in {c.symbol for c in new_coins}:
        eff_frame = with_inflight_reservations(
            sim_frame,
            imr_usd=other_inflight_imr_usd,
            mmr_usd=other_inflight_mmr_usd,
            cash_usd=other_inflight_cash_usd,
            fees_usd=other_inflight_fees_usd,
        )
        ev = Evaluator(eff_frame, eval_sym, target_direction, policy)
        limits, _ = ev._compute_limits_with_details()
        avail_margin_cap = limits.get("available") or ZERO
        if planned_remaining_usd > ZERO:
            after = ev.project(planned_remaining_usd)
            projected_mm = after.mm
            budget = ev.opening_margin_budget(planned_remaining_usd)
            mm_ok = after.equity > ZERO and (after.mm is None or after.mm >= policy.post_open)
            avail_ok = (
                budget["required_usd"] <= budget["effective_available_usd"]
                and budget["cash_usd"] <= eff_frame.free_cash
            )
            admissible = bool(not target_exceeds and mm_ok and avail_ok)
        else:
            projected_mm = eff_frame.mm
            admissible = eff_frame.mm is None or eff_frame.mm >= policy.post_open

    step_ups = tuple(lp for lp in leg_plans if lp.action == "raise")
    step_downs = tuple(lp for lp in leg_plans if lp.action == "lower")
    parts = []
    if step_ups:
        parts.append(f"可上调 {len(step_ups)} 项释放 {total_releasable:.2f} USD IMR")
    if step_downs:
        parts.append(f"需下调 {len(step_downs)} 项以匹配目标梯度")
    if used_tight_fallback:
        parts.append("已切换 1.02x 紧凑数量缓冲以保留高杠杆节省保证金")
    if not parts:
        parts.append("全仓杠杆已与梯度对齐，无需调整")

    return PortfolioLeveragePlan(
        target_symbol=target_symbol,
        target_direction=target_direction,
        buffer_multiplier=target_buf,
        used_tight_fallback=used_tight_fallback,
        legs=tuple(leg_plans),
        step_up_actions=step_ups,
        step_down_actions=step_downs,
        total_releasable_imr_usd=total_releasable.quantize(CENT),
        net_imr_delta_usd=net_imr_delta.quantize(CENT),
        simulated_imr_usd=sim_imr.quantize(CENT),
        simulated_available_usd=sim_avail.quantize(CENT),
        simulated_frame=sim_frame,
        target_exceeds_published_tiers=target_exceeds,
        admissible_after_plan=admissible,
        projected_mm_after_plan=projected_mm,
        avail_margin_max_open_after_plan_usd=avail_margin_cap,
        summary="；".join(parts),
    )


def plan_portfolio_leverage(
    *,
    frame: Frame,
    policy: RiskPolicy,
    target_symbol: str | None = None,
    target_direction: ArbDirection = ArbDirection.NEGATIVE,
    planned_remaining_base: Decimal = ZERO,
    planned_remaining_usd: Decimal = ZERO,
    pending_target_base_by_ccy: dict[str, Decimal] | None = None,
    pending_borrow_base_by_ccy: dict[str, Decimal] | None = None,
    pending_order_symbols: set[str] | None = None,
    other_inflight_imr_usd: Decimal = ZERO,
    other_inflight_mmr_usd: Decimal = ZERO,
    other_inflight_cash_usd: Decimal = ZERO,
    other_inflight_fees_usd: Decimal = ZERO,
    allow_increase: bool = True,
    allow_decrease: bool = True,
) -> PortfolioLeveragePlan:
    """
    Plan bidirectional tier-aware leverage adjustments across target and existing coins:
    1. Fit target coin to cover `planned_remaining_base * 1.10` within published tiers,
       maximizing integer leverage inside the target tier.
    2. Smart fallback to `1.02` buffer if `1.10` crosses a tier wall and starves `availEq`
       while `1.02` keeps higher leverage and satisfies `availEq`.
    3. Raise idle low-leverage existing holdings to release IMR, while protecting coins with
       active/waiting/paused open tasks (`pending_target_base_by_ccy`) and adding 3% compounding
       interest headroom (`1.03`) to existing borrow liabilities.
    4. Skip any coin with open pending orders.
    """
    target_sym = target_symbol.strip().upper() if target_symbol else None
    pending_perp_map = {k.strip().upper(): max(ZERO, v) for k, v in (pending_target_base_by_ccy or {}).items()}
    pending_debt_map = (
        {k.strip().upper(): max(ZERO, v) for k, v in pending_borrow_base_by_ccy.items()}
        if pending_borrow_base_by_ccy is not None
        else dict(pending_perp_map)
    )
    blocked_syms = {s.strip().upper() for s in (pending_order_symbols or set())}
    blocked_syms.update(s.strip().upper() for s in frame.pending_order_symbols)

    cand_a = _build_candidate_plan(
        frame=frame,
        policy=policy,
        target_symbol=target_sym,
        target_direction=target_direction,
        planned_remaining_base=max(ZERO, planned_remaining_base),
        planned_remaining_usd=max(ZERO, planned_remaining_usd),
        target_buf=TARGET_BUFFER_PRIMARY,
        pending_target_base_by_ccy=pending_perp_map,
        pending_borrow_base_by_ccy=pending_debt_map,
        pending_order_symbols=blocked_syms,
        other_inflight_imr_usd=other_inflight_imr_usd,
        other_inflight_mmr_usd=other_inflight_mmr_usd,
        other_inflight_cash_usd=other_inflight_cash_usd,
        other_inflight_fees_usd=other_inflight_fees_usd,
        allow_increase=allow_increase,
        allow_decrease=allow_decrease,
        used_tight_fallback=False,
    )

    if (
        target_sym
        and planned_remaining_usd > ZERO
        and not cand_a.target_exceeds_published_tiers
        and cand_a.avail_margin_max_open_after_plan_usd < planned_remaining_usd
    ):
        cand_b = _build_candidate_plan(
            frame=frame,
            policy=policy,
            target_symbol=target_sym,
            target_direction=target_direction,
            planned_remaining_base=max(ZERO, planned_remaining_base),
            planned_remaining_usd=max(ZERO, planned_remaining_usd),
            target_buf=TARGET_BUFFER_FALLBACK,
            pending_target_base_by_ccy=pending_perp_map,
            pending_borrow_base_by_ccy=pending_debt_map,
            pending_order_symbols=blocked_syms,
            other_inflight_imr_usd=other_inflight_imr_usd,
            other_inflight_mmr_usd=other_inflight_mmr_usd,
            other_inflight_cash_usd=other_inflight_cash_usd,
            other_inflight_fees_usd=other_inflight_fees_usd,
            allow_increase=allow_increase,
            allow_decrease=allow_decrease,
            used_tight_fallback=True,
        )
        target_a = {(l.leg): l.optimal_leverage for l in cand_a.legs if l.is_target}
        target_b = {(l.leg): l.optimal_leverage for l in cand_b.legs if l.is_target}
        higher_lever = any(target_b.get(k, ONE) > target_a.get(k, ONE) for k in target_b)
        if (
            higher_lever
            and not cand_b.target_exceeds_published_tiers
            and cand_b.avail_margin_max_open_after_plan_usd >= planned_remaining_usd
        ):
            return cand_b
    return cand_a


async def apply_portfolio_leverage_plan(
    gateway: Any,
    plan: PortfolioLeveragePlan,
    *,
    allow_increase: bool = True,
    allow_decrease: bool = True,
    require_target_step_down: bool = True,
    before_change: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """
    Execute step-ups first (to release IMR and expand `availEq`) followed by step-downs.
    Every write must read back and confirm via OKX `leverage-info`.
    Callers MUST discard simulated frames and re-read real account balances/max-size afterward.
    """
    setter = getattr(gateway, "set_cross_leverage", None)
    reducer = getattr(gateway, "reduce_cross_leverage", None)
    applied: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []

    for leg_plan in plan.legs:
        if leg_plan.blocked_by_pending_orders:
            skipped.append(
                dict(symbol=leg_plan.symbol, leg=leg_plan.leg, reason=leg_plan.reason)
            )

    todo = [*(plan.step_up_actions if allow_increase else ()),
            *(plan.step_down_actions if allow_decrease else ())]
    if todo:
        # The gateway logs each change once it is confirmed.
        logger.info("Leverage plan for {}: {}", plan.target_symbol or "the holdings", ", ".join(
            f"{a.symbol} {a.leg} {a.current_leverage}x -> {a.optimal_leverage}x "
            f"({a.imr_delta_usd:+.2f} USD margin)" for a in todo))

    if allow_increase and callable(setter):
        for act in plan.step_up_actions:
            if before_change:
                before_change()
            try:
                confirmed = await setter(
                    base_ccy=act.symbol,
                    perp_symbol=f"{act.symbol}-USDT-SWAP",
                    leg=act.leg,
                    leverage=act.optimal_leverage,
                    expected_current=act.current_leverage,
                    allow_increase=True,
                    allow_decrease=False,
                )
                applied.append(
                    dict(
                        symbol=act.symbol,
                        leg=act.leg,
                        direction="up",
                        previous=str(act.current_leverage),
                        confirmed=str(confirmed),
                        imr_delta_usd=str(act.imr_delta_usd.quantize(CENT)),
                    )
                )
            except (GatewayError, LeverageSetupError, ValueError) as exc:
                logger.warning(
                    "Optional leverage raise failed for {} {} ({}->{}x): {}",
                    act.symbol,
                    act.leg,
                    act.current_leverage,
                    act.optimal_leverage,
                    exc,
                )
                failed.append(
                    dict(
                        symbol=act.symbol,
                        leg=act.leg,
                        direction="up",
                        target=str(act.optimal_leverage),
                        reason=str(exc),
                    )
                )
    elif allow_increase and plan.step_up_actions:
        for act in plan.step_up_actions:
            skipped.append(
                dict(
                    symbol=act.symbol,
                    leg=act.leg,
                    reason="网关未实现双向 set_cross_leverage，跳过升档",
                )
            )

    if allow_decrease:
        for act in plan.step_down_actions:
            if before_change:
                before_change()
            try:
                if callable(setter):
                    confirmed = await setter(
                        base_ccy=act.symbol,
                        perp_symbol=f"{act.symbol}-USDT-SWAP",
                        leg=act.leg,
                        leverage=act.optimal_leverage,
                        expected_current=act.current_leverage,
                        allow_increase=False,
                        allow_decrease=True,
                    )
                elif callable(reducer):
                    confirmed = await reducer(
                        base_ccy=act.symbol,
                        perp_symbol=f"{act.symbol}-USDT-SWAP",
                        leg=act.leg,
                        leverage=act.optimal_leverage,
                        expected_current=act.current_leverage,
                    )
                else:
                    raise LeverageSetupError("网关不支持自动匹配杠杆")
                applied.append(
                    dict(
                        symbol=act.symbol,
                        leg=act.leg,
                        direction="down",
                        previous=str(act.current_leverage),
                        confirmed=str(confirmed),
                        imr_delta_usd=str(act.imr_delta_usd.quantize(CENT)),
                    )
                )
            except Exception as exc:
                if require_target_step_down and act.is_target:
                    raise
                logger.warning(
                    "Non-blocking leverage step-down failed for {} {} ({}->{}x): {}",
                    act.symbol,
                    act.leg,
                    act.current_leverage,
                    act.optimal_leverage,
                    exc,
                )
                failed.append(
                    dict(
                        symbol=act.symbol,
                        leg=act.leg,
                        direction="down",
                        target=str(act.optimal_leverage),
                        reason=str(exc),
                    )
                )

    return dict(
        applied=applied,
        skipped=skipped,
        failed=failed,
        net_estimated_imr_delta_usd=str(plan.net_imr_delta_usd),
        total_releasable_imr_usd=str(plan.total_releasable_imr_usd),
        used_tight_fallback=plan.used_tight_fallback,
        buffer_multiplier=str(plan.buffer_multiplier),
    )
