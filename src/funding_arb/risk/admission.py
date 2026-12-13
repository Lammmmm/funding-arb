"""Shared dashboard and live Maker admission. Simulation never changes exchange settings."""

import asyncio
from dataclasses import replace
from decimal import ROUND_DOWN, Decimal
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
from funding_arb.core.precision import truncate_to_step
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.risk.leverage_engine import plan_portfolio_leverage
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.v2 import CENT, HUNDRED, ZERO, Evaluator, tier_at

D = Decimal
Positive = Annotated[Decimal, Field(ge=1, le=125)]


class Simulation(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    symbol: str = Field(pattern=r"^[A-Z0-9]{1,24}$")
    direction: ArbDirection
    amount_usdt: Decimal = Field(default=D("1000"), ge=0)
    perp_leverage: Positive | None = None
    borrow_leverage: Positive | None = None
    borrow_apr_pct: Decimal | None = Field(default=None, ge=0)
    funding_apr_pct: Decimal | None = None
    portfolio_mode: bool = False


def scenario(
    frame,
    target,
    direction,
    policy,
    payload,
    usd,
    leverage,
    *,
    portfolio_leverages: dict[str, tuple[Decimal, Decimal]] | None = None,
):
    perp, spot = leverage
    qty = payload.amount_usdt * usd / target.px
    negative = direction == ArbDirection.NEGATIVE
    p_tier = tier_at(target.perp_tiers, abs(target.perp) + qty)
    s_tier = tier_at(target.margin_tiers, target.debt + (qty if negative else ZERO))
    if perp > p_tier.max_leverage or negative and spot > min(s_tier.max_leverage, target.market_borrow_lever or s_tier.max_leverage):
        return dict(perp=perp, borrow=spot, supported=False, reason="超过交易所该档杠杆上限")

    lev_map: dict[str, tuple[Decimal, Decimal]] = dict(portfolio_leverages or {})
    lev_map[target.symbol] = (perp, spot)

    new_coins = []
    imr_diff = ZERO
    for c in frame.coins:
        if c.symbol in lev_map:
            new_p_lev, new_s_lev = lev_map[c.symbol]
            if c.perp != 0:
                cp_tier = tier_at(c.perp_tiers, abs(c.perp))
                if new_p_lev > cp_tier.max_leverage:
                    return dict(
                        perp=perp,
                        borrow=spot,
                        supported=False,
                        reason=f"{c.symbol} 永续杠杆超过当前阶梯上限 {cp_tier.max_leverage}x",
                    )
            if c.debt > 0:
                cm_tier = tier_at(c.margin_tiers, c.debt)
                if new_s_lev > min(cm_tier.max_leverage, c.market_borrow_lever or cm_tier.max_leverage):
                    return dict(
                        perp=perp,
                        borrow=spot,
                        supported=False,
                        reason=f"{c.symbol} 借币杠杆超过当前阶梯上限 {cm_tier.max_leverage}x",
                    )
            sim_c = replace(c, perp_lever=new_p_lev, spot_lever=new_s_lev)
            old_m = c.margins(c.debt, c.perp, c.px, c.mark)
            new_m = sim_c.margins(c.debt, c.perp, c.px, c.mark)
            imr_diff += new_m[1] - old_m[1]
            new_coins.append(sim_c)
        else:
            new_coins.append(c)

    actual = leverage == (target.perp_lever, target.spot_lever) and not portfolio_leverages
    sim_imr = max(ZERO, frame.imr + imr_diff)
    sim_avail = frame.available - imr_diff
    sim_exchange_cap = frame.exchange_cap
    sim_borrow_cap = frame.borrow_cap
    if not actual:
        sim_exchange_cap = (
            frame.order_size_cap_usd
            if frame.order_size_cap_usd is not None
            else max(frame.exchange_cap, target.perp_tiers[-1].end * target.px)
        )
        if negative and frame.borrow_limit_source == "account_margin":
            sim_borrow_cap = max(ZERO, sim_avail) * spot
            if frame.borrow_surplus_usd is not None:
                sim_borrow_cap = min(sim_borrow_cap, frame.borrow_surplus_usd)

    f = replace(
        frame,
        coins=tuple(new_coins),
        imr=sim_imr,
        available=sim_avail,
        exchange_cap=sim_exchange_cap,
        borrow_cap=sim_borrow_cap,
    )
    ev = Evaluator(f, target.symbol, direction, policy)
    r = ev.report(payload.amount_usdt * usd, now_ms())
    return dict(
        perp=perp,
        borrow=spot,
        supported=True,
        actual_settings=actual,
        is_simulated=not actual,
        portfolio_applied=bool(portfolio_leverages),
        notice="" if actual else "模拟容量（需手动在 OKX 调整对应杠杆后生效，非当前即时委托上限）",
        admissible=actual
        and not r["reasons"]
        and r["minimum_open"] <= qty * target.px <= r["max_open"],
        max_usdt=(r["max_open"] / usd).quantize(CENT, rounding=ROUND_DOWN),
        initial_usd=r["projected_initial"],
        projected_mm=r["projected_mm"],
        current_mm=r["current_mm"],
        imr_pct=r["projected_imr_pct"],
        gross_leverage=r["projected_gross_leverage"],
        stress_mm=r["stress"]["standard"]["mm"],
        extreme_stress_mm=r["stress"]["extreme_up"]["mm"],
    )


async def assess(
    gateway,
    ledger,
    request,
    slippage,
    *,
    owner=None,
    preview_owner=None,
    compare=False,
    min_apr=None,
    max_borrow_apr=None,
    remaining_base=None,
    slice_base=None,
    allow_partial=False,
    parent_snipe_task_id=None,
    frame_snapshot=None,
    market_snipe=False,
    sampled_revision=None,
    renewal_orders=(),
    renewal_budget_usdt=None,
):
    state = ledger.snapshot()
    if renewal_orders and (not owner or not ledger.has_owner(owner)):
        raise AdmissionDenied("续期必须持有本任务已有预占")
    if frame_snapshot is None and sampled_revision is None:
        sampled_revision = state["revision"]
    if owner or preview_owner:
        conflict = ledger.symbol_conflict(
            request.symbol, owner=owner or preview_owner, parent_snipe_task_id=parent_snipe_task_id
        )
        if conflict:
            raise AdmissionDenied(conflict)
    if (
        request.direction == ArbDirection.NEGATIVE
        and request.symbol + "-USDT" not in await gateway.list_usdt_margin_markets()
    ):
        raise AdmissionDenied(f"{request.symbol} 不支持借币")
    if frame_snapshot is None:
        f, usd = await read_frame(gateway, request.symbol, request.direction, slippage,
                                  **({"market_snipe": True} if market_snipe else {}),
                                  **({"renewal_orders": renewal_orders} if renewal_orders else {}))
    else:
        f, usd = frame_snapshot
    if not renewal_orders and any((f.renewal_cash_credit_usd, f.renewal_borrow_credit_usd, f.renewal_imr_credit_usd)):
        raise AdmissionDenied("冻结额度回补仅适用于在线 Maker 续期")
    reasons = list(f.issues)
    reducing = bool(state["reducing"])
    if f.mm is not None:
        if owner and frame_snapshot is None:
            reducing = ledger.observe(f.mm, f.balance_ts or f.ts_ms, now_ms())
        else:
            reducing = f.mm < state["policy"].reduce
    if ledger.batch():
        reasons.append("上个双边减仓批次尚未通过实盘复核")
    if owner:
        conflict = ledger.symbol_conflict(
            request.symbol, owner=owner, parent_snipe_task_id=parent_snipe_task_id
        )
        if conflict:
            reasons.append(conflict)
    ev = Evaluator(f, request.symbol, request.direction, state["policy"])
    target = ev.target
    negative = request.direction == ArbDirection.NEGATIVE
    actual_net = target.funding_apr * (-1 if negative else 1) - (
        target.borrow_apr if negative else ZERO
    )
    # Net APR is informational only; never hard-reject user-initiated tasks in risk admission.
    round_trip_apr = 4 * target.fee * HUNDRED * 365 / 7
    actual_net -= round_trip_apr
    del min_apr, max_borrow_apr
    f = replace(f, issues=tuple(reasons))
    ev = Evaluator(f, request.symbol, request.direction, state["policy"])
    amount = request.amount_usdt * usd
    if remaining_base is not None:
        amount = max(amount, remaining_base * max(target.mark, target.px))
    other_marginal = ledger.other_reserved_marginal(
        owner=owner or preview_owner, parent_snipe_task_id=parent_snipe_task_id
    )
    other_reserved = other_marginal["notional_usd"]
    other_imr = other_marginal["imr_usd"]
    other_mmr = other_marginal["mmr_usd"]
    other_cash = other_marginal["cash_usd"]
    other_fees = other_marginal["fees_usd"]
    legacy_notional = other_marginal["legacy_notional_usd"]
    if legacy_notional > ZERO:
        base_proj = ev.project(ZERO)
        leg_proj = ev.project(legacy_notional)
        other_imr += max(ZERO, leg_proj.initial - base_proj.initial)
        other_mmr += max(ZERO, leg_proj.maintenance - base_proj.maintenance)
        if not negative:
            other_cash += legacy_notional
        other_fees += max(ZERO, leg_proj.fees)
    slice_usd = slice_base * target.px if slice_base is not None else None
    renewal_min_usd = renewal_budget_usdt * usd if renewal_budget_usdt is not None else ZERO
    if renewal_orders and slice_usd is not None:
        slice_usd = max(slice_usd, renewal_min_usd)
    r = await asyncio.to_thread(
        ev.report,
        ZERO if owner and slice_base is not None else amount,
        now_ms(),
        other_reserved_usd=other_reserved,
        other_inflight_imr_usd=other_imr,
        other_inflight_mmr_usd=other_mmr,
        other_inflight_cash_usd=other_cash,
        other_inflight_fees_usd=other_fees,
        slice_usd=slice_usd,
        actual_batch_usd=(slice_usd if (slice_usd is not None and not market_snipe) else None),
    )
    policy = state["policy"]
    r.update(
        symbol=request.symbol,
        direction=request.direction,
        currency="USD",
        usd_per_usdt=usd,
        valid=True,
        price_usdt=target.px / usd,
        step_usdt=f.step_usd / usd,
        minimum_usdt=f.minimum_usd / usd,
        net_carry_apr_pct=actual_net,
        borrow_apr_pct=target.borrow_apr,
        funding_apr_pct=target.funding_apr,
        borrow_leverage=target.spot_lever,
        perp_leverage=target.perp_lever,
        interest_base=target.accrued_interest,
        debt_base=target.debt,
        reserved_usd=state["total_reserved_usd"],
        reducing=bool(reducing),
        renewal_cash_credit_usd=f.renewal_cash_credit_usd,
        renewal_borrow_credit_usd=f.renewal_borrow_credit_usd,
        renewal_imr_credit_usd=f.renewal_imr_credit_usd,
    )
    r["max_open_usdt"] = (r["max_open"] / usd).quantize(CENT, rounding=ROUND_DOWN)
    r["complete_pairs"] = int(r["max_open_usdt"] / 1000)
    shortage = (
        f"{r['bottleneck']}：开仓额度不足；本次需 {request.amount_usdt} USDT，"
        f"同口径可批 {r['max_open_usdt']} USDT，其他任务预占 {other_reserved} USD"
    )
    if r["bottleneck"] == "exchange" and r.get("exchange_tier_limits"):
        shortage += "；" + "；".join(d["message"] for d in r["exchange_tier_limits"])
    if owner:
        if r["reasons"] or amount <= 0 or r["max_open"] <= 0:
            raise AdmissionDenied("；".join(r["reasons"]) or shortage)
        if amount <= r["max_open"]:
            if amount < r["minimum_open"]:
                raise AdmissionDenied("；".join(r["reasons"]) or f"{r['bottleneck']}：低于最小委托数量")
            admitted_usd = amount
            partial_admitted = False
        elif allow_partial and r["max_open"] >= max(r["minimum_open"], policy.min_partial_open_usd):
            admitted_usd = r["max_open"]
            partial_admitted = True
        else:
            raise AdmissionDenied("；".join(r["reasons"]) or shortage)
        if slice_base is not None:
            price = max(target.px, target.mark)
            if remaining_base and remaining_base > ZERO:
                price = max(price, request.amount_usdt * usd / remaining_base)
            immediate_cap = r.get("immediate_batch_cap_usd", admitted_usd)
            batch_budget_usd = admitted_usd if market_snipe else min(admitted_usd, immediate_cap)
            qty = min(slice_base, batch_budget_usd / price)
            step = f.step_usd / target.px
            if step:
                qty = truncate_to_step(qty, step)
            if qty <= ZERO or qty * target.px < f.minimum_usd:
                if not market_snipe and admitted_usd >= f.minimum_usd:
                    borrow_lim = r["constraints"].get("borrow")
                    depth_lim = r["constraints"].get("depth")
                    if borrow_lim is not None and borrow_lim < f.minimum_usd:
                        raise AdmissionDenied("交易所借币池瞬时可借余量不足，等待借币额度释放")
                    if depth_lim is not None and depth_lim < f.minimum_usd:
                        raise AdmissionDenied("当前盘口滑点内深度不足，等待盘口流动性恢复")
                raise AdmissionDenied("单批双腿数量无法满足最小下单量")
            if renewal_orders and (qty < slice_base or batch_budget_usd < renewal_min_usd):
                raise AdmissionDenied("续期额度不足以覆盖在线 Maker 预占")
            admitted_usd = max(qty * price, renewal_min_usd) if renewal_orders else qty * price
            if market_snipe:
                admitted_usd = amount
            r.update(approved_base=qty, step_base=step, minimum_base=f.minimum_usd/target.px)
        claim_base_proj = ev.project(ZERO)
        claim_after_proj = ev.project(admitted_usd)
        claim_imr = max(ZERO, claim_after_proj.initial - claim_base_proj.initial)
        claim_mmr = max(ZERO, claim_after_proj.maintenance - claim_base_proj.maintenance)
        claim_cash = admitted_usd if not negative else ZERO
        claim_fees = max(ZERO, claim_after_proj.fees)
        if not 0 <= now_ms() - f.ts_ms <= 20000:
            raise AdmissionDenied("账户或行情快照已过期")
        ledger.lock_executor(owner)
        try:
            ledger.claim(
                owner,
                admitted_usd,
                state["revision"],
                f.ts_ms,
                now_ms(),
                symbol=request.symbol,
                expected_other_reserved=other_reserved,
                parent_snipe_task_id=parent_snipe_task_id,
                imr_usd=claim_imr,
                mmr_usd=claim_mmr,
                cash_usd=claim_cash,
                fees_usd=claim_fees,
                sampled_revision=sampled_revision,
            )
        except Exception:
            if not ledger.has_owner(owner):
                ledger.unlock_executor(owner)
            raise
        admitted_usdt = admitted_usd / usd
        r.update(
            revision=state["revision"],
            reserved_usdt=admitted_usdt,
            admitted_open_usd=admitted_usd,
            admitted_open_usdt=admitted_usdt,
            partial_admitted=partial_admitted,
        )
    else:
        admitted_usd = min(amount, r["max_open"]) if amount > 0 else ZERO
        admitted_usdt = (admitted_usd / usd).quantize(CENT, rounding=ROUND_DOWN)
        r.update(
            admitted_open_usd=admitted_usd,
            admitted_open_usdt=admitted_usdt,
            partial_admitted=bool(amount > r["max_open"] > ZERO),
        )
    if compare:
        rem_base = (amount / target.px) if target.px > ZERO else ZERO
        lev_plan = await asyncio.to_thread(
            plan_portfolio_leverage,
            frame=f,
            policy=policy,
            target_symbol=request.symbol,
            target_direction=request.direction,
            planned_remaining_base=rem_base,
            planned_remaining_usd=amount,
            other_inflight_imr_usd=other_imr,
            other_inflight_mmr_usd=other_mmr,
            other_inflight_cash_usd=other_cash,
            other_inflight_fees_usd=other_fees,
        )
        r["leverage_plan"] = dict(
            summary=lev_plan.summary,
            buffer_multiplier=str(lev_plan.buffer_multiplier),
            used_tight_fallback=lev_plan.used_tight_fallback,
            total_releasable_imr_usd=lev_plan.total_releasable_imr_usd,
            net_imr_delta_usd=lev_plan.net_imr_delta_usd,
            avail_margin_max_open_after_plan_usd=(
                lev_plan.avail_margin_max_open_after_plan_usd / usd
            ).quantize(CENT, rounding=ROUND_DOWN),
            projected_mm_after_plan=lev_plan.projected_mm_after_plan,
            admissible_after_plan=lev_plan.admissible_after_plan,
            legs=[
                dict(
                    symbol=lp.symbol,
                    leg=lp.leg,
                    is_target=lp.is_target,
                    current_qty_base=lp.current_qty_base,
                    pending_target_base=lp.pending_target_base,
                    buffered_qty_base=lp.buffered_qty_base,
                    current_tier_index=lp.current_tier_index,
                    projected_tier_index=lp.projected_tier_index,
                    tier_end_base=lp.tier_end_base,
                    tier_end_usd=lp.tier_end_usd,
                    next_tier_headroom_base=lp.next_tier_headroom_base,
                    next_tier_headroom_usd=lp.next_tier_headroom_usd,
                    current_lever_headroom_base=lp.current_lever_headroom_base,
                    current_lever_headroom_usd=lp.current_lever_headroom_usd,
                    current_leverage=lp.current_leverage,
                    tier_max_leverage=lp.tier_max_leverage,
                    optimal_leverage=lp.optimal_leverage,
                    action=lp.action,
                    protected_by_pending_task=lp.protected_by_pending_task,
                    interest_buffer_applied=lp.interest_buffer_applied,
                    reason=lp.reason,
                )
                for lp in lev_plan.legs
            ],
        )
    if compare:
        combos = [(3, 3), (5, 3), (5, 5), (10, 5), (10, 10)]
        chosen = (
            request.perp_leverage or target.perp_lever,
            request.borrow_leverage or target.spot_lever,
        )
        carry = (
            request.funding_apr_pct if request.funding_apr_pct is not None else target.funding_apr
        )
        loan = request.borrow_apr_pct if request.borrow_apr_pct is not None else target.borrow_apr
        r["estimated_carry_apr_pct"] = (-carry - loan if negative else carry) - round_trip_apr
        r["comparison"] = []
        for combo in dict.fromkeys([chosen, *combos]):
            try:
                row = await asyncio.to_thread(
                    scenario,
                    f,
                    target,
                    request.direction,
                    state["policy"],
                    request,
                    usd,
                    tuple(map(D, combo)),
                )
            except ValueError as err:
                row = dict(perp=combo[0], borrow=combo[1], supported=False, reason=str(err))
            row["carry_apr_pct"] = r["estimated_carry_apr_pct"]
            r["comparison"].append(row)
    if not 0 <= now_ms() - f.ts_ms <= 20000:
        raise AdmissionDenied("账户或行情快照已过期")
    return r
