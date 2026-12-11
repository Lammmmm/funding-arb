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
):
    state = ledger.snapshot()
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
                                  **({"market_snipe": True} if market_snipe else {}))
    else:
        f, usd = frame_snapshot
    reasons = list(f.issues)
    reducing = bool(state["reducing"])
    if f.mm is not None:
        if owner and frame_snapshot is None:
            reducing = ledger.observe(f.mm, f.balance_ts or f.ts_ms, now_ms())
        else:
            reducing = f.mm < state["policy"].reduce or reducing and f.mm < state["policy"].recovery
    if ledger.batch():
        reasons.append("上个双边减仓批次尚未通过实盘复核")
    if reducing:
        reasons.append("减仓期间暂停开仓，等待达到恢复目标")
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
    # Amortise entry and exit on both legs over the scanner's seven-day holding assumption.
    round_trip_apr = 4 * target.fee * HUNDRED * 365 / 7
    actual_net -= round_trip_apr
    if min_apr is not None and actual_net <= max(ZERO, min_apr):
        reasons.append("扣除借币成本后资金费收益不足")
    if negative and max_borrow_apr is not None and target.borrow_apr > max_borrow_apr:
        reasons.append("借币利率超过任务上限")
    f = replace(f, issues=tuple(reasons))
    ev = Evaluator(f, request.symbol, request.direction, state["policy"])
    amount = request.amount_usdt * usd
    if remaining_base is not None:
        amount = max(amount, remaining_base * max(target.mark, target.px))
    other_reserved = ledger.other_reserved_usd(
        owner=owner or preview_owner, parent_snipe_task_id=parent_snipe_task_id
    )
    slice_usd = slice_base * target.px if slice_base is not None else None
    r = await asyncio.to_thread(
        ev.report,
        ZERO if owner and slice_base is not None else amount,
        now_ms(),
        other_reserved_usd=other_reserved,
        slice_usd=slice_usd,
        # symbol_conflict above and claim below enforce one owner per coin.
        # All other owners still consume shared account risk/margin capacity.
        **({"symbol_reserved_usd": ZERO, "paired_hedge_buffer": True} if market_snipe else {}),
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
    )
    r["max_open_usdt"] = (r["max_open"] / usd).quantize(CENT, rounding=ROUND_DOWN)
    r["complete_pairs"] = int(r["max_open_usdt"] / 1000)
    if owner:
        if r["reasons"] or amount <= 0 or r["max_open"] <= 0:
            raise AdmissionDenied("；".join(r["reasons"]) or (
                f"{r['bottleneck']}：开仓额度不足；本次需 {request.amount_usdt} USDT，"
                f"同口径可批 {r['max_open_usdt']} USDT，其他任务预占 {other_reserved} USD"
            ))
        if amount <= r["max_open"]:
            if amount < r["minimum_open"]:
                raise AdmissionDenied("；".join(r["reasons"]) or f"{r['bottleneck']}：低于最小委托数量")
            admitted_usd = amount
            partial_admitted = False
        elif allow_partial and r["max_open"] >= max(r["minimum_open"], policy.min_partial_open_usd):
            admitted_usd = r["max_open"]
            partial_admitted = True
        else:
            raise AdmissionDenied("；".join(r["reasons"]) or (
                f"{r['bottleneck']}：开仓额度不足；本次需 {request.amount_usdt} USDT，"
                f"同口径可批 {r['max_open_usdt']} USDT，其他任务预占 {other_reserved} USD"
            ))
        if slice_base is not None:
            price = max(target.px, target.mark)
            if remaining_base and remaining_base > ZERO:
                price = max(price, request.amount_usdt * usd / remaining_base)
            qty = min(slice_base, admitted_usd / price)
            step = f.step_usd / target.px
            if step:
                qty = truncate_to_step(qty, step)
            if qty <= ZERO or qty * target.px < f.minimum_usd:
                raise AdmissionDenied("单批双腿数量无法满足最小下单量")
            admitted_usd = qty * price
            if market_snipe:
                # The slice describes the worst simultaneous single-leg shock;
                # this pipeline's durable budget must cover all its entries
                # since the cached account frame, including paired fills.
                admitted_usd = amount
            r.update(approved_base=qty, step_base=step, minimum_base=f.minimum_usd/target.px)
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
