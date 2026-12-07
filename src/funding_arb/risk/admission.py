"""Shared dashboard and live Maker admission. Simulation never changes exchange settings."""

import asyncio
from dataclasses import replace
from decimal import ROUND_DOWN, Decimal
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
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


def scenario(frame, target, direction, policy, payload, usd, leverage):
    perp, spot = leverage
    qty = payload.amount_usdt * usd / target.px
    negative = direction == ArbDirection.NEGATIVE
    p_tier = tier_at(target.perp_tiers, abs(target.perp) + qty)
    s_tier = tier_at(target.margin_tiers, target.debt + (qty if negative else ZERO))
    if perp > p_tier.max_leverage or negative and spot > s_tier.max_leverage:
        return dict(perp=perp, borrow=spot, supported=False, reason="超过交易所该档杠杆上限")
    simulated = replace(target, perp_lever=perp, spot_lever=spot)
    old = target.margins(target.debt, target.perp, target.px, target.mark)
    new = simulated.margins(target.debt, target.perp, target.px, target.mark)
    diff = new[1] - old[1]
    f = replace(
        frame,
        coins=tuple(simulated if c.symbol == target.symbol else c for c in frame.coins),
        imr=max(ZERO, frame.imr + diff),
        available=frame.available - diff,
    )
    ev = Evaluator(f, target.symbol, direction, policy)
    r = ev.report(payload.amount_usdt * usd, now_ms())
    actual = leverage == (target.perp_lever, target.spot_lever)
    return dict(
        perp=perp,
        borrow=spot,
        supported=True,
        actual_settings=actual,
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
    )


async def assess(
    gateway,
    ledger,
    request,
    slippage,
    *,
    owner=None,
    compare=False,
    min_apr=None,
    max_borrow_apr=None,
    remaining_base=None,
    slice_base=None,
):
    state = ledger.snapshot()
    if owner and state["owner"] not in (None, owner):
        raise AdmissionDenied("其他任务已预占账户资金")
    if (
        request.direction == ArbDirection.NEGATIVE
        and request.symbol + "-USDT" not in await gateway.list_usdt_margin_markets()
    ):
        raise AdmissionDenied(f"{request.symbol} 不支持借币")
    f, usd = await read_frame(gateway, request.symbol, request.direction, slippage)
    reasons = list(f.issues)
    reducing = bool(state["reducing"])
    if f.mm is not None:
        if owner:
            reducing = ledger.observe(f.mm, f.balance_ts or f.ts_ms, now_ms())
        else:
            reducing = f.mm < state["policy"].reduce or reducing and f.mm < state["policy"].recovery
    if ledger.batch():
        reasons.append("上个双边减仓批次尚未通过实盘复核")
    if reducing:
        reasons.append("减仓期间暂停开仓，等待达到恢复目标")
    if state["owner"] and state["owner"] != owner:
        reasons.append("全局资金已由另一个未结算任务预占")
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
    r = await asyncio.to_thread(ev.report, amount, now_ms())
    r.update(
        symbol=request.symbol,
        direction=request.direction,
        currency="USD",
        usd_per_usdt=usd,
        valid=True,
        net_carry_apr_pct=actual_net,
        borrow_apr_pct=target.borrow_apr,
        funding_apr_pct=target.funding_apr,
        borrow_leverage=target.spot_lever,
        perp_leverage=target.perp_lever,
        interest_base=target.accrued_interest,
        debt_base=target.debt,
        reserved_usd=state["reserved_usd"],
        reducing=bool(reducing),
    )
    r["max_open_usdt"] = (r["max_open"] / usd).quantize(CENT, rounding=ROUND_DOWN)
    r["complete_pairs"] = int(r["max_open_usdt"] / 1000)
    if owner:
        if r["reasons"] or amount <= 0 or not r["minimum_open"] <= amount <= r["max_open"]:
            raise AdmissionDenied("；".join(r["reasons"]) or f"{r['bottleneck']}：开仓额度不足")
        if slice_base is not None and slice_base * target.px < r["minimum_open"]:
            raise AdmissionDenied("单批双腿数量无法满足最小下单量或组合集中度")
        ledger.lock_executor(owner)
        try:
            ledger.claim(owner, amount, state["revision"], f.ts_ms, now_ms())
        except Exception:
            if ledger.snapshot()["owner"] != owner:
                ledger.unlock_executor()
            raise
        r.update(revision=state["revision"], reserved_usdt=request.amount_usdt)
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
