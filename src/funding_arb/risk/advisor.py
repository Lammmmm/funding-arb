"""Read-only capital efficiency auditor and tier-aware leverage advisor (Decimal only)."""

import asyncio
from dataclasses import replace
from decimal import ROUND_DOWN, Decimal

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.v2 import CENT, HUNDRED, ONE, ZERO, Coin, Evaluator, Frame, RiskPolicy, Tier

D = Decimal


def _tier_index_at(tiers: tuple[Tier, ...], qty: Decimal) -> tuple[int, Tier]:
    for idx, tier in enumerate(tiers, start=1):
        if qty <= tier.end:
            return idx, tier
    raise ValueError("position exceeds published tiers")


def _recommended_leg_leverages(coin: Coin) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """Return `(rec_perp, rec_spot, tier_max_perp, tier_max_spot)` staying within current OKX tiers."""
    p_idx, p_tier = _tier_index_at(coin.perp_tiers, abs(coin.perp))
    m_idx, m_tier = _tier_index_at(coin.margin_tiers, coin.debt)
    del p_idx

    tier_max_perp = D(max(1, min(int(p_tier.max_leverage), 10)))
    rec_perp = tier_max_perp

    tier_max_spot = D(max(1, min(int(m_tier.max_leverage), int(coin.market_borrow_lever or m_tier.max_leverage), 10)))
    if m_idx > 1 and (m_tier.max_leverage - tier_max_spot) < D("0.5") and int(tier_max_spot) > 1:
        rec_spot = D(int(tier_max_spot) - 1)
    else:
        rec_spot = tier_max_spot
    return rec_perp, rec_spot, tier_max_perp, tier_max_spot


def _evaluate_portfolio_plan(
    *,
    plan_id: str,
    title: str,
    frame: Frame,
    policy: RiskPolicy,
    eval_symbol: str,
    target_direction: ArbDirection,
    planned_add_usdt: Decimal,
    usd_per_usdt: Decimal,
    lev_map: dict[str, tuple[Decimal, Decimal]],
    ts_ms: int,
) -> dict:
    new_coins: list[Coin] = []
    imr_diff = ZERO
    leverage_changes: list[dict] = []

    for c in frame.coins:
        new_p, new_s = lev_map.get(c.symbol, (c.perp_lever, c.spot_lever))
        if abs(c.perp) > 0:
            p_tier = _tier_index_at(c.perp_tiers, abs(c.perp))[1]
            if new_p > p_tier.max_leverage:
                new_p = D(max(1, int(p_tier.max_leverage)))
        if c.debt > 0:
            m_tier = _tier_index_at(c.margin_tiers, c.debt)[1]
            if new_s > m_tier.max_leverage:
                new_s = D(max(1, int(m_tier.max_leverage)))

        if new_p != c.perp_lever and (abs(c.perp) > 0 or c.symbol == eval_symbol):
            leverage_changes.append(
                dict(
                    symbol=c.symbol,
                    leg="perp",
                    from_leverage=c.perp_lever,
                    to_leverage=new_p,
                )
            )
        if new_s != c.spot_lever and (
            c.debt > 0 or (c.symbol == eval_symbol and target_direction == ArbDirection.NEGATIVE)
        ):
            leverage_changes.append(
                dict(
                    symbol=c.symbol,
                    leg="margin",
                    from_leverage=c.spot_lever,
                    to_leverage=new_s,
                )
            )

        sim_c = replace(c, perp_lever=new_p, spot_lever=new_s)
        old_m = c.margins(c.debt, c.perp, c.px, c.mark)
        new_m = sim_c.margins(c.debt, c.perp, c.px, c.mark)
        imr_diff += new_m[1] - old_m[1]
        new_coins.append(sim_c)

    is_current = not leverage_changes
    sim_imr = max(ZERO, frame.imr + imr_diff)
    sim_avail = frame.available - imr_diff
    released_imr = frame.imr - sim_imr

    target_coin = next(c for c in new_coins if c.symbol == eval_symbol)
    sim_exchange_cap = frame.exchange_cap
    sim_borrow_cap = frame.borrow_cap
    if not is_current:
        sim_exchange_cap = (
            frame.order_size_cap_usd
            if frame.order_size_cap_usd is not None
            else max(frame.exchange_cap, target_coin.perp_tiers[-1].end * target_coin.px)
        )
        if (
            target_direction == ArbDirection.NEGATIVE
            and frame.borrow_limit_source == "account_margin"
        ):
            sim_borrow_cap = max(ZERO, sim_avail) * target_coin.spot_lever
            if frame.borrow_surplus_usd is not None:
                sim_borrow_cap = min(sim_borrow_cap, frame.borrow_surplus_usd)

    sim_frame = replace(
        frame,
        coins=tuple(new_coins),
        imr=sim_imr,
        available=sim_avail,
        exchange_cap=sim_exchange_cap,
        borrow_cap=sim_borrow_cap,
    )
    ev = Evaluator(sim_frame, eval_symbol, target_direction, policy)
    paired_total = sum(ev.paired_values().values(), ZERO)
    stress_zero = ev.stress(ZERO, ("standard", "medium", "extreme_up"))
    r = ev.report(planned_add_usdt * usd_per_usdt, ts_ms)
    max_add_usdt = (r["max_open"] / usd_per_usdt).quantize(CENT, rounding=ROUND_DOWN)
    projected_paired_usd = paired_total + r["max_open"]

    return dict(
        plan_id=plan_id,
        title=title,
        is_current=is_current,
        manual_action_required=not is_current,
        notice=(
            ""
            if is_current
            else "模拟容量（需手动在 OKX 调整对应杠杆后生效，非当前即时委托上限）"
        ),
        leverage_changes=leverage_changes,
        imr_usd=sim_imr.quantize(CENT),
        imr_pct=(sim_imr * HUNDRED / frame.equity).quantize(CENT) if frame.equity > 0 else None,
        avail_eq_usd=sim_avail.quantize(CENT),
        released_imr_usd=released_imr.quantize(CENT),
        static_mm=frame.mm,
        stress_standard_mm=stress_zero["standard"]["mm"],
        stress_medium_mm=stress_zero["medium"]["mm"],
        stress_extreme_up_mm=stress_zero["extreme_up"]["mm"],
        max_additional_usdt=max_add_usdt,
        projected_total_paired_usd=projected_paired_usd.quantize(CENT),
        projected_capital_utilization=(
            (projected_paired_usd / frame.equity).quantize(CENT) if frame.equity > 0 else None
        ),
        bottleneck=r["bottleneck"],
        limit_origin=r["limit_origin"],
    )


def analyze_capital_efficiency(
    frame: Frame,
    policy: RiskPolicy,
    *,
    usd_per_usdt: Decimal = ONE,
    target_symbol: str | None = None,
    target_direction: ArbDirection = ArbDirection.NEGATIVE,
    planned_add_usdt: Decimal = D("1000"),
    now_ts_ms: int | None = None,
) -> dict:
    """Audit existing positions' IMR efficiency, unhedged residuals, and leverage plans."""
    if not frame.coins:
        raise ValueError("账户快照缺少币种明细")
    if frame.equity <= 0:
        raise ValueError("账户有效权益必须为正")

    ts_ms = now_ts_ms if now_ts_ms is not None else frame.ts_ms
    eval_symbol = (target_symbol or frame.coins[0].symbol).strip().upper()
    if eval_symbol not in {c.symbol for c in frame.coins}:
        eval_symbol = frame.coins[0].symbol

    ev_cur = Evaluator(frame, eval_symbol, target_direction, policy)
    before = ev_cur.project(ZERO)
    paired_map = ev_cur.paired_values()
    paired_total = sum(paired_map.values(), ZERO)

    legs_audit: list[dict] = []
    unhedged_alerts: list[dict] = []
    rec_map: dict[str, tuple[Decimal, Decimal]] = {}
    tier_max_map: dict[str, tuple[Decimal, Decimal]] = {}
    perp_only_map: dict[str, tuple[Decimal, Decimal]] = {}
    coin_release_rec: dict[str, Decimal] = {}

    total_releasable_rec = ZERO
    total_releasable_tier_max = ZERO

    for c in frame.coins:
        rec_p, rec_s, max_p, max_s = _recommended_leg_leverages(c)
        rec_map[c.symbol] = (rec_p, rec_s)
        tier_max_map[c.symbol] = (max_p, max_s)
        perp_only_map[c.symbol] = (rec_p, c.spot_lever)

        coin_rel = ZERO
        if c.debt > 0:
            m_idx, m_tier = _tier_index_at(c.margin_tiers, c.debt)
            debt_usd = c.debt * c.px
            actual_imr = debt_usd * max(m_tier.im, ONE / c.spot_lever)
            tier_min_imr = debt_usd * m_tier.im
            rec_imr = debt_usd * max(m_tier.im, ONE / rec_s)
            max_imr = debt_usd * max(m_tier.im, ONE / max_s)
            rel_rec = max(ZERO, actual_imr - rec_imr)
            rel_max = max(ZERO, actual_imr - max_imr)
            coin_rel += rel_rec
            total_releasable_rec += rel_rec
            total_releasable_tier_max += rel_max
            legs_audit.append(
                dict(
                    symbol=c.symbol,
                    leg="margin_debt",
                    leg_label="现货杠杆负债",
                    qty_base=-c.debt,
                    notional_usd=debt_usd.quantize(CENT),
                    current_leverage=c.spot_lever,
                    tier_index=m_idx,
                    tier_end_usd=(m_tier.end * c.px).quantize(CENT),
                    tier_max_leverage=m_tier.max_leverage,
                    tier_imr_pct=(m_tier.im * HUNDRED).quantize(CENT),
                    tier_mmr_pct=(m_tier.mm * HUNDRED).quantize(CENT),
                    recommended_leverage=rec_s,
                    tier_safe_max_leverage=max_s,
                    actual_imr_usd=actual_imr.quantize(CENT),
                    tier_min_imr_usd=tier_min_imr.quantize(CENT),
                    actual_mmr_usd=(debt_usd * m_tier.mm).quantize(CENT),
                    releasable_imr_recommended_usd=rel_rec.quantize(CENT),
                    releasable_imr_tier_max_usd=rel_max.quantize(CENT),
                )
            )

        if abs(c.perp) > 0:
            p_idx, p_tier = _tier_index_at(c.perp_tiers, abs(c.perp))
            perp_usd = abs(c.perp) * c.mark
            actual_imr = perp_usd * max(p_tier.im, ONE / c.perp_lever)
            tier_min_imr = perp_usd * p_tier.im
            rec_imr = perp_usd * max(p_tier.im, ONE / rec_p)
            max_imr = perp_usd * max(p_tier.im, ONE / max_p)
            rel_rec = max(ZERO, actual_imr - rec_imr)
            rel_max = max(ZERO, actual_imr - max_imr)
            coin_rel += rel_rec
            total_releasable_rec += rel_rec
            total_releasable_tier_max += rel_max
            legs_audit.append(
                dict(
                    symbol=c.symbol,
                    leg="perp",
                    leg_label="永续合约",
                    qty_base=c.perp,
                    notional_usd=perp_usd.quantize(CENT),
                    current_leverage=c.perp_lever,
                    tier_index=p_idx,
                    tier_end_usd=(p_tier.end * c.mark).quantize(CENT),
                    tier_max_leverage=p_tier.max_leverage,
                    tier_imr_pct=(p_tier.im * HUNDRED).quantize(CENT),
                    tier_mmr_pct=(p_tier.mm * HUNDRED).quantize(CENT),
                    recommended_leverage=rec_p,
                    tier_safe_max_leverage=max_p,
                    actual_imr_usd=actual_imr.quantize(CENT),
                    tier_min_imr_usd=tier_min_imr.quantize(CENT),
                    actual_mmr_usd=(perp_usd * p_tier.mm).quantize(CENT),
                    releasable_imr_recommended_usd=rel_rec.quantize(CENT),
                    releasable_imr_tier_max_usd=rel_max.quantize(CENT),
                )
            )

        if coin_rel > 0:
            coin_release_rec[c.symbol] = coin_rel

        net_base = c.spot + c.perp
        net_usd = net_base * c.px
        threshold_usd = max(D("10"), frame.equity * D("0.01"))
        if abs(net_usd) > threshold_usd:
            unhedged_alerts.append(
                dict(
                    symbol=c.symbol,
                    spot_base=c.spot,
                    perp_base=c.perp,
                    debt_base=c.debt,
                    net_delta_base=net_base,
                    net_delta_usd=net_usd.quantize(CENT),
                    message=(
                        f"{c.symbol} 存在未对冲单边残差 {net_base} {c.symbol} "
                        f"(约 {net_usd:.2f} USD)，建议优先平齐或补齐敞口"
                    ),
                )
            )

    single_coin_map = {c.symbol: (c.perp_lever, c.spot_lever) for c in frame.coins}
    if coin_release_rec:
        top_coin = max(coin_release_rec, key=coin_release_rec.get)
        single_coin_map[top_coin] = rec_map[top_coin]

    current_map = {c.symbol: (c.perp_lever, c.spot_lever) for c in frame.coins}
    plans = [
        _evaluate_portfolio_plan(
            plan_id="current",
            title="现状（不调杠杆）",
            frame=frame,
            policy=policy,
            eval_symbol=eval_symbol,
            target_direction=target_direction,
            planned_add_usdt=planned_add_usdt,
            usd_per_usdt=usd_per_usdt,
            lev_map=current_map,
            ts_ms=ts_ms,
        ),
        _evaluate_portfolio_plan(
            plan_id="single_coin_fix",
            title="单币优化（优先修正最大冗余币种）",
            frame=frame,
            policy=policy,
            eval_symbol=eval_symbol,
            target_direction=target_direction,
            planned_add_usdt=planned_add_usdt,
            usd_per_usdt=usd_per_usdt,
            lev_map=single_coin_map,
            ts_ms=ts_ms,
        ),
        _evaluate_portfolio_plan(
            plan_id="perp_only_10x",
            title="仅调永续杠杆至阶梯推荐（借币维持现状）",
            frame=frame,
            policy=policy,
            eval_symbol=eval_symbol,
            target_direction=target_direction,
            planned_add_usdt=planned_add_usdt,
            usd_per_usdt=usd_per_usdt,
            lev_map=perp_only_map,
            ts_ms=ts_ms,
        ),
        _evaluate_portfolio_plan(
            plan_id="balanced_recommended",
            title="全组合均衡推荐（严守阶梯上限且留安全余量）",
            frame=frame,
            policy=policy,
            eval_symbol=eval_symbol,
            target_direction=target_direction,
            planned_add_usdt=planned_add_usdt,
            usd_per_usdt=usd_per_usdt,
            lev_map=rec_map,
            ts_ms=ts_ms,
        ),
        _evaluate_portfolio_plan(
            plan_id="tier_ceiling_safe",
            title="全组合阶梯上限试算（最多 10 倍）",
            frame=frame,
            policy=policy,
            eval_symbol=eval_symbol,
            target_direction=target_direction,
            planned_add_usdt=planned_add_usdt,
            usd_per_usdt=usd_per_usdt,
            lev_map=tier_max_map,
            ts_ms=ts_ms,
        ),
    ]

    return dict(
        valid=True,
        read_only=True,
        auto_mutate_leverage=False,
        target_symbol=eval_symbol,
        target_direction=target_direction.value,
        ts_ms=frame.ts_ms,
        usd_per_usdt=usd_per_usdt,
        summary=dict(
            equity_usd=frame.equity.quantize(CENT),
            imr_usd=frame.imr.quantize(CENT),
            imr_pct=(frame.imr * HUNDRED / frame.equity).quantize(CENT),
            avail_eq_usd=frame.available.quantize(CENT),
            mmr_usd=frame.mmr.quantize(CENT),
            official_mm=frame.mm,
            paired_notional_usd=paired_total.quantize(CENT),
            gross_notional_usd=before.gross.quantize(CENT),
            net_delta_usd=before.delta.quantize(CENT),
            paired_leverage=(paired_total / frame.equity).quantize(CENT),
            gross_leverage=(before.gross / frame.equity).quantize(CENT),
            net_delta_leverage=(abs(before.delta) / frame.equity).quantize(CENT),
            releasable_imr_recommended_usd=total_releasable_rec.quantize(CENT),
            releasable_imr_tier_max_usd=total_releasable_tier_max.quantize(CENT),
        ),
        legs=legs_audit,
        unhedged_alerts=unhedged_alerts,
        plans=plans,
    )


async def run_capital_efficiency_advisor(
    gateway,
    ledger,
    *,
    symbol: str | None = None,
    direction: ArbDirection = ArbDirection.NEGATIVE,
    amount_usdt: Decimal = D("1000"),
    slippage_bps: Decimal = D("20"),
) -> dict:
    """Fetch read-only live OKX account state and compute capital efficiency recommendations."""
    sym = symbol.strip().upper() if symbol else None
    if not sym:
        get_pos = getattr(gateway, "get_all_swap_positions", None)
        if callable(get_pos):
            positions = await get_pos()
            active = next((p for p in positions if p.position_base != 0), None)
            if active is not None:
                sym = active.base_ccy.strip().upper()
        if not sym:
            sym = "BTC"
    frame, usd = await read_frame(gateway, sym, direction, slippage_bps)
    policy = ledger.snapshot()["policy"]
    report = await asyncio.to_thread(
        analyze_capital_efficiency, frame,
        policy,
        usd_per_usdt=usd,
        target_symbol=sym,
        target_direction=direction,
        planned_add_usdt=amount_usdt,
        now_ts_ms=now_ms(),
    )
    if not 0 <= now_ms() - frame.ts_ms <= 20000:
        raise ValueError("资金效率试算的账户快照已过期")
    return report
