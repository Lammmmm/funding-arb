"""V2 Telegram / Multi-channel Arbitrage Alert Dispatcher & Daily Report Builder."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import time
from typing import Any

from funding_arb.core.types import now_ms
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.monitor.push_center import PushCenter

_ZERO = Decimal("0")
_DAY_MS = 86_400_000
_BEIJING_OFFSET_MS = 28_800_000


def previous_beijing_day_window(ref_ts_ms: int) -> tuple[int, int]:
    """UTC millisecond bounds [start, end) of the previous Beijing calendar day."""
    end = ((ref_ts_ms + _BEIJING_OFFSET_MS) // _DAY_MS) * _DAY_MS - _BEIJING_OFFSET_MS
    return end - _DAY_MS, end


class ArbitrageAlertDispatcher:
    """
    Dispatches all 12 Section XI arbitrage lifecycle alerts with per-key cooldown
    and strict anti-spam suppression (never pushes ordinary zero-quota borrow failures).
    """

    def __init__(
        self,
        notifier: BaseNotifier | None = None,
        *,
        default_cooldown_sec: float = 300.0,
    ) -> None:
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self.default_cooldown_sec = default_cooldown_sec
        self._last_sent_mono: dict[str, float] = {}

    def _can_send(self, key: str, cooldown_sec: float | None = None) -> bool:
        now = time.monotonic()
        cd = self.default_cooldown_sec if cooldown_sec is None else cooldown_sec
        prev = self._last_sent_mono.get(key)
        if prev is not None and (now - prev) < cd:
            return False
        self._last_sent_mono[key] = now
        return True

    async def notify_event(
        self,
        event_type: str,
        title: str,
        message: str,
        *,
        severity: AlertSeverity = AlertSeverity.INFO,
        dedup_key: str | None = None,
        cooldown_sec: float | None = None,
    ) -> bool:
        """
        Send an alert unless suppressed (e.g. ordinary `snipe_missed` / zero-quota polling).
        Returns True if dispatched.
        """
        if event_type in {"snipe_missed", "borrow_zero_poll", "ordinary_borrow_miss"}:
            return False
        key = dedup_key or f"{event_type}:{title}"
        if not self._can_send(key, cooldown_sec=cooldown_sec):
            return False
        stamp = self._last_sent_mono[key]
        try:
            if isinstance(self.notifier, PushCenter):
                await self.notifier.event(event_type, title, message, severity)
            else:
                await self.notifier.send_alert(title=title, message=message, severity=severity)
        except Exception:
            if self._last_sent_mono.get(key) == stamp:
                self._last_sent_mono.pop(key, None)
            raise
        return True

    async def notify_high_yield_opportunity(
        self, symbol: str, conservative_apr_pct: Decimal, executable_usdt: Decimal
    ) -> bool:
        return await self.notify_event(
            "high_yield_opportunity",
            f"发现高收益可执行套利: {symbol}",
            f"保守净年化 {conservative_apr_pct:.2f}% | 当前可执行规模 {executable_usdt:.2f} USDT",
            severity=AlertSeverity.INFO,
            dedup_key=f"high_yield:{symbol}",
            cooldown_sec=1800.0,
        )

    async def notify_snipe_milestone(self, ccy: str, milestone: str, detail: str) -> bool:
        return await self.notify_event(
            f"snipe_{milestone}",
            f"抢币进度通知 [{ccy}] {milestone}",
            detail,
            severity=AlertSeverity.INFO,
            dedup_key=f"snipe:{ccy}:{milestone}",
            cooldown_sec=10.0,
        )

    async def notify_borrow_spike(self, ccy: str, apr_pct: Decimal, limit_pct: Decimal) -> bool:
        return await self.notify_event(
            "borrow_spike",
            f"借币利率异常上涨: {ccy}",
            f"当前借币年化 {apr_pct:.2f}% > 阈值 {limit_pct:.2f}%",
            severity=AlertSeverity.WARNING,
            dedup_key=f"borrow_spike:{ccy}",
        )

    async def notify_basis_abnormal(self, symbol: str, basis_pct: Decimal) -> bool:
        return await self.notify_event(
            "basis_abnormal",
            f"基差异常扩大: {symbol}",
            f"当前合约-现货基差 {basis_pct:.2f}%",
            severity=AlertSeverity.WARNING,
            dedup_key=f"basis:{symbol}",
        )

    async def notify_hedge_failure(self, symbol: str, detail: str) -> bool:
        return await self.notify_event(
            "hedge_failure",
            f"双腿对冲异常/失败: {symbol}",
            detail,
            severity=AlertSeverity.CRITICAL,
            dedup_key=f"hedge_fail:{symbol}",
            cooldown_sec=30.0,
        )

    async def notify_forced_repay_or_adl(self, ccy: str, detail: str) -> bool:
        return await self.notify_event(
            "forced_repay_or_adl",
            f"强制还币/ADL/强平风险警报: {ccy}",
            detail,
            severity=AlertSeverity.CRITICAL,
            dedup_key=f"adl:{ccy}",
            cooldown_sec=30.0,
        )

    async def notify_restart_recovery(self, detail: str) -> bool:
        return await self.notify_event(
            "restart_recovery",
            "套利系统重启与状态对账恢复",
            detail,
            severity=AlertSeverity.INFO,
            cooldown_sec=10.0,
        )

    async def notify_closed_and_repaid(self, ccy: str, detail: str) -> bool:
        return await self.notify_event(
            "closed_and_repaid",
            f"平仓并还清全部负债: {ccy}",
            detail,
            severity=AlertSeverity.INFO,
            dedup_key=f"closed:{ccy}",
            cooldown_sec=10.0,
        )


def build_daily_arbitrage_report(
    *,
    account_equity_usd: Decimal | None,
    margin_ratio: Decimal | None,
    safety_level: str,
    positions: list[Any],
    realized_funding_usd: Decimal | None = _ZERO,
    realized_interest_usd: Decimal | None = _ZERO,
    trading_cost_usd: Decimal | None = _ZERO,
    basis_pnl_usd: Decimal | None = _ZERO,
    data_note: str = "",
    venue: str = "OKX",
    period_start_ts_ms: int | None = None,
    period_end_ts_ms: int | None = None,
    generated_ts_ms: int | None = None,
    cashflow_breakdown: dict[str, Decimal | None] | None = None,
    per_coin: list[dict[str, Any]] | None = None,
    risk_reasons: list[str] | None = None,
    available_margin_usd: str | None = None,
    arb_leverage: str | None = None,
    net_delta_usd: str | None = None,
    imr_utilization_pct: str | None = None,
    total_arb_notional_usd: str | None = None,
    weighted_net_apr_pct: str | None = None,
    mm_floor: Decimal | str | None = Decimal("5.0"),
    mm_headroom_mmr_usd: Decimal | str | None = None,
    mm_headroom_arb_usdt: Decimal | str | None = None,
    mm_headroom_mmr_rate_pct: Decimal | str | None = None,
    mm_headroom_source_label: str = "按当前持仓均MMR",
) -> dict[str, Any]:
    """Keep period carry income separate from lifetime, unrealized position basis PnL.

    The return ratios use current equity, explicitly labeled as references rather
    than cash-flow-adjusted account ROE. Missing sources never become zero.
    """
    generated = now_ms() if generated_ts_ms is None else generated_ts_ms
    default_start, default_end = previous_beijing_day_window(generated)
    end = default_end if period_end_ts_ms is None else period_end_ts_ms
    start = default_start if period_start_ts_ms is None else period_start_ts_ms
    if start >= end:
        raise ValueError("日报统计起点必须早于终点")
    net_profit = (
        realized_funding_usd - realized_interest_usd - trading_cost_usd
        if all(
            value is not None
            for value in (realized_funding_usd, realized_interest_usd, trading_cost_usd)
        )
        else None
    )
    roe_pct = (
        net_profit / account_equity_usd * Decimal("100")
        if net_profit is not None and account_equity_usd is not None and account_equity_usd > _ZERO
        else None
    )
    annualized_roe_pct = (
        roe_pct * Decimal("365") * Decimal(86_400_000) / Decimal(end - start)
        if roe_pct is not None
        else None
    )
    flow_keys = (
        "funding_income",
        "fee_rebate",
        "interest_refund",
        "funding_expense",
        "interest_expense",
        "fee_expense",
    )
    breakdown = {key: (cashflow_breakdown or {}).get(key) for key in flow_keys}
    total_income = (
        sum((breakdown[key] for key in flow_keys[:3]), _ZERO)
        if all(breakdown[key] is not None for key in flow_keys[:3])
        else None
    )
    total_expense = (
        sum((breakdown[key] for key in flow_keys[3:]), _ZERO)
        if all(breakdown[key] is not None for key in flow_keys[3:])
        else None
    )

    def to_dec(raw: Any) -> Decimal | None:
        if raw is None or raw == "" or isinstance(raw, (bool, float)):
            return None
        try:
            d = Decimal(str(raw))
        except Exception:
            return None
        return d if d.is_finite() else None

    def value(v: Decimal | None, digits: int = 4) -> str | None:
        return f"{(_ZERO if v == _ZERO else v):.{digits}f}" if v is not None else None

    def fmt_num(v: Decimal | None, *, digits: int = 2, signed: bool = False, adaptive: bool = False) -> str:
        if v is None:
            return "未获取"
        eff_digits = digits
        if adaptive and _ZERO < abs(v) < Decimal("0.01"):
            eff_digits = 4
        step = Decimal("1") if eff_digits == 0 else Decimal(f"1e-{eff_digits}")
        q = v.quantize(step)
        if q == _ZERO:
            q = _ZERO
        return f"{q:+,.{eff_digits}f}" if signed else f"{q:,.{eff_digits}f}"

    def negative(v: Decimal | None) -> Decimal | None:
        return -v if v is not None else None

    def stamp(ts: int) -> str:
        return (
            datetime.fromtimestamp(ts // 1000, tz=timezone.utc)
            .astimezone(timezone(timedelta(hours=8)))
            .strftime("%Y-%m-%d %H:%M:%S")
        )

    def fmt_duration(opened_ts_ms: Any, holding_hours: Any = None) -> str:
        elapsed_ms: int | None = None
        if isinstance(opened_ts_ms, int) and 0 < opened_ts_ms <= generated:
            elapsed_ms = generated - opened_ts_ms
        else:
            hrs = to_dec(holding_hours)
            if hrs is not None and hrs >= _ZERO:
                elapsed_ms = int(hrs * Decimal("3600000"))
        if elapsed_ms is None:
            return "时长未知"
        total_mins = elapsed_ms // 60_000
        days, rem_mins = divmod(total_mins, 1440)
        hours, mins = divmod(rem_mins, 60)
        if days > 0:
            return f"{days}天{hours}小时" if hours > 0 else f"{days}天"
        if hours > 0:
            return f"{hours}小时{mins}分" if mins > 0 else f"{hours}小时"
        if mins > 0:
            return f"{mins}分钟"
        return "1分钟内"

    labels = {
        "safe": "安全",
        "normal": "安全",
        "cautious": "谨慎",
        "warning": "预警",
        "danger": "危险",
        "reduce": "需减仓",
        "critical": "紧急",
        "emergency": "紧急",
        "unknown": "未确认",
    }
    missing = [
        name
        for name, v in [
            ("资金费账单", realized_funding_usd),
            ("借息账单", realized_interest_usd),
            ("成交手续费", trading_cost_usd),
            ("持仓开仓基差或实时价格", basis_pnl_usd),
        ]
        if v is None
    ]
    notes = [data_note] if data_note else []
    if missing:
        notes.append("未确认：" + "、".join(missing))
    if account_equity_usd is None or account_equity_usd <= _ZERO:
        notes.append("账户权益缺失或非正，收益率不计算")
    if total_income is None or total_expense is None:
        notes.append("逐笔收支明细不完整，收入或支出合计未确认")

    # 1. Block 1: Yesterday net profit & active contributors
    roe_parts = []
    if roe_pct is not None:
        roe_parts.append(f"日化 {fmt_num(roe_pct, digits=2, adaptive=True)}%")
    if annualized_roe_pct is not None:
        roe_parts.append(f"年化 {fmt_num(annualized_roe_pct, digits=2)}%")
    roe_suffix = f"（{'｜'.join(roe_parts)}）" if roe_parts else ""

    lines = [
        f"📊 {venue.upper()} 套利日报｜{stamp(start)[:10]}（北京时间）",
        "",
        f"💰 昨日净赚：{fmt_num(net_profit, digits=2, signed=True, adaptive=True) + ' USDT' if net_profit is not None else '未获取'}{roe_suffix}",
        "收支："
        f"资金费 {fmt_num(realized_funding_usd, digits=2, signed=True, adaptive=True)}｜"
        f"借息 {fmt_num(negative(realized_interest_usd), digits=2, signed=True, adaptive=True)}｜"
        f"手续费 {fmt_num(negative(trading_cost_usd), digits=2, signed=True, adaptive=True)}",
    ]

    coins = []
    active_contributors: list[dict[str, Any]] = []
    for row in per_coin or []:
        funding, interest, fees = row["funding"], row["interest"], row["fees"]
        net = (
            funding - interest - fees
            if all(v is not None for v in (funding, interest, fees))
            else None
        )
        coins.append(
            {
                "base_ccy": row["base_ccy"],
                "realized_funding_usd": value(funding),
                "realized_borrow_interest_usd": value(interest),
                "trading_cost_usd": value(fees),
                "net_profit_usd": value(net),
                "basis_pnl_usd": value(row.get("basis_pnl_usd")),
                "total_income_usd": value(row.get("total_income_usd")),
                "total_expense_usd": value(row.get("total_expense_usd")),
            }
        )
        has_activity = any(
            v is not None and v != _ZERO
            for v in (funding, interest, fees, row.get("total_income_usd"), row.get("total_expense_usd"))
        )
        if has_activity:
            active_contributors.append(
                {
                    "base_ccy": row["base_ccy"],
                    "funding": funding,
                    "interest_signed": negative(interest),
                    "fees_signed": negative(fees),
                    "net": net,
                }
            )

    if active_contributors:
        active_contributors.sort(
            key=lambda x: (x["net"] is not None, x["net"] or _ZERO),
            reverse=True,
        )
        lines.append("来源贡献：")
        for item in active_contributors[:8]:
            parts = []
            if item["funding"] is not None and item["funding"] != _ZERO:
                parts.append(f"费 {fmt_num(item['funding'], digits=2, signed=True, adaptive=True)}")
            if item["interest_signed"] is not None and item["interest_signed"] != _ZERO:
                parts.append(f"息 {fmt_num(item['interest_signed'], digits=2, signed=True, adaptive=True)}")
            if item["fees_signed"] is not None and item["fees_signed"] != _ZERO:
                parts.append(f"手 {fmt_num(item['fees_signed'], digits=2, signed=True, adaptive=True)}")
            detail_str = f"（{' / '.join(parts)}）" if parts else ""
            net_str = (
                f"{fmt_num(item['net'], digits=2, signed=True, adaptive=True)} U"
                if item["net"] is not None
                else "未获取"
            )
            lines.append(f"• {item['base_ccy']}：{net_str}{detail_str}")
        if len(active_contributors) > 8:
            rest = active_contributors[8:]
            rest_sum = (
                sum((r["net"] for r in rest), _ZERO)
                if all(r["net"] is not None for r in rest)
                else None
            )
            rest_str = (
                f"（合计 {fmt_num(rest_sum, digits=2, signed=True, adaptive=True)} U）"
                if rest_sum is not None
                else ""
            )
            lines.append(f"• 另有 {len(rest)} 个小额币种{rest_str}")
    else:
        lines.append("来源贡献：昨日无已结算套利流水")

    # 2. Block 2: Current open positions & holding duration
    norm_positions: list[dict[str, Any]] = []
    for p in positions:
        if not isinstance(p, dict) or not p.get("base_ccy"):
            continue
        notional_d = to_dec(p.get("arb_notional_usdt"))
        apr_d = to_dec(p.get("net_apr_pct"))
        opened_ts = p.get("opened_ts_ms")
        holding_hrs = to_dec(p.get("holding_hours"))
        norm_positions.append(
            {
                "base_ccy": str(p["base_ccy"]).upper(),
                "direction": p.get("direction"),
                "arb_notional_usd": notional_d,
                "net_apr_pct": apr_d,
                "is_rate_inverted": bool(p.get("is_rate_inverted", False)),
                "opened_ts_ms": opened_ts,
                "holding_hours": holding_hrs,
                "duration_label": fmt_duration(opened_ts, holding_hrs),
            }
        )

    total_arb_d = to_dec(total_arb_notional_usd)
    if total_arb_d is None and norm_positions and all(p["arb_notional_usd"] is not None for p in norm_positions):
        total_arb_d = sum((p["arb_notional_usd"] for p in norm_positions), _ZERO)
    w_apr_d = to_dec(weighted_net_apr_pct)

    lines.append("")
    if norm_positions:
        pos_hdr_parts = [f"{len(norm_positions)} 对"]
        if total_arb_d is not None:
            pos_hdr_parts.append(f"总规模 ${fmt_num(total_arb_d, digits=0)}")
        if w_apr_d is not None:
            pos_hdr_parts.append(f"加权净年化 {fmt_num(w_apr_d, digits=1, signed=True)}%")
        lines.append(f"📌 当前持仓（{'｜'.join(pos_hdr_parts)}）")
        norm_positions.sort(key=lambda x: x["arb_notional_usd"] or _ZERO, reverse=True)
        for p in norm_positions[:10]:
            dir_label = {"positive": "正套", "negative": "反套"}.get(p["direction"], "套利")
            segs = [f"{p['base_ccy']} {dir_label}"]
            if p["arb_notional_usd"] is not None:
                segs.append(f"${fmt_num(p['arb_notional_usd'], digits=0)}")
            segs.append(f"已持 {p['duration_label']}")
            if p["net_apr_pct"] is not None:
                segs.append(f"净年化 {fmt_num(p['net_apr_pct'], digits=1, signed=True)}%")
            inv_mark = " ⚠️倒挂" if p["is_rate_inverted"] else ""
            lines.append("• " + "｜".join(segs) + inv_mark)
        if len(norm_positions) > 10:
            lines.append(f"• 另有 {len(norm_positions) - 10} 对小额持仓未展开")
    else:
        lines.append("📌 当前持仓：空仓（0 对）")

    # 3. Block 3: Account risk & capacity headroom to MM floor (default 500%)
    mm_floor_d = to_dec(mm_floor) or Decimal("5.0")
    mm_floor_pct = mm_floor_d * Decimal("100")
    avail_d = to_dec(available_margin_usd)
    imr_pct_d = to_dec(imr_utilization_pct)
    arb_lev_d = to_dec(arb_leverage)
    headroom_arb_d = to_dec(mm_headroom_arb_usdt)
    headroom_mmr_d = to_dec(mm_headroom_mmr_usd)
    mmr_rate_d = to_dec(mm_headroom_mmr_rate_pct)
    net_delta_d = to_dec(net_delta_usd)

    mm_pct_str = (
        f"{fmt_num(margin_ratio * Decimal('100'), digits=0)}%（{fmt_num(margin_ratio, digits=2)}x，"
        f"底线 {fmt_num(mm_floor_pct, digits=0)}%）"
        if margin_ratio is not None
        else f"未获取（底线 {fmt_num(mm_floor_pct, digits=0)}%）"
    )
    avail_seg = f"｜可用保证金：${fmt_num(avail_d, digits=2)}" if avail_d is not None else ""
    imr_seg = f"（IMR占用 {fmt_num(imr_pct_d, digits=1)}%）" if imr_pct_d is not None else ""
    lev_str = f"{fmt_num(arb_lev_d, digits=2)}x" if arb_lev_d is not None else "未获取"
    arb_size_seg = f"（套利规模 ${fmt_num(total_arb_d, digits=2)}）" if total_arb_d is not None else ""

    equity_str = f"${fmt_num(account_equity_usd, digits=2)}" if account_equity_usd is not None else "未获取"
    lines.extend(
        [
            "",
            f"🛡️ 账户风控（{stamp(generated)[11:16]} 北京时间｜状态：{labels.get(safety_level, '未确认')}）",
            f"• 账户净权益：{equity_str}{avail_seg}{imr_seg}",
            f"• 账户总杠杆：{lev_str}{arb_size_seg}",
            f"• 当前 MM：{mm_pct_str}",
        ]
    )

    if margin_ratio is not None and margin_ratio < mm_floor_d:
        lines.append(
            f"• 距 {fmt_num(mm_floor_pct, digits=0)}% MM 还可套：0 U（当前 MM 已低于 {fmt_num(mm_floor_pct, digits=0)}% 底线）"
        )
    elif headroom_arb_d is not None:
        mmr_detail_parts = []
        if headroom_mmr_d is not None:
            mmr_detail_parts.append(f"剩 MMR 预算 ${fmt_num(headroom_mmr_d, digits=2)}")
        if mmr_rate_d is not None:
            mmr_detail_parts.append(f"{mm_headroom_source_label} {fmt_num(mmr_rate_d, digits=2)}%")
        mmr_suffix = f"（{'，'.join(mmr_detail_parts)}）" if mmr_detail_parts else ""
        lines.append(
            f"• 距 {fmt_num(mm_floor_pct, digits=0)}% MM 还可套：约 ${fmt_num(headroom_arb_d, digits=0)} U{mmr_suffix}"
        )
    else:
        lines.append(f"• 距 {fmt_num(mm_floor_pct, digits=0)}% MM 还可套：未获取")

    if net_delta_d is not None:
        delta_flag = "基本中性" if abs(net_delta_d) <= Decimal("200") else "⚠️存在方向敞口"
        lines.append(f"• 净方向敞口：{fmt_num(net_delta_d, digits=2, signed=True, adaptive=True)} U（{delta_flag}）")

    # 4. Actionable alerts only (skip noisy info/ValueError/boilerplate lines)
    if safety_level not in {"safe", "normal"} and risk_reasons:
        lines.append(f"⚠️ 风险提示：{'；'.join(risk_reasons[:3])}")

    critical_missing = [
        name
        for name, v in [
            ("资金费账单", realized_funding_usd),
            ("借息账单", realized_interest_usd),
            ("成交手续费", trading_cost_usd),
        ]
        if v is None
    ]
    if critical_missing:
        lines.append(f"⚠️ 昨日账单未完整获取：{'、'.join(critical_missing)}")

    combined_note = "；".join(notes)
    text = "\n".join(lines)
    if len(text) > 3500:
        text = text[:3450] + "\n…（通知过长，后续明细已省略）"
    return {
        "ts_ms": generated,
        "generated_ts_ms": generated,
        "report_date": stamp(start)[:10],
        "period_type": "previous_calendar_day",
        "period_end_exclusive": True,
        "venue": venue.lower(),
        "period_start_ts_ms": start,
        "period_end_ts_ms": end,
        "report_timezone": "Asia/Shanghai",
        "net_profit_scope": "funding_less_paid_interest_and_system_fees",
        "basis_pnl_scope": "current_positions_since_entry",
        "roe_basis": "current_account_equity_reference",
        "total_income_usd": value(total_income),
        "total_expense_usd": value(total_expense),
        "cashflow_breakdown": {key: value(amount) for key, amount in breakdown.items()},
        "realized_funding_usd": value(realized_funding_usd),
        "realized_borrow_interest_usd": value(realized_interest_usd),
        "trading_cost_usd": value(trading_cost_usd),
        "basis_pnl_usd": value(basis_pnl_usd),
        "net_profit_usd": value(net_profit),
        "account_equity_usd": value(account_equity_usd, 2),
        "daily_roe_pct": value(roe_pct),
        "annualized_roe_pct": value(annualized_roe_pct, 2),
        "safety_level": safety_level,
        "safety_label": labels.get(safety_level, "未确认"),
        "risk_reasons": risk_reasons or [],
        "margin_ratio": value(margin_ratio, 2),
        "position_count": len(positions),
        "positions": [
            {
                "base_ccy": p["base_ccy"],
                "direction": p["direction"],
                "arb_notional_usdt": value(p["arb_notional_usd"], 2),
                "net_apr_pct": value(p["net_apr_pct"], 2),
                "is_rate_inverted": p["is_rate_inverted"],
                "opened_ts_ms": p["opened_ts_ms"],
                "duration_label": p["duration_label"],
            }
            for p in norm_positions
        ],
        "mm_floor_pct": value(mm_floor_pct, 0),
        "mm_headroom_mmr_usd": value(headroom_mmr_d, 2),
        "mm_headroom_arb_usdt": value(headroom_arb_d, 2),
        "mm_headroom_mmr_rate_pct": value(mmr_rate_d, 2),
        "per_coin": coins,
        "data_note": combined_note,
        "text": text,
    }
