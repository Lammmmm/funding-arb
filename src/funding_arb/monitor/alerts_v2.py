"""V2 Telegram / Multi-channel Arbitrage Alert Dispatcher & Daily Report Builder."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import time
from typing import Any

from funding_arb.core.types import now_ms
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier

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

    def value(v: Decimal | None, digits: int = 4) -> str | None:
        return f"{(_ZERO if v == _ZERO else v):.{digits}f}" if v is not None else None

    def money(v: Decimal | None) -> str:
        return f"{(_ZERO if v == _ZERO else v):+.4f} USDT" if v is not None else "未获取"

    def negative(v: Decimal | None) -> Decimal | None:
        return -v if v is not None else None

    def stamp(ts: int) -> str:
        return (
            datetime.fromtimestamp(ts // 1000, tz=timezone.utc)
            .astimezone(timezone(timedelta(hours=8)))
            .strftime("%Y-%m-%d %H:%M:%S")
        )

    labels = {
        "safe": "正常",
        "normal": "正常",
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
    lines = [
        f"=== {venue.upper()} 资金费率套利日报 ===",
        f"统计日期：{stamp(start)[:10]}（北京时间，前一日完整24小时）",
        f"统计区间：{stamp(start)} → {stamp(end)}（不含终点）",
        f"前一日收入合计：{money(total_income)}",
        f"  资金费收款：{money(breakdown['funding_income'])}",
        f"  手续费返佣：{money(breakdown['fee_rebate'])}",
        f"  借息返还：{money(breakdown['interest_refund'])}",
        f"前一日支出合计：{money(negative(total_expense))}",
        f"  资金费付款：{money(negative(breakdown['funding_expense']))}",
        f"  借币利息扣款：{money(negative(breakdown['interest_expense']))}",
        f"  交易手续费扣款：{money(negative(breakdown['fee_expense']))}",
        f"前一日收支净额：{money(net_profit)}",
        f"以下为当前账户快照（生成于 {stamp(generated)} 北京时间）：",
        f"持仓基差参考浮盈亏（自开仓累计）：{money(basis_pnl_usd)}",
        f"账户净权益：{value(account_equity_usd, 2) or '未获取'} USD",
        f"净资金费收益率参考：{value(roe_pct) + '%' if roe_pct is not None else '未获取'}"
        f" | 简单年化：{value(annualized_roe_pct, 2) + '%' if annualized_roe_pct is not None else '未获取'}",
        f"风险等级：{labels.get(safety_level, '未确认')} | 维持保证金率："
        f"{value(margin_ratio, 2) + 'x' if margin_ratio is not None else '未获取'} | 持仓币对数：{len(positions)}",
    ]
    if available_margin_usd is not None:
        lines.append(
            f"可用保证金：{available_margin_usd} USD | 套利名义杠杆：{arb_leverage or '未获取'}x"
            f" | 净方向敞口：{net_delta_usd or '未获取'} USDT"
        )
    if risk_reasons:
        lines.append("风险说明：" + "；".join(risk_reasons))
    coins = []
    directions = {
        p["base_ccy"]: p.get("direction")
        for p in positions
        if isinstance(p, dict) and p.get("base_ccy")
    }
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
        if len(coins) <= 10:
            direction = {"positive": "当前正套", "negative": "当前反套"}.get(
                directions.get(row["base_ccy"]), "前一日账单"
            )
            lines.append(
                f"{row['base_ccy']}（{direction}）：收入 {money(row.get('total_income_usd'))}"
                f" / 支出 {money(negative(row.get('total_expense_usd')))} / 净额 {money(net)}"
                + (
                    f" / 当前基差 {money(row.get('basis_pnl_usd'))}"
                    if row["base_ccy"] in directions
                    else ""
                )
            )
    if len(coins) > 10:
        lines.append(f"另有 {len(coins) - 10} 个币种未展开")
    lines.append(
        "口径：前一日净额=收入合计−支出合计=资金费净额−借息净额−手续费净额；"
        "本金买卖和账户转账不作收支，当前累计基差浮盈不并入前一日净额。"
        "收益率以当前权益为分母，USD/USDT/USDC 按等值参考折算，非账户净值ROE；年化仅作线性参考。"
    )
    lines.append(
        "手续费覆盖普通任务和循环市价抢币账本；同币种外部仓位账单无法拆分。"
        "非稳定币借息按生成时现货参考价折算。"
        "滑点已体现在成交价中，不另行重复扣减；未包含平仓价差等账户总盈亏。"
    )
    combined_note = "；".join(notes)
    if combined_note:
        lines.append(f"数据说明：{combined_note}")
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
        "per_coin": coins,
        "data_note": combined_note,
        "text": text,
    }
