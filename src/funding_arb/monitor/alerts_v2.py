"""V2 Telegram / Multi-channel Arbitrage Alert Dispatcher & Daily Report Builder."""

from decimal import Decimal
import time
from typing import Any

from funding_arb.core.types import now_ms
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier

_ZERO = Decimal("0")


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
    account_equity_usd: Decimal,
    margin_ratio: Decimal | None,
    safety_level: str,
    positions: list[Any],
    realized_funding_usd: Decimal | None = _ZERO,
    realized_interest_usd: Decimal | None = _ZERO,
    trading_cost_usd: Decimal | None = _ZERO,
    basis_pnl_usd: Decimal | None = _ZERO,
    data_note: str = "",
) -> dict[str, Any]:
    """
    Assemble the Section XI daily arbitrage PnL & risk report.
    Explicitly distinguishes unretrieved metrics (`None` -> `"未获取"`) from `0`.
    """
    all_known = (
        realized_funding_usd is not None
        and realized_interest_usd is not None
        and trading_cost_usd is not None
        and basis_pnl_usd is not None
    )
    net_profit: Decimal | None = (
        realized_funding_usd - realized_interest_usd - trading_cost_usd + basis_pnl_usd
        if all_known
        else None
    )
    roe_pct = (
        (net_profit / account_equity_usd) * Decimal("100")
        if net_profit is not None and account_equity_usd > _ZERO
        else None
    )
    annualized_roe_pct = roe_pct * Decimal("365") if roe_pct is not None else None

    def _fmt(v: Decimal | None, prefix: str = "") -> str:
        return "未获取" if v is None else f"{prefix}${v:.4f} USDT"

    lines = [
        "=== OKX 资金费率套利日报 ===",
        f"资金费收入: {_fmt(realized_funding_usd)}",
        f"借币利息成本: {'未获取' if realized_interest_usd is None else f'-${realized_interest_usd:.4f} USDT'}",
        f"交易手续费与滑点: {'未获取' if trading_cost_usd is None else f'-${trading_cost_usd:.4f} USDT'}",
        f"基差浮盈亏: {_fmt(basis_pnl_usd)}",
        f"今日净利润: {_fmt(net_profit)}",
        f"账户净权益: ${account_equity_usd:.2f} USD | 单日ROE: {f'{roe_pct:.4f}%' if roe_pct is not None else '未获取'} (年化 {f'{annualized_roe_pct:.2f}%' if annualized_roe_pct is not None else '未获取'})",
        f"当前风险等级: {safety_level} | 维持保证金率: {f'{margin_ratio:.2f}x' if margin_ratio is not None else '无负债'} | 持仓币对数: {len(positions)}",
    ]
    if data_note:
        lines.append(f"数据完整度提示: {data_note}")
    return {
        "ts_ms": now_ms(),
        "realized_funding_usd": f"{realized_funding_usd:.4f}" if realized_funding_usd is not None else None,
        "realized_borrow_interest_usd": (
            f"{realized_interest_usd:.4f}" if realized_interest_usd is not None else None
        ),
        "trading_cost_usd": f"{trading_cost_usd:.4f}" if trading_cost_usd is not None else None,
        "basis_pnl_usd": f"{basis_pnl_usd:.4f}" if basis_pnl_usd is not None else None,
        "net_profit_usd": f"{net_profit:.4f}" if net_profit is not None else None,
        "account_equity_usd": f"{account_equity_usd:.2f}",
        "daily_roe_pct": f"{roe_pct:.4f}" if roe_pct is not None else None,
        "annualized_roe_pct": f"{annualized_roe_pct:.2f}" if annualized_roe_pct is not None else None,
        "safety_level": safety_level,
        "margin_ratio": f"{margin_ratio:.2f}" if margin_ratio is not None else None,
        "position_count": len(positions),
        "data_note": data_note,
        "text": "\n".join(lines),
    }
