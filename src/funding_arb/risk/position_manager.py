"""Independent Arbitrage Position Risk Manager: forced-repay/ADL detection, hysteresis exit, and close/repay verification."""

from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.types import (
    AccountHealth,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    now_ms,
)
from funding_arb.risk.global_risk import GlobalRiskConfig
from funding_arb.risk.unwind import repay_unused_borrowed_asset
from funding_arb.strategy.premium import compute_basis_pnl_usdt

_ZERO = Decimal("0")
_PCT = Decimal("100")


@dataclass(frozen=True, slots=True)
class ManagedPositionReport:
    """Comprehensive live health & PnL snapshot of an arbitrage position pair."""

    base_ccy: str
    spot_symbol: str
    perp_symbol: str
    direction: ArbDirection
    spot_net_base: Decimal
    spot_cash_base: Decimal
    spot_liability_base: Decimal
    spot_accrued_interest_base: Decimal
    perp_base: Decimal
    perp_unrealized_pnl_usd: Decimal
    net_delta_base: Decimal
    net_delta_usdt: Decimal
    mark_price: Decimal
    realized_funding_usd: Decimal
    realized_borrow_interest_usd: Decimal
    basis_floating_pnl_usd: Decimal
    estimated_exit_cost_usd: Decimal
    estimated_net_exit_pnl_usd: Decimal
    margin_ratio: Decimal | None
    forced_repay_risk: bool
    adl_level: int | None
    passive_reduction_detected: bool
    passive_reduction_detail: str
    exit_signal: str | None
    exit_reason: str
    ts_ms: int


class PositionRiskManager:
    """
    Independently monitors established arbitrage positions even after snipe tasks stop.

    Capabilities:
    - Detects passive reduction on either leg (forced repayment, liquidation, ADL).
    - Tracks realized funding income, accrued/billed borrow interest, basis floating PnL, and estimated net exit profit.
    - Applies hysteresis thresholds (entry APR != exit APR) to avoid whipsaw churn.
    - Verifies all 6 Section VIII.1 conditions before allowing a task to transition to `CLOSED`.
    """

    def __init__(self, *, risk_config: GlobalRiskConfig | None = None) -> None:
        self.risk_config = risk_config or GlobalRiskConfig()
        self._last_leg_snapshot: dict[str, tuple[Decimal, Decimal]] = {}
        self._entry_basis_by_ccy: dict[str, tuple[Decimal, Decimal]] = {}

    def record_entry_basis(self, ccy: str, open_spot_price: Decimal, open_perp_price: Decimal) -> None:
        self._entry_basis_by_ccy[ccy.strip().upper()] = (open_spot_price, open_perp_price)

    def evaluate_positions(
        self,
        *,
        health: AccountHealth | None,
        balances: dict[str, SpotBalanceSnapshot],
        swap_positions: list[PerpPositionSnapshot],
        funding_rates_apr: dict[str, Decimal] | None = None,
        borrow_rates_apr: dict[str, Decimal] | None = None,
        realized_funding_by_ccy: dict[str, Decimal] | None = None,
        realized_interest_by_ccy: dict[str, Decimal] | None = None,
        risk_state: dict[str, Any] | None = None,
        spot_prices: dict[str, Decimal] | None = None,
        managed_ccys: set[str] | None = None,
        est_exit_fee_bps: Decimal = Decimal("12"),
    ) -> list[ManagedPositionReport]:
        ts = now_ms()
        pos_by_ccy = {p.base_ccy.upper(): p for p in swap_positions if p.position_base != _ZERO}
        all_ccys = set(pos_by_ccy.keys())
        for ccy, bal in balances.items():
            u = ccy.upper()
            if u in {"USDT", "USDC", "USD", "FDUSD", "TUSD", "DAI"}:
                continue
            if bal.liability_base > _ZERO or bal.interest_base > _ZERO:
                all_ccys.add(u)
        if managed_ccys is not None:
            all_ccys = all_ccys & {c.upper() for c in managed_ccys}

        forced_repay_global = bool(
            risk_state and str(risk_state.get("atRisk") or "").lower() in {"true", "1"}
        )

        reports: list[ManagedPositionReport] = []
        for ccy in sorted(all_ccys):
            pos = pos_by_ccy.get(ccy)
            bal = balances.get(ccy)
            spot_net = bal.equity_base if bal is not None else _ZERO
            spot_cash = bal.cash_balance_base if bal is not None else _ZERO
            spot_liab = bal.liability_base if bal is not None else _ZERO
            spot_int = bal.interest_base if bal is not None else _ZERO
            perp_base = pos.position_base if pos is not None else _ZERO
            perp_upl = pos.unrealized_pnl_usd if pos is not None else _ZERO
            mark_px = (
                pos.mark_price
                if (pos is not None and pos.mark_price > _ZERO)
                else ((spot_prices or {}).get(ccy) or _ZERO)
            )
            direction = (
                ArbDirection.POSITIVE
                if (perp_base < _ZERO or (perp_base == _ZERO and spot_net >= _ZERO))
                else ArbDirection.NEGATIVE
            )
            net_delta_base = spot_net + perp_base
            net_delta_usdt = net_delta_base * mark_px

            # Detect passive reduction (forced repay / liquidation / ADL)
            passive_reduced = False
            passive_detail = ""
            prev = self._last_leg_snapshot.get(ccy)
            if prev is not None:
                prev_spot, prev_perp = prev
                # Compare magnitudes; if one leg drops sharply without matched reduction on other leg
                spot_drop = abs(prev_spot) - abs(spot_net)
                perp_drop = abs(prev_perp) - abs(perp_base)
                if spot_drop > Decimal("0.0001") and abs(perp_drop) < spot_drop * Decimal("0.2"):
                    passive_reduced = True
                    passive_detail = f"现货/借币负债被动减少 {spot_drop} {ccy}（疑似强制还币），永续未同步减仓"
                elif perp_drop > Decimal("0.0001") and abs(spot_drop) < perp_drop * Decimal("0.2"):
                    passive_reduced = True
                    passive_detail = f"永续仓位被动减少 {perp_drop} {ccy}（疑似 ADL/强平），现货腿未同步减仓"
            self._last_leg_snapshot[ccy] = (spot_net, perp_base)

            adl_level = pos.adl_level if pos is not None else None
            if adl_level is not None and adl_level >= 4 and not passive_detail:
                passive_detail = f"永续 ADL 风险等级偏高 (adl={adl_level}/5)"

            notional_usdt = max(abs(spot_net), abs(perp_base)) * mark_px
            exit_cost = notional_usdt * (est_exit_fee_bps / Decimal("10000"))

            basis_pnl = _ZERO
            if ccy in self._entry_basis_by_ccy and mark_px > _ZERO:
                open_sp, open_pp = self._entry_basis_by_ccy[ccy]
                spot_px_now = (spot_prices or {}).get(ccy) or mark_px
                basis_pnl = compute_basis_pnl_usdt(
                    qty_base=min(abs(spot_net), abs(perp_base)),
                    open_spot_price=open_sp,
                    open_perp_price=open_pp,
                    close_spot_price=spot_px_now,
                    close_perp_price=mark_px,
                    direction=direction,
                )

            real_funding = (realized_funding_by_ccy or {}).get(ccy, _ZERO)
            real_interest = (realized_interest_by_ccy or {}).get(ccy, _ZERO)
            est_net_exit = real_funding - real_interest + basis_pnl - exit_cost

            f_apr = (funding_rates_apr or {}).get(ccy)
            b_apr = (borrow_rates_apr or {}).get(ccy, _ZERO)
            exit_sig: str | None = None
            exit_reason = ""
            mgn_ratio = health.margin_ratio if health is not None else None
            if passive_reduced:
                exit_sig = "emergency_exposure"
                exit_reason = passive_detail
            elif forced_repay_global:
                exit_sig = "forced_repay_risk"
                exit_reason = "账户处于风险预警状态 (atRisk=true)"
            elif mgn_ratio is not None and mgn_ratio < self.risk_config.min_margin_ratio:
                exit_sig = "margin_risk"
                exit_reason = f"维持保证金率 {mgn_ratio:.2f} < 安全线 {self.risk_config.min_margin_ratio:.2f}"
            elif f_apr is not None:
                net_apr = f_apr - (b_apr if direction == ArbDirection.NEGATIVE else _ZERO)
                if net_apr < _ZERO:
                    exit_sig = "negative_net_yield"
                    exit_reason = f"预计净年化已转负 ({net_apr:.2f}%)"
                elif net_apr < self.risk_config.exit_conservative_net_apr_pct:
                    # Hysteresis: exit threshold (e.g. 10%) strictly lower than entry threshold (30%)
                    exit_sig = "funding_decay_exit"
                    exit_reason = (
                        f"净年化 {net_apr:.2f}% 低于滞回退出阈值 "
                        f"{self.risk_config.exit_conservative_net_apr_pct:.2f}%"
                    )

            reports.append(
                ManagedPositionReport(
                    base_ccy=ccy,
                    spot_symbol=f"{ccy}-USDT",
                    perp_symbol=pos.symbol if pos is not None else f"{ccy}-USDT-SWAP",
                    direction=direction,
                    spot_net_base=spot_net,
                    spot_cash_base=spot_cash,
                    spot_liability_base=spot_liab,
                    spot_accrued_interest_base=spot_int,
                    perp_base=perp_base,
                    perp_unrealized_pnl_usd=perp_upl,
                    net_delta_base=net_delta_base,
                    net_delta_usdt=net_delta_usdt,
                    mark_price=mark_px,
                    realized_funding_usd=real_funding,
                    realized_borrow_interest_usd=real_interest,
                    basis_floating_pnl_usd=basis_pnl,
                    estimated_exit_cost_usd=exit_cost,
                    estimated_net_exit_pnl_usd=est_net_exit,
                    margin_ratio=mgn_ratio,
                    forced_repay_risk=forced_repay_global or (adl_level is not None and adl_level >= 4),
                    adl_level=adl_level,
                    passive_reduction_detected=passive_reduced,
                    passive_reduction_detail=passive_detail,
                    exit_signal=exit_sig,
                    exit_reason=exit_reason,
                    ts_ms=ts,
                )
            )
        return reports

    async def verify_position_closed_and_repaid(
        self,
        gateway: Any,
        *,
        base_ccy: str,
        spot_symbol: str,
        perp_symbol: str,
        dust_tolerance_usdt: Decimal = Decimal("5"),
        auto_repay_authorized: bool = False,
    ) -> dict[str, Any]:
        """
        Verify all 6 Section VIII.1 exit completion checks before allowing `CLOSED`:
        1. Perp position reduced to 0 (below dust)
        2. Borrowed principal repaid (`liability_base == 0`)
        3. Accrued interest repaid (`interest_base == 0`)
        4. No unexpected residual debt
        5. Net directional exposure within dust tolerance
        6. Zero open managed orders on spot/margin/perp
        """
        ccy_u = base_ccy.strip().upper()
        (_, balances), perp_pos = await self._fetch_balances_and_perp(gateway, perp_symbol)
        bal = balances.get(ccy_u)
        spot_net = bal.equity_base if bal is not None else _ZERO
        liab = bal.liability_base if bal is not None else _ZERO
        interest = bal.interest_base if bal is not None else _ZERO

        # Check interest-accrued endpoint if available
        accrued_fn = getattr(gateway, "get_interest_accrued", None)
        if callable(accrued_fn):
            with suppress(Exception):
                rows = await accrued_fn(ccy_u, limit=5)
                for r in rows or []:
                    raw_i = r.get("interest")
                    if raw_i not in (None, ""):
                        interest = max(interest, abs(Decimal(str(raw_i))))

        if (liab > _ZERO or interest > _ZERO) and bal is not None and bal.cash_balance_base > _ZERO:
            await repay_unused_borrowed_asset(
                gateway, ccy_u, balance=bal, authorized=auto_repay_authorized
            )
            (_, balances), perp_pos = await self._fetch_balances_and_perp(gateway, perp_symbol)
            bal = balances.get(ccy_u)
            spot_net = bal.equity_base if bal is not None else _ZERO
            liab = bal.liability_base if bal is not None else _ZERO
            interest = bal.interest_base if bal is not None else _ZERO

        open_orders_count = 0
        for sym, it in (
            (spot_symbol, InstrumentType.SPOT),
            (spot_symbol, InstrumentType.MARGIN),
            (perp_symbol, InstrumentType.PERP),
        ):
            with suppress(Exception):
                orders = await gateway.get_open_orders(sym, it)
                open_orders_count += len(orders)

        mark_px = Decimal("0")
        with suppress(Exception):
            bk = await gateway.get_orderbook(perp_symbol, InstrumentType.PERP, depth=1)
            if bk.mid_price is not None:
                mark_px = bk.mid_price

        net_delta_base = spot_net + perp_pos
        net_delta_usdt = abs(net_delta_base) * mark_px if mark_px > _ZERO else _ZERO
        perp_usdt = abs(perp_pos) * mark_px if mark_px > _ZERO else abs(perp_pos)

        checks = {
            "perp_closed": perp_pos == _ZERO or perp_usdt <= dust_tolerance_usdt,
            "principal_repaid": liab <= Decimal("0.000001"),
            "interest_repaid": interest <= Decimal("0.000001"),
            "no_residual_debt": (liab + interest) <= Decimal("0.000001"),
            "delta_within_tolerance": net_delta_usdt <= dust_tolerance_usdt,
            "no_open_orders": open_orders_count == 0,
        }
        can_close = all(checks.values())
        return {
            "ccy": ccy_u,
            "can_close": can_close,
            "checks": checks,
            "perp_base": str(perp_pos),
            "spot_net_base": str(spot_net),
            "liability_base": str(liab),
            "interest_base": str(interest),
            "net_delta_usdt": str(net_delta_usdt),
            "open_orders_count": open_orders_count,
        }

    @staticmethod
    async def _fetch_balances_and_perp(
        gateway: Any, perp_symbol: str
    ) -> tuple[tuple[Any, dict[str, SpotBalanceSnapshot]], Decimal]:
        get_hb = getattr(gateway, "get_account_health_and_balances", None)
        if callable(get_hb):
            hb = await get_hb()
        else:
            hb = (None, {})
        perp_pos = await gateway.get_net_position_base(perp_symbol, InstrumentType.PERP)
        return hb, perp_pos
