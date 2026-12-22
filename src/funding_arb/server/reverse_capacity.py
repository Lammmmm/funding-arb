"""Read-only dashboard adapter. Never run extra queries in the patrol loop."""

import asyncio
import time
from dataclasses import replace
from decimal import Decimal, ROUND_DOWN

from loguru import logger

from funding_arb.core.enums import InstrumentType
from funding_arb.core.precision import exchange_size_to_base_qty, paired_order_increment
from funding_arb.core.types import now_ms
from funding_arb.risk.ledger import _dedup_reservation_rows
from funding_arb.risk.okx_v2 import ladder, number
from funding_arb.risk.reverse_capacity import ReverseHolding, size_reverse_basket
from funding_arb.risk.v2 import Coin, Frame, RiskPolicy, ZERO, with_inflight_reservations
from funding_arb.server.position_margin import annotate_position, project_closes
from funding_arb.server.schemas import ReverseCapacityResponse

D = Decimal


def _account_after_reservations(health, policy):
    """Mirror V2 marginal reservations without releasing or modifying the ledger."""
    rows = _dedup_reservation_rows(policy.get("reservations", []))
    reserved = D(policy.get("reserved_notional_usd", "0"))
    if sum((D(row["reserved_usd"]) for row in rows), ZERO) != reserved:
        raise ValueError("unverified reservation total")
    if not rows:
        return health, set()
    symbols = {row["symbol"].upper().split("-")[0] for row in rows}
    if not all(symbols):
        raise ValueError("unidentified reserved symbol")
    totals = {}
    for key in ("imr_usd", "mmr_usd", "cash_usd", "fees_usd"):
        totals[key] = sum((number(row, "reserved_" + key) for row in rows), ZERO)
    frame = Frame(
        equity=health.adjusted_equity_usd,
        available=health.available_margin_usd,
        imr=health.initial_margin_usd,
        mmr=health.maintenance_margin_usd,
        mm=health.margin_ratio,
        ts_ms=health.ts_ms,
        coins=(),
        borrow_cap=ZERO,
        book_cap=ZERO,
        exchange_cap=ZERO,
        free_cash=ZERO,
    )
    effective = with_inflight_reservations(frame, **totals)
    return replace(
        health,
        adjusted_equity_usd=effective.equity,
        available_margin_usd=effective.available,
        initial_margin_usd=effective.imr,
        maintenance_margin_usd=effective.mmr,
        margin_ratio=effective.mm,
    ), symbols


class OkxReverseCapacity:
    def __init__(self):
        self._rules = {}
        self._lock = asyncio.Lock()

    async def _tiers(self, gw, pair, *, need_loan=True, need_swap=True):
        base = pair.base_ccy
        key = (base, need_loan, need_swap)
        cached = self._rules.get(key)
        if cached and time.monotonic() - cached[0] < 180:
            return cached[1]

        async def leg(symbol, kind, required, **params):
            if not required:
                return None, ()
            meta, rows = await asyncio.gather(
                gw.get_instrument_meta(symbol, kind),
                gw.http.get("/api/v5/public/position-tiers", auth=False,
                            params=dict(tdMode="cross", **params)),
            )
            return meta, ladder(rows, meta if kind == InstrumentType.PERP else None)

        (spot, loans), (swap, swaps) = await asyncio.gather(
            leg(pair.spot_symbol, InstrumentType.SPOT, need_loan, instType="MARGIN", ccy=base),
            leg(pair.perp_symbol, InstrumentType.PERP, need_swap, instType="SWAP", instFamily=pair.spot_symbol),
        )
        if not need_loan and D(pair.spot_base):
            spot = await gw.get_instrument_meta(pair.spot_symbol, InstrumentType.SPOT)
        rules = spot, swap, loans, swaps
        self._rules[key] = time.monotonic(), rules
        return rules

    @staticmethod
    async def _inputs(gw):
        return await asyncio.gather(
            gw.get_account_config(), gw.get_usdt_usd_rate(), gw.get_account_trade_fee_rates(),
        )

    async def dashboard(self, gw, summary, account, execution_policy, active_remaining):
        """Share account inputs and tier lookups with the reverse-capacity chip."""
        inputs = None
        if account and summary.pairs:
            health, balances, positions = account
            by_base = {p.base_ccy: p for p in positions}

            async def measure(pair):
                try:
                    balance = balances.get(pair.base_ccy)
                    position = by_base.get(pair.base_ccy)
                    rules = await self._tiers(
                        gw, pair, need_loan=bool(balance and balance.liability_base), need_swap=bool(position)
                    )
                    return annotate_position(pair, health, balance, position, rules, fx, rates)
                except Exception as exc:
                    pair.margin_note = "持仓档位或估值未核实"
                    logger.warning("持仓保证金 {}: {}", pair.base_ccy, type(exc).__name__)

            try:
                async with asyncio.timeout(12), self._lock:
                    inputs = await self._inputs(gw)
                    profile, fx, rates = inputs
                    if (profile.acct_lv == "3" and profile.pos_mode == "net_mode" and fx and fx > 0
                            and 0 <= now_ms() - health.ts_ms <= 20000):
                        results = await asyncio.gather(*(measure(pair) for pair in summary.pairs))
                        rows = [r for r in results if r is not None]
                        if 0 <= now_ms() - health.ts_ms <= 20000:
                            project_closes(health, rows, complete=len(rows) == len(summary.pairs))
            except Exception as exc:
                logger.warning("持仓保证金快照暂不可用: {}", type(exc).__name__)
        summary.reverse_capacity = await self.estimate(
            gw, summary, account, execution_policy, active_remaining, inputs=inputs
        )
        return summary

    async def _holding(self, gw, pair, pos, bal, fx, fee):
        base = pair.base_ccy
        if pos.margin_mode != "cross" or not pos.leverage or pos.leverage < 1:
            raise ValueError("missing cross leverage")
        spot, perp, margin_tiers, perp_tiers = await self._tiers(gw, pair)
        (lever,) = await gw.http.get(
            "/api/v5/account/leverage-info", auth=True, params=dict(ccy=base, mgnMode="cross")
        )
        # Negative equity has no collateral haircut. eqUsd/eq is the account's
        # own USD valuation, independent of the perpetual mark.
        px = bal.equity_usd / bal.equity_base
        mark = pos.mark_price * fx
        if min(px, mark) <= ZERO or number(lever, "lever") < 1:
            raise ValueError("invalid mark or leverage")
        coin = Coin(
            base,
            bal.equity_base,
            bal.liability_base,
            pos.position_base,
            px,
            mark,
            (),
            margin_tiers,
            perp_tiers,
            pos.leverage,
            number(lever, "lever"),
            fee,
        )
        minimum = max(
            spot.min_size,
            exchange_size_to_base_qty(perp.min_size, perp),
            spot.min_notional * fx / px,
            perp.min_notional * fx / mark,
        )
        borrow = D(pair.borrow_available_base) if pair.borrow_available_base is not None else None
        return ReverseHolding(coin, paired_order_increment(spot, perp), minimum, borrow)

    async def estimate(self, gw, summary, account, execution_policy, active_remaining, *, inputs=None):
        policy = RiskPolicy.model_validate(
            {k: execution_policy[k] for k in RiskPolicy.model_fields if k in execution_policy}
        )
        result = ReverseCapacityResponse(floor_pct=f"{policy.post_open * 100:f}")

        def unavailable(note):
            result.note = note
            return result

        if not account:
            return unavailable("账户快照缺失")
        health, balances, positions = account
        if not 0 <= now_ms() - health.ts_ms <= 20000:
            return unavailable("账户快照已过期，请刷新持仓")
        if not health.margin_ratio:
            return unavailable("账户未返回 MM")
        if health.margin_ratio <= policy.post_open:
            result.mm_room_usdt = result.estimated_usdt = "0.00"
            result.mm_constraint = "开仓后 MM 底线"
            return unavailable("账户 MM 已触及或低于开仓底线")
        pairs = [
            p for p in summary.pairs if p.direction == "negative" and p.position_status == "paired"
        ]
        if not pairs:
            return unavailable("暂无已配对反套仓位，无法确定加仓比例")
        try:
            health, reserved = _account_after_reservations(health, execution_policy)
        except (KeyError, TypeError, ArithmeticError, ValueError):
            return unavailable("在途预占信息不完整，待对账后重算")
        # availEq and mgnRatio already reflect exchange order freezes. The
        # unfilled task target is a different quantity and may be waiting for
        # inventory with no orders. Never subtract it from margin as cash.
        notes = []
        if active_remaining > ZERO:
            notes.append(f"任务剩余目标 {active_remaining:.2f} USDT，未下单部分未预扣")
        if health.order_frozen_margin_usd:
            notes.append(f"账户可用保证金已反映委托冻结 {health.order_frozen_margin_usd:.2f} USD")
        if reserved:
            notes.append("已扣除风控预占")
        blocked = reserved | set(execution_policy.get("busy_symbols", ()))
        if blocked:
            notes.append("暂不分配给 " + "、".join(sorted(blocked)))
            pairs = [p for p in pairs if p.base_ccy not in blocked]
        result.note = " · ".join(notes) or None
        if not pairs:
            result.mm_room_usdt = result.estimated_usdt = "0.00"
            result.mm_constraint = result.constraint = "现有反套币种均被任务占用"
            return result
        try:
            async with asyncio.timeout(12), self._lock:
                profile, fx, rates = inputs or await self._inputs(gw)
                if (
                    profile.acct_lv != "3"
                    or profile.pos_mode != "net_mode"
                    or not profile.auto_loan
                ):
                    return unavailable("需要跨币种全仓、单向持仓并开启自动借币")
                if not fx or profile.is_restricted or profile.risk_state_at_risk:
                    return unavailable("账户受限或 USDT 汇率缺失")
                if rates.source != "account":
                    return unavailable("暂未核实账户费率")
                fee = max(rates.spot_taker_bps, rates.swap_taker_bps, ZERO) / 10000
                by_base = {p.base_ccy: p for p in positions}
                holdings = await asyncio.gather(
                    *(
                        self._holding(gw, p, by_base[p.base_ccy], balances[p.base_ccy], fx, fee)
                        for p in pairs
                    )
                )
            if not 0 <= now_ms() - health.ts_ms <= 20000:
                return unavailable("账户快照已过期，请刷新持仓")
            room = size_reverse_basket(health, holdings, policy, fx, inventory=False)
            result.mm_room_usdt = str(room.amount_usdt)
            result.mm_constraint = room.constraint
            if any(h.borrow is None for h in holdings):
                return unavailable("部分币种当前可借量未核实")
            if (
                policy.stress_hard_gate
                or policy.concentration_pct < 100
                or policy.coin_cap
                or policy.coin_mm_cap
                or policy.coin_stress_loss_cap
                or policy.single_coin_equity_mult
                or policy.single_coin_mm_budget_pct
                or policy.max_coins
            ):
                return unavailable("另有逐币或压力测试硬限制，请使用逐币风控预览")
            estimate = size_reverse_basket(health, holdings, policy, fx, inventory=True)
            result.estimated_usdt = str(estimate.amount_usdt)
            result.projected_mm_pct = f"{estimate.projected_mm * 100:.2f}"
            result.allocations_usdt = {
                k: str(v.quantize(D(".01"), rounding=ROUND_DOWN))
                for k, v in estimate.allocations_usdt.items()
            }
            result.constraint = estimate.constraint
            return result
        except Exception as exc:
            result.budget_fallback = isinstance(exc, TimeoutError)
            logger.warning("持仓反套额度暂不可用: {}", type(exc).__name__)
            return unavailable("保证金档位或账户数据暂不可用，请刷新持仓")
