"""Read-only daily accounting, isolated from execution admission and position patrol."""

from dataclasses import asdict
from decimal import Decimal, InvalidOperation
import inspect
from typing import Any

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.types import extract_base_ccy, now_ms
from funding_arb.monitor.alerts_v2 import build_daily_arbitrage_report, previous_beijing_day_window
from funding_arb.risk.ledger import RiskLedger
from funding_arb.strategy.premium import compute_basis_pnl_usdt

_ZERO = Decimal("0")
_CASH = {"USD", "USDT", "USDC"}


def _decimal(raw: Any) -> Decimal:
    if raw is None or raw == "" or isinstance(raw, (float, bool)):
        raise ValueError("缺少有效数值")
    value = Decimal(str(raw))
    if not value.is_finite():
        raise ValueError("数值非有限值")
    return value


def _opt_decimal(raw: Any) -> Decimal | None:
    try:
        return _decimal(raw)
    except (ValueError, InvalidOperation):
        return None


async def _bills(gateway: Any, kind: str, start: int, end: int) -> list[dict]:
    """Bounded pagination must prove completeness rather than silently truncate a day."""
    fn = getattr(gateway, "get_account_bills", None)
    if not callable(fn):
        raise ValueError("网关不支持账单查询")
    supported = inspect.signature(fn).parameters
    kwargs: dict[str, Any] = {"limit": 100}
    if "begin" in supported:
        kwargs["begin"] = start - 1
    if "end" in supported:
        kwargs["end"] = end
    rows: list[dict] = []
    seen: set[str] = set()
    cursor = None
    for _ in range(20):
        page = await fn(kind, **kwargs)
        if not page:
            return rows
        oldest = end
        for row in page:
            ts = int(row.get("ts") or 0)
            if ts <= 0:
                raise ValueError("账单缺少时间戳，无法归属统计区间")
            oldest = min(oldest, ts)
            bill_id = str(row.get("billId") or "")
            if bill_id and bill_id in seen:
                continue
            if bill_id:
                seen.add(bill_id)
            if start <= ts < end:
                rows.append(row)
        if len(page) < 100 or oldest < start:
            return rows
        next_cursor = str(page[-1].get("billId") or "")
        if "after" not in supported or not next_cursor or next_cursor == cursor:
            raise ValueError("账单分页不完整，无法确认全时段合计")
        cursor = next_cursor
        kwargs["after"] = cursor
    raise ValueError("账单超过分页上限，本期合计未确认")


async def collect_daily_report(
    portfolio: Any,
    *,
    state_store: Any,
    market_snipe_store: Any = None,
    managed_ccys: set[str] | None = None,
    traded_ccys: set[str] | None = None,
    ref_ts_ms: int | None = None,
) -> dict[str, Any]:
    """`traded_ccys` are coins the system ever ran a task for, whether or not still held."""
    generated = now_ms() if ref_ts_ms is None else ref_ts_ms
    start, end = previous_beijing_day_window(generated)
    snapshot = await portfolio.get_portfolio_snapshot(force_refresh=True)
    venue = str(snapshot.venue).upper()
    notes: list[str] = []
    if snapshot.warning:
        notes.append(str(snapshot.warning))
    pairs = {pair.base_ccy.upper(): pair for pair in snapshot.pairs}
    scope = {ccy.upper() for ccy in (managed_ccys or set())} | set(pairs)
    prices: dict[str, Decimal] = {}
    for ccy, pair in pairs.items():
        try:
            price = _decimal(pair.spot_price)
            if price > _ZERO:
                prices[ccy] = price
        except (ValueError, InvalidOperation):
            pass

    # A source failure never becomes an empty/zero ledger. Both execution paths are required.
    fills: dict[tuple, dict] = {}
    fees_known = state_store is not None
    sources = [("普通任务", state_store), ("循环市价抢币", market_snipe_store)]
    for name, store in sources:
        if store is None:
            continue
        try:
            limit = 10000 if name == "循环市价抢币" else 5000
            entries = await store.load_fills_since(start, until_ts_ms=end, limit=limit + 1)
            if len(entries) > limit:
                raise ValueError("成交条数超过读取上限")
            for entry in entries:
                raw = entry["fill"] if isinstance(entry, dict) else asdict(entry[1])
                if not start <= int(raw["ts_ms"]) < end:
                    continue
                ccy = extract_base_ccy(str(raw["symbol"]))
                scope.add(ccy)
                if raw.get("fill_id") in (None, ""):
                    raise ValueError("成交缺少 fill_id，无法确认手续费去重")
                key = (
                    str(raw["venue"]).lower(),
                    str(raw["inst_type"]).lower(),
                    str(raw["symbol"]).upper(),
                    str(raw["fill_id"]),
                )
                if key in fills and (
                    _decimal(fills[key]["fee"]) != _decimal(raw["fee"])
                    or str(fills[key]["fee_ccy"]).upper() != str(raw["fee_ccy"]).upper()
                ):
                    raise ValueError("重复成交的手续费记录不一致")
                fills[key] = raw
        except Exception as exc:
            fees_known = False
            notes.append(f"{name}成交账本未完整读取：{type(exc).__name__}（{exc}）")
    if state_store is None:
        notes.append("普通任务成交账本未配置")

    components: dict[str, dict[str, Decimal] | None] = {
        "funding": None,
        "interest": None,
        "fees": None,
    }
    # Keep gross receipts/payments before netting. A day's funding can flow both ways.
    flows: dict[str, tuple[dict[str, Decimal], dict[str, Decimal]] | None] = {
        key: None for key in components
    }

    def record_flow(
        receipts: dict[str, Decimal], payments: dict[str, Decimal], ccy: str, cash_delta: Decimal
    ) -> None:
        receipts[ccy] = receipts.get(ccy, _ZERO) + max(_ZERO, cash_delta)
        payments[ccy] = payments.get(ccy, _ZERO) + max(_ZERO, -cash_delta)

    gateway = None

    async def reference_price(currency: str) -> Decimal:
        if currency in _CASH:
            return Decimal("1")
        if currency not in prices:
            # Yesterday's closed assets are absent from the current position snapshot.
            # Fetch their public spot reference once, without rebuilding a position.
            fn = getattr(gateway, "get_ticker", None)
            symbol = f"{currency}USDT" if venue == "BINANCE" else f"{currency}-USDT"
            try:
                ticker = await fn(symbol, inst_type=InstrumentType.SPOT) if callable(fn) else None
                price = _decimal(ticker.ref_price if ticker is not None else None)
                if price <= _ZERO:
                    raise ValueError("现货参考价非正")
            except Exception as exc:
                raise ValueError(f"{currency} 缺少 USDT 折算价") from exc
            prices[currency] = price
            notes.append(f"{currency} 已补查当前现货参考价 {price} USDT，用于前一日账单折算")
        return prices[currency]

    if portfolio._has_credentials():
        try:
            async with portfolio._gateway_lock:
                gateway = await portfolio._get_gateway()
                for component, kind, title in [
                    ("funding", "8", "资金费"),
                    ("interest", "7", "借息"),
                ]:
                    try:
                        totals: dict[str, Decimal] = {}
                        receipts: dict[str, Decimal] = {}
                        payments: dict[str, Decimal] = {}
                        for row in await _bills(gateway, kind, start, end):
                            inst = str(row.get("instId") or "")
                            ccy = (
                                extract_base_ccy(inst)
                                if inst
                                else str(row.get("ccy") or "").upper()
                            )
                            if not ccy:
                                raise ValueError("账单缺少币种，无法核实统计口径")
                            if component == "funding" and inst and ccy in (traded_ccys or ()):
                                # Held that day, even if it did not trade and has been closed
                                # since. Funding is read first, so its interest counts too.
                                scope.add(ccy)
                            if (
                                scope
                                and ccy not in scope
                                and not (component == "interest" and ccy in _CASH)
                            ):
                                # A USDT funding bill without an instrument cannot be allocated safely.
                                if component == "funding" and not inst and ccy in _CASH:
                                    raise ValueError("资金费账单缺少合约，无法归属币种")
                                continue
                            value = row.get("pnl") if component == "funding" else row.get("balChg")
                            if value is None or value == "":
                                value = (
                                    row.get("balChg") if component == "funding" else row.get("pnl")
                                )
                            amount = _decimal(value)
                            currency = str(row.get("ccy") or "USDT").upper()
                            price = (
                                await reference_price(currency) if amount != _ZERO else Decimal("1")
                            )
                            # Bills use negative balance changes for costs; refunds remain negative costs.
                            amount = (
                                amount
                                * price
                                * (Decimal("-1") if component == "interest" else Decimal("1"))
                            )
                            totals[ccy] = totals.get(ccy, _ZERO) + amount
                            record_flow(
                                receipts,
                                payments,
                                ccy,
                                amount if component == "funding" else -amount,
                            )
                        components[component] = totals
                        flows[component] = (receipts, payments)
                    except Exception as exc:
                        notes.append(f"{title}账单未完整获取：{type(exc).__name__}（{exc}）")
        except Exception as exc:
            notes.append(f"账户账单连接失败：{type(exc).__name__}")
    else:
        notes.append("未配置账户只读凭据，无法查询资金费与借息账单")

    fee_totals: dict[str, Decimal] = {}
    fee_receipts: dict[str, Decimal] = {}
    fee_payments: dict[str, Decimal] = {}
    for raw in fills.values():
        ccy = extract_base_ccy(str(raw["symbol"]))
        try:
            amount = _decimal(raw["fee"])  # Positive cost, negative maker rebate.
            currency = str(raw["fee_ccy"]).upper()
            if amount == _ZERO:
                price = Decimal("1")
            elif currency in _CASH:
                price = Decimal("1")
            elif currency == ccy:
                price = _decimal(raw["fill_price"])
            else:
                async with portfolio._gateway_lock:
                    price = await reference_price(currency)
            if price is None or price <= _ZERO:
                raise ValueError(f"{currency or '未知手续费币种'} 缺少 USDT 折算价")
            fee_totals[ccy] = fee_totals.get(ccy, _ZERO) + amount * price
            record_flow(fee_receipts, fee_payments, ccy, -amount * price)
        except (ValueError, InvalidOperation) as exc:
            fees_known = False
            notes.append(f"{ccy} 手续费未完整折算：{exc}")
    components["fees"] = fee_totals if fees_known else None
    flows["fees"] = (fee_receipts, fee_payments) if fees_known else None

    # Recover current-cycle entry VWAPs from both stores, without changing the patrol's cache.
    basis_by_ccy: dict[str, Decimal | None] = {}
    position_rows: list[dict] = []
    for ccy, pair in pairs.items():
        pos_created_ts = getattr(pair, "position_created_ts_ms", None)
        opened_ts_ms = (
            int(pos_created_ts)
            if isinstance(pos_created_ts, int) and 0 < pos_created_ts <= generated
            else None
        )
        detail = None
        row: dict[str, Any] = {
            "base_ccy": ccy,
            "direction": pair.direction,
            "net_delta_usdt": pair.net_delta_usdt,
            "arb_notional_usdt": getattr(pair, "arb_notional_usdt", None),
            "net_apr_pct": getattr(pair, "net_apr_pct", None),
            "is_rate_inverted": bool(getattr(pair, "is_rate_inverted", False)),
            "opened_ts_ms": opened_ts_ms,
            "holding_hours": None,
        }
        basis_by_ccy[ccy] = None
        try:
            spot_qty, perp_qty = _decimal(pair.spot_base), _decimal(pair.perp_base)
            if spot_qty * perp_qty > _ZERO:
                raise ValueError("双腿同方向，不能按对冲基差计价")
            qty = min(abs(spot_qty), abs(perp_qty))
            if qty == _ZERO:
                basis_by_ccy[ccy] = _ZERO
                notes.append(f"{ccy} 无已配对双腿，基差为 0；单腿价格盈亏未计入资金费净收益")
            else:
                detail = await portfolio.get_portfolio_pair_detail(
                    perp_symbol=pair.perp_symbol,
                    spot_symbol=pair.spot_symbol,
                    direction=ArbDirection(pair.direction),
                    state_store=state_store,
                    market_snipe_store=market_snipe_store,
                )
                if not detail.open_orders_found:
                    raise ValueError("缺少本轮开仓成交成本（可能是外部仓位或历史账本缺失）")
                if detail.warnings and any("读取失败" in item for item in detail.warnings):
                    raise ValueError("开仓成交账本未完整读取")
                prices_now = [
                    _decimal(detail.spot_open_vwap),
                    _decimal(detail.perp_open_vwap),
                    _decimal(pair.spot_price),
                    _decimal(pair.perp_price),
                ]
                if any(price <= _ZERO for price in prices_now):
                    raise ValueError("开仓成本或当前双腿价格非正")
                if (
                    min(_decimal(detail.open_spot_qty_base), _decimal(detail.open_perp_qty_base))
                    < qty
                ):
                    raise ValueError("本地双腿成交数量不足以覆盖当前仓位")
                basis_by_ccy[ccy] = compute_basis_pnl_usdt(
                    qty_base=qty,
                    open_spot_price=prices_now[0],
                    open_perp_price=prices_now[1],
                    close_spot_price=prices_now[2],
                    close_perp_price=prices_now[3],
                    direction=ArbDirection(pair.direction),
                )
        except Exception as exc:
            notes.append(f"{ccy} 持仓基差未确认：{type(exc).__name__}（{exc}）")
        if detail is not None:
            det_ts = getattr(detail, "opened_since_ts_ms", None)
            if row["opened_ts_ms"] is None and isinstance(det_ts, int) and 0 < det_ts <= generated:
                row["opened_ts_ms"] = int(det_ts)
            det_hrs = _opt_decimal(getattr(detail, "holding_hours", None))
            if det_hrs is not None and det_hrs >= _ZERO:
                row["holding_hours"] = det_hrs
        row["basis_floating_pnl_usd"] = basis_by_ccy[ccy]
        position_rows.append(row)

    def total(component: str) -> Decimal | None:
        values = components[component]
        return sum(values.values(), _ZERO) if values is not None else None

    per_coin = []
    for ccy in sorted(
        scope | {c for values in components.values() if values is not None for c in values}
    ):
        row = {"base_ccy": ccy}
        for key in components:
            row[key] = components[key].get(ccy, _ZERO) if components[key] is not None else None
        for label, index in [("total_income_usd", 0), ("total_expense_usd", 1)]:
            row[label] = (
                sum((part[index].get(ccy, _ZERO) for part in flows.values()), _ZERO)
                if all(part is not None for part in flows.values())
                else None
            )
        row["basis_pnl_usd"] = basis_by_ccy.get(ccy)
        per_coin.append(row)
    equity = _opt_decimal(getattr(snapshot.account_health, "total_equity_usd", None))
    margin = _opt_decimal(getattr(snapshot.account_health, "margin_ratio", None))
    monitor = snapshot.capital_monitor

    mm_floor = Decimal("5.0")
    if venue == "OKX":
        try:
            mm_floor = RiskLedger().snapshot()["policy"].post_open
        except Exception:
            mm_floor = Decimal("5.0")

    adj_eq = _opt_decimal(getattr(monitor, "adjusted_equity_usd", None))
    if adj_eq is None:
        adj_eq = _opt_decimal(getattr(snapshot.account_health, "adjusted_equity_usd", None))
    if adj_eq is None:
        adj_eq = equity

    cur_mmr = _opt_decimal(getattr(monitor, "maintenance_margin_usd", None))
    if cur_mmr is None:
        cur_mmr = _opt_decimal(getattr(snapshot.account_health, "maintenance_margin_usd", None))
    if cur_mmr is None and adj_eq is not None and margin is not None and margin > _ZERO:
        cur_mmr = adj_eq / margin

    emp_mmr_pct = _opt_decimal(getattr(monitor, "empirical_portfolio_mmr_pct", None))
    eff_perp_mmr_pct = _opt_decimal(getattr(monitor, "effective_perp_mmr_pct", None))
    eff_margin_mmr_pct = _opt_decimal(getattr(monitor, "effective_margin_mmr_pct", None))
    if emp_mmr_pct is not None and emp_mmr_pct > _ZERO:
        mmr_rate_pct = emp_mmr_pct
        mmr_rate_source_label = "按当前持仓均MMR"
    elif eff_perp_mmr_pct is not None and eff_margin_mmr_pct is not None and (eff_perp_mmr_pct + eff_margin_mmr_pct) > _ZERO:
        mmr_rate_pct = eff_perp_mmr_pct + eff_margin_mmr_pct
        mmr_rate_source_label = "按参考双腿MMR"
    else:
        mmr_rate_pct = Decimal("6.5")
        mmr_rate_source_label = "按参考MMR"

    remaining_mmr_usd: Decimal | None = None
    mm_headroom_arb_usdt: Decimal | None = None
    if adj_eq is not None and cur_mmr is not None and mm_floor > _ZERO:
        remaining_mmr_usd = max(_ZERO, adj_eq / mm_floor - cur_mmr)
        if mmr_rate_pct > _ZERO:
            mm_headroom_arb_usdt = remaining_mmr_usd / (mmr_rate_pct / Decimal("100"))

    return build_daily_arbitrage_report(
        account_equity_usd=equity,
        margin_ratio=margin,
        safety_level=monitor.safety_level if monitor else "unknown",
        positions=position_rows,
        realized_funding_usd=total("funding"),
        realized_interest_usd=total("interest"),
        trading_cost_usd=total("fees"),
        basis_pnl_usd=sum((v for v in basis_by_ccy.values() if v is not None), _ZERO)
        if portfolio._has_credentials() and all(v is not None for v in basis_by_ccy.values())
        else None,
        data_note="；".join(dict.fromkeys(notes)),
        venue=venue,
        period_start_ts_ms=start,
        period_end_ts_ms=end,
        generated_ts_ms=generated,
        cashflow_breakdown={
            label: sum(flows[component][index].values(), _ZERO)
            if flows[component] is not None
            else None
            for label, component, index in [
                ("funding_income", "funding", 0),
                ("funding_expense", "funding", 1),
                ("interest_refund", "interest", 0),
                ("interest_expense", "interest", 1),
                ("fee_rebate", "fees", 0),
                ("fee_expense", "fees", 1),
            ]
        },
        per_coin=per_coin,
        risk_reasons=monitor.safety_reasons if monitor else [],
        available_margin_usd=monitor.available_margin_usd if monitor else None,
        arb_leverage=monitor.arb_leverage if monitor else None,
        net_delta_usd=snapshot.total_net_delta_usdt,
        imr_utilization_pct=getattr(monitor, "imr_utilization_pct", None) if monitor else None,
        total_arb_notional_usd=(
            getattr(monitor, "total_arb_notional_usd", None)
            or getattr(snapshot, "total_arb_notional_usdt", None)
        ),
        weighted_net_apr_pct=getattr(snapshot, "weighted_net_apr_pct", None),
        mm_floor=mm_floor,
        mm_headroom_mmr_usd=remaining_mmr_usd,
        mm_headroom_arb_usdt=mm_headroom_arb_usdt,
        mm_headroom_mmr_rate_pct=mmr_rate_pct,
        mm_headroom_source_label=mmr_rate_source_label,
    )
