"""Strict REST reads and single-currency OKX operations for manual tail cleanup."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from funding_arb.core.enums import InstrumentType
from funding_arb.core.exceptions import GatewayError
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import parse_okx_swap_position

ZERO = Decimal("0")


@dataclass(frozen=True)
class TailBalance:
    spot: Decimal = ZERO
    debt: Decimal = ZERO
    perp: Decimal = ZERO


def _amount(row, field):
    try:
        value = Decimal(str(row.get(field)))
    except InvalidOperation as exc:
        raise GatewayError(f"OKX 未提供有效的 {field}，已停止清理") from exc
    if not value.is_finite():
        raise GatewayError(f"OKX {field} 非有限数")
    return value


async def read_tail(gw: OkxExchangeGateway, ccy: str) -> TailBalance:
    """Use instId for swaps. The margin currency field may be empty."""
    spot = f"{ccy}-USDT"
    swap = f"{spot}-SWAP"

    async def read(path, **params):
        return await gw.http.get(
            "/api/v5/" + path, params=params, auth=True, require_data_list=True
        )

    balances, positions, spot_orders, swap_orders = await asyncio.gather(
        read("account/balance", ccy=ccy),
        read("account/positions", instType="SWAP"),
        read("trade/orders-pending", instId=spot),
        read("trade/orders-pending", instId=swap),
    )
    if spot_orders or swap_orders:
        raise ValueError(f"{ccy} 有未完成委托，请先核对挂单")
    if len(balances) != 1 or not isinstance(balances[0].get("details"), list):
        raise GatewayError("OKX 余额快照不完整")
    rows = balances[0]["details"]
    if len(rows) > 1 or (rows and rows[0].get("ccy") != ccy):
        raise GatewayError("OKX 返回的余额币种不匹配")
    equity = debt = perp = ZERO
    if rows:
        row = rows[0]
        equity = _amount(row, "eq")
        debt = abs(_amount(row, "liab"))
        if _amount(row, "frozenBal") or (not debt and _amount(row, "interest")):
            raise ValueError("余额被冻结或仍有待结算利息，请稍后复核")
    for row in positions:
        symbol = row.get("instId")
        if not symbol:
            raise GatewayError("OKX 持仓缺少合约标识")
        if not symbol.startswith(ccy + "-") or not _amount(row, "pos"):
            continue
        if perp or symbol != swap or row.get("mgnMode") != "cross" or row.get("posSide") != "net":
            raise ValueError("仅支持单一全仓净持仓的 USDT 永续")
        meta = await gw.get_instrument_meta(swap, InstrumentType.PERP)
        pos = parse_okx_swap_position(row, meta)
        if pos is None or meta.symbol != swap or meta.base_ccy != ccy or meta.quote_ccy != "USDT":
            raise GatewayError("无法核实永续合约单位")
        perp = pos.position_base
    return TailBalance(equity, debt, perp)


async def check_repay(gw: OkxExchangeGateway, ccy: str, debt: Decimal, estimate: Decimal):
    rows = await gw.http.get("/api/v5/trade/one-click-repay-currency-list-v2", auth=True)
    if len(rows) != 1:
        raise GatewayError("无法获取 OKX 可还币列表")
    debts = [_amount(r, "debtAmt") for r in rows[0].get("debtData", []) if r.get("debtCcy") == ccy]
    if debts != [debt]:
        raise ValueError("OKX 可还负债与账户负债不一致，请刷新")
    if not any(
        r.get("repayCcy") == "USDT" and _amount(r, "repayAmt") >= estimate
        for r in rows[0].get("repayData", [])
    ):
        raise ValueError("OKX 未提供足够的可还款 USDT")


async def check_convert(gw: OkxExchangeGateway, ccy: str, equity: Decimal):
    rows = await gw.http.get(
        "/api/v5/trade/easy-convert-currency-list", params={"source": "1"}, auth=True
    )
    if len(rows) != 1 or "USDT" not in rows[0].get("toCcy", []):
        raise ValueError("当前不可小额兑换至 USDT")
    amounts = [
        _amount(r, "fromAmt") for r in rows[0].get("fromData", []) if r.get("fromCcy") == ccy
    ]
    # Balance and convert endpoints round the last significant digit differently.
    if len(amounts) != 1 or amounts[0] <= 0 or abs(amounts[0] - equity) > equity * Decimal("1e-12"):
        raise ValueError(f"{ccy} 暂不可兑换或可兑数量与余额不符")


async def repay_usdt(gw: OkxExchangeGateway, ccy: str):
    rows = await gw.http.post(
        "/api/v5/trade/one-click-repay-v2", body={"debtCcy": ccy, "repayCcyList": ["USDT"]}
    )
    if (
        len(rows) != 1
        or rows[0].get("debtCcy") != ccy
        or rows[0].get("repayCcyList") != ["USDT"]
        or not rows[0].get("ts")
    ):
        raise GatewayError("还币回执异常，请核对账户，勿重复提交", outcome_unknown=True)


async def convert_usdt(gw: OkxExchangeGateway, ccy: str):
    rows = await gw.http.post(
        "/api/v5/trade/easy-convert", body={"fromCcy": [ccy], "toCcy": "USDT", "source": "1"}
    )
    if (
        len(rows) != 1
        or rows[0].get("fromCcy") != ccy
        or rows[0].get("toCcy") != "USDT"
        or rows[0].get("status") not in {"running", "filled"}
    ):
        raise GatewayError("小额兑换未确认，请核对账户，勿重复提交", outcome_unknown=True)
