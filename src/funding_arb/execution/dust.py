"""OKX residual cleanup. Never infer settlement from an acknowledgement or a rounded delta."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from uuid import uuid4

from loguru import logger

from funding_arb.core.enums import ArbDirection, InstrumentType, OrderSide, OrderType, VenueId
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.precision import rebalance_market_batches
from funding_arb.core.types import OrderRequest
from funding_arb.execution.rebalance import execute_rebalance_market
from funding_arb.gateways.okx import dust
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.exposure import DUST_LEG_LIMIT_USDT, is_cleanup_candidate


@dataclass(frozen=True)
class CleanupPlan:
    ccy: str
    balance: dust.TailBalance
    price: Decimal
    min_buy: Decimal

    @property
    def convert(self):
        return self.balance.spot > 0 and not self.balance.perp


async def plan_cleanup(gw: OkxExchangeGateway, ccy: str) -> CleanupPlan:
    spot = f"{ccy}-USDT"
    perp = f"{spot}-SWAP"
    profile, ticker, bal = await asyncio.gather(
        gw.get_account_config(force_refresh=True),
        gw.get_ticker(spot),
        dust.read_tail(gw, ccy),
    )
    if profile.acct_lv not in {"3", "4"} or profile.pos_mode != "net_mode":
        raise ValueError("仅支持 OKX 跨币种或组合保证金账户的单向持仓")
    if not ticker or ticker.symbol != spot or not ticker.ask or ticker.ask <= 0:
        raise ValueError("无法获取现货卖一价")
    price = ticker.ask
    if bal.perp:
        swap_quote, meta = await asyncio.gather(
            gw.get_ticker(perp),
            gw.get_instrument_meta(perp, InstrumentType.PERP),
        )
        if not swap_quote or swap_quote.symbol != perp or not swap_quote.ask or swap_quote.ask <= 0:
            raise ValueError("无法获取永续卖一价")
        price = max(price, swap_quote.ask)
    if not is_cleanup_candidate(bal.spot, bal.debt, bal.perp, price):
        raise ValueError("没有可清理零头，或单腿金额达到 1 USDT，或持仓方向不符")
    if bal.perp and rebalance_market_batches(abs(bal.perp), meta, price) != (abs(bal.perp),):
        raise ValueError("永续余仓无法一笔精确平掉")
    min_buy = Decimal("0")
    if bal.debt:
        meta = await gw.get_instrument_meta(spot, InstrumentType.SPOT)
        min_buy = meta.min_size
        if min_buy <= 0 or min_buy * price >= DUST_LEG_LIMIT_USDT:
            raise ValueError("现货最小买入金额无法核实或已达到 1 USDT，已停止清理")
    return CleanupPlan(ccy, bal, price, min_buy)


async def execute_cleanup(gw: OkxExchangeGateway, plan: CleanupPlan) -> dust.TailBalance:
    ccy, before = plan.ccy, plan.balance
    if before.debt:
        await dust.check_repay(gw, ccy, before.debt, max(before.debt, plan.min_buy) * plan.price)
    elif plan.convert:
        await dust.check_convert(gw, ccy, before.spot)
    if await dust.read_tail(gw, ccy) != before:
        raise ValueError("账户数量已变化，请重新预览")

    logger.info("OKX 零头清理开始 {} {}", ccy, before)
    current = before
    if before.debt:
        await dust.repay_usdt(gw, ccy)
        for delay in (0.4, 0.8, 1, 2, 2):
            await asyncio.sleep(delay)
            current = await dust.read_tail(gw, ccy)
            if current.perp != before.perp or current.debt > before.debt:
                raise ValueError("还币后仓位发生变化，已停止，请核对账户")
            if not current.debt and current.spot >= 0:
                break
        else:
            raise GatewayError("还币尚未确认，未平永续，请核对还币记录，勿重复提交")

    if before.perp:
        symbol = f"{ccy}-USDT-SWAP"
        meta = await gw.get_instrument_meta(symbol, InstrumentType.PERP)
        request = OrderRequest(
            client_order_id=uuid4().hex,
            venue=VenueId.OKX,
            symbol=symbol,
            inst_type=InstrumentType.PERP,
            side=OrderSide.SELL if before.perp > 0 else OrderSide.BUY,
            order_type=OrderType.MARKET,
            qty_base=abs(before.perp),
            price=plan.price,
            reduce_only=True,
            tag="arbdust",
        )
        result = await execute_rebalance_market(gw, request, meta)
        logger.info(
            "OKX 零头平仓 {} {} {}", ccy, result.orders[-1].exchange_order_id, result.status
        )
        if result.status != "filled" or result.filled_qty_base != abs(before.perp):
            raise GatewayError("永续未确认全部成交，请核对账户，勿重复提交")
    elif plan.convert:
        await dust.convert_usdt(gw, ccy)

    # A conversion may be asynchronous. Return an explicit residual if it hasn't settled.

    for delay in (0, 0.5, 1, 2):
        await asyncio.sleep(delay)
        current = await dust.read_tail(gw, ccy)
        if not current.perp and not current.debt and (not plan.convert or not current.spot):
            break
    logger.info("OKX 零头清理复核 {} {}", ccy, current)
    return current


async def sweep_after_close(
    gw: OkxExchangeGateway,
    ccy: str,
    direction: ArbDirection,
    initial: dust.TailBalance,
    *,
    steps: list[str],
) -> dust.TailBalance:
    """One bounded pass. Never retry a write or convert an unrelated deposit."""
    if initial == dust.TailBalance():
        return initial
    if direction == ArbDirection.POSITIVE:
        if initial.debt or initial.spot < 0 or initial.perp > 0:
            raise ValueError("正套平仓后方向异常，已停止清理")
    elif initial.perp < 0:
        raise ValueError("反套平仓后永续方向异常，已停止清理")

    plan = await plan_cleanup(gw, ccy)
    if plan.balance != initial:
        raise ValueError("复核期间仓位发生变化，已停止清理")
    current = await execute_cleanup(gw, plan)
    if initial.debt and not current.debt:
        steps.append("USDT 还币")
    if initial.perp and not current.perp:
        steps.append("永续只减仓")
    if plan.convert and not current.spot:
        steps.append("余币兑换 USDT")
    if not plan.convert and not current.debt and not current.perp and current.spot > 0:
        # A minimum-size buy to repay may have left a positive spot balance.
        if initial.debt and current.spot + initial.debt > max(plan.min_buy, initial.debt) * Decimal(
            "1.05"
        ):
            raise ValueError("还币后余币超出预计买量范围，未兑换")
        if not initial.debt and initial.spot != current.spot:
            raise ValueError("永续平仓期间现货发生变化，未兑换")
        conversion = await plan_cleanup(gw, ccy)
        if not conversion.convert or conversion.balance != current:
            raise ValueError("余币数量变化，未兑换")
        current = await execute_cleanup(gw, conversion)
        if not current.spot:
            steps.append("余币兑换 USDT")
    return current
