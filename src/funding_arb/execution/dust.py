"""OKX residual cleanup. Never infer settlement from an acknowledgement or a rounded delta."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from uuid import uuid4

from loguru import logger

from funding_arb.core.enums import (
    ArbDirection,
    InstrumentType,
    MarginMode,
    OrderSide,
    OrderType,
    VenueId,
)
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.precision import base_qty_to_exchange_size, rebalance_market_batches
from funding_arb.core.types import OrderRequest
from funding_arb.execution.rebalance import execute_rebalance_market
from funding_arb.gateways.okx import dust
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.exposure import is_cleanup_candidate, min_order_notional_usdt


@dataclass(frozen=True)
class CleanupPlan:
    ccy: str
    balance: dust.TailBalance
    price: Decimal
    min_buy: Decimal

    @property
    def convert(self):
        return self.balance.spot > 0 and not self.balance.perp


def _validate_close_tail_direction(direction: ArbDirection, bal: dust.TailBalance) -> None:
    if direction == ArbDirection.POSITIVE:
        if bal.debt or bal.spot < 0 or bal.perp > 0:
            raise ValueError("正套平仓后方向异常，已停止清理")
    elif bal.perp < 0:
        raise ValueError("反套平仓后永续方向异常，已停止清理")


def _stage1_guard_check(
    direction: ArbDirection,
    bal: dust.TailBalance,
    price: Decimal,
    baseline: tuple[Decimal, Decimal] | None,
) -> None:
    if baseline is None:
        if abs(bal.perp) * price > Decimal("500") or max(abs(bal.spot), bal.debt) * price > Decimal("500"):
            raise ValueError("残余金额超出常规收尾上限，已停止自动市价收口，请手动核对")
        return
    before_spot, before_perp = baseline
    if abs(bal.perp) > abs(before_perp):
        raise ValueError("永续残余超出平仓前基线，已停止自动市价收口")
    perp_cap = max(Decimal("500"), abs(before_perp) * price * Decimal("0.05"))
    if abs(bal.perp) * price > perp_cap:
        raise ValueError("永续残余超出安全收口上限，已停止自动市价收口，请手动核对")
    spot_cap = max(Decimal("500"), abs(before_spot) * price * Decimal("0.10"))
    if direction == ArbDirection.NEGATIVE:
        allowed_debt = abs(before_spot) + max(Decimal("5") / price, abs(before_spot) * Decimal("0.01"))
        if bal.debt > allowed_debt or bal.debt * price > spot_cap:
            raise ValueError("超额借币负债超出安全收口上限，已停止自动市价收口，请手动核对")
    else:
        if bal.spot > before_spot or bal.spot * price > spot_cap:
            raise ValueError("剩余现货超出安全收口上限，已停止自动市价收口，请手动核对")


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
    spot_meta = await gw.get_instrument_meta(spot, InstrumentType.SPOT)
    perp_meta = None
    if bal.perp:
        swap_quote, perp_meta = await asyncio.gather(
            gw.get_ticker(perp),
            gw.get_instrument_meta(perp, InstrumentType.PERP),
        )
        if not swap_quote or swap_quote.symbol != perp or not swap_quote.ask or swap_quote.ask <= 0:
            raise ValueError("无法获取永续卖一价")
        price = max(price, swap_quote.ask)
    spot_min_usdt = min_order_notional_usdt(spot_meta, price)
    perp_min_usdt = min_order_notional_usdt(perp_meta, price) if perp_meta is not None else None
    if not is_cleanup_candidate(
        bal.spot,
        bal.debt,
        bal.perp,
        price,
        spot_min_usdt=spot_min_usdt,
        perp_min_usdt=perp_min_usdt,
    ):
        raise ValueError("没有可清理零头，或单腿金额达到最小下单额，或持仓方向不符")
    if bal.perp and perp_meta is not None and rebalance_market_batches(abs(bal.perp), perp_meta, price) != (abs(bal.perp),):
        raise ValueError("永续余仓无法一笔精确平掉")
    min_buy = Decimal("0")
    if bal.debt:
        min_buy = spot_meta.min_size
        if min_buy <= 0:
            raise ValueError("现货最小买入数量无法核实，已停止清理")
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
    baseline: tuple[Decimal, Decimal] | None = None,
) -> dust.TailBalance:
    """Two-stage bounded sweep: (1) market-close orderable tails, (2) dust APIs below min order."""
    if initial == dust.TailBalance():
        return initial
    _validate_close_tail_direction(direction, initial)

    spot = f"{ccy}-USDT"
    perp = f"{spot}-SWAP"
    spot_inst = InstrumentType.SPOT if direction == ArbDirection.POSITIVE else InstrumentType.MARGIN
    profile, spot_ticker, spot_meta = await asyncio.gather(
        gw.get_account_config(force_refresh=True),
        gw.get_ticker(spot),
        gw.get_instrument_meta(spot, spot_inst),
    )
    if profile.acct_lv not in {"3", "4"} or profile.pos_mode != "net_mode":
        raise ValueError("仅支持 OKX 跨币种或组合保证金账户的单向持仓")
    if not spot_ticker or spot_ticker.symbol != spot or not spot_ticker.ask or spot_ticker.ask <= 0:
        raise ValueError("无法获取现货卖一价")
    spot_price = spot_ticker.ask
    price = spot_price
    perp_meta = None
    perp_price = spot_price
    if initial.perp:
        swap_quote, perp_meta = await asyncio.gather(
            gw.get_ticker(perp),
            gw.get_instrument_meta(perp, InstrumentType.PERP),
        )
        if not swap_quote or swap_quote.symbol != perp or not swap_quote.ask or swap_quote.ask <= 0:
            raise ValueError("无法获取永续卖一价")
        perp_price = swap_quote.ask
        price = max(price, perp_price)

    spot_min_usdt = min_order_notional_usdt(spot_meta, price)
    perp_min_usdt = min_order_notional_usdt(perp_meta, price) if perp_meta is not None else None
    current = initial

    # Stage 1: reduce orderable tails via standard market orders down to < min order size.
    if not is_cleanup_candidate(
        current.spot,
        current.debt,
        current.perp,
        price,
        spot_min_usdt=spot_min_usdt,
        perp_min_usdt=perp_min_usdt,
    ):
        _stage1_guard_check(direction, current, price, baseline)
        if await dust.read_tail(gw, ccy) != current:
            raise ValueError("复核期间仓位发生变化，已停止清理")

        # 1A: Spot/Margin orderable excess debt or remaining spot balance (max 2 shrinking passes).
        for _ in range(2):
            if direction == ArbDirection.NEGATIVE and current.debt > 0:
                _, buy_qty = base_qty_to_exchange_size(
                    current.debt, spot_meta, strict_min_check=False, ref_price=spot_price
                )
                if buy_qty <= 0:
                    break
                prev = current
                req = OrderRequest(
                    client_order_id=uuid4().hex,
                    venue=VenueId.OKX,
                    symbol=spot,
                    inst_type=InstrumentType.MARGIN,
                    side=OrderSide.BUY,
                    order_type=OrderType.MARKET,
                    qty_base=buy_qty,
                    price=spot_price,
                    margin_mode=MarginMode.CROSS,
                    auto_borrow_repay=True,
                    tag="arbdust",
                )
                res = await execute_rebalance_market(gw, req, spot_meta)
                if res.status != "filled":
                    raise GatewayError(res.warning or "市价买回超额负债未确认全部成交，请核对账户")
                for delay in (0, 0.4, 0.8, 1.5, 2):
                    await asyncio.sleep(delay)
                    current = await dust.read_tail(gw, ccy)
                    if current.perp != prev.perp or current.debt > prev.debt:
                        raise ValueError("市价买回超额负债后仓位异常，已停止清理，请核对账户")
                    if current.debt < prev.debt or (not current.debt and current.spot >= 0):
                        break
                else:
                    raise GatewayError("市价买回超额负债尚未确认结算，请核对账户，勿重复提交")
                if "市价买回超额负债" not in steps:
                    steps.append("市价买回超额负债")
                if not current.debt:
                    break
            elif direction == ArbDirection.POSITIVE and current.spot > 0 and not current.debt:
                _, sell_qty = base_qty_to_exchange_size(
                    current.spot, spot_meta, strict_min_check=False, ref_price=spot_price
                )
                if sell_qty <= 0:
                    break
                prev = current
                req = OrderRequest(
                    client_order_id=uuid4().hex,
                    venue=VenueId.OKX,
                    symbol=spot,
                    inst_type=InstrumentType.SPOT,
                    side=OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    qty_base=sell_qty,
                    price=spot_price,
                    margin_mode=MarginMode.CASH,
                    auto_borrow_repay=False,
                    reduce_only=False,
                    tag="arbdust",
                )
                res = await execute_rebalance_market(gw, req, spot_meta)
                if res.status != "filled":
                    raise GatewayError(res.warning or "市价卖出余币未确认全部成交，请核对账户")
                for delay in (0, 0.4, 0.8, 1.5, 2):
                    await asyncio.sleep(delay)
                    current = await dust.read_tail(gw, ccy)
                    if current.perp != prev.perp or current.debt or current.spot > prev.spot:
                        raise ValueError("市价卖出余币后仓位异常，已停止清理，请核对账户")
                    if current.spot < prev.spot:
                        break
                else:
                    raise GatewayError("市价卖出余币尚未确认结算，请核对账户，勿重复提交")
                if "市价卖出余币" not in steps:
                    steps.append("市价卖出余币")
                break
            else:
                break

        # 1B: Perpetual orderable remainder (if still not a sub-minimum cleanup candidate).
        if (
            current.perp
            and perp_meta is not None
            and not is_cleanup_candidate(
                current.spot,
                current.debt,
                current.perp,
                price,
                spot_min_usdt=spot_min_usdt,
                perp_min_usdt=perp_min_usdt,
            )
        ):
            _, perp_qty = base_qty_to_exchange_size(
                abs(current.perp), perp_meta, strict_min_check=False, ref_price=perp_price
            )
            if perp_qty > 0:
                prev = current
                req = OrderRequest(
                    client_order_id=uuid4().hex,
                    venue=VenueId.OKX,
                    symbol=perp,
                    inst_type=InstrumentType.PERP,
                    side=OrderSide.SELL if current.perp > 0 else OrderSide.BUY,
                    order_type=OrderType.MARKET,
                    qty_base=perp_qty,
                    price=perp_price,
                    reduce_only=True,
                    tag="arbdust",
                )
                res = await execute_rebalance_market(gw, req, perp_meta)
                if res.status != "filled":
                    raise GatewayError(res.warning or "永续只减仓未确认全部成交，请核对账户")
                for delay in (0, 0.4, 0.8, 1.5, 2):
                    await asyncio.sleep(delay)
                    current = await dust.read_tail(gw, ccy)
                    if abs(current.perp) < abs(prev.perp):
                        break
                else:
                    raise GatewayError("永续只减仓尚未确认结算，请核对账户，勿重复提交")
                if "永续只减仓" not in steps:
                    steps.append("永续只减仓")

    if current == dust.TailBalance():
        return current
    _validate_close_tail_direction(direction, current)

    # Stage 2: sub-minimum dust cleanup via OKX one-click-repay-v2 / reduceOnly / easy-convert.
    before_stage2 = current
    plan = await plan_cleanup(gw, ccy)
    if plan.balance != before_stage2:
        raise ValueError("复核期间仓位发生变化，已停止清理")
    current = await execute_cleanup(gw, plan)
    if before_stage2.debt and not current.debt and "USDT 还币" not in steps:
        steps.append("USDT 还币")
    if before_stage2.perp and not current.perp and "永续只减仓" not in steps:
        steps.append("永续只减仓")
    if plan.convert and not current.spot and "余币兑换 USDT" not in steps:
        steps.append("余币兑换 USDT")
    if not plan.convert and not current.debt and not current.perp and current.spot > 0:
        # A minimum-size buy to repay may have left a positive spot balance.
        if before_stage2.debt and current.spot + before_stage2.debt > max(
            plan.min_buy, before_stage2.debt
        ) * Decimal("1.05"):
            raise ValueError("还币后余币超出预计买量范围，未兑换")
        if not before_stage2.debt and before_stage2.spot != current.spot:
            raise ValueError("永续平仓期间现货发生变化，未兑换")
        conversion = await plan_cleanup(gw, ccy)
        if not conversion.convert or conversion.balance != current:
            raise ValueError("余币数量变化，未兑换")
        current = await execute_cleanup(gw, conversion)
        if not current.spot and "余币兑换 USDT" not in steps:
            steps.append("余币兑换 USDT")
    return current
