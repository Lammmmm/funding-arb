"""OKX scanner data adapter. Only public instrument rules survive a refresh."""

import asyncio
import time
from decimal import Decimal

from loguru import logger

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.exceptions import RateLimitError
from funding_arb.core.precision import exchange_size_to_base_qty, paired_order_increment
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.mapper import parse_okx_instrument_meta
from funding_arb.risk.okx_v2 import ladder
from funding_arb.risk.scan_margin import ScanEstimate, estimate_addition
from funding_arb.risk.v2 import Coin, RiskPolicy, Tier, ZERO
from funding_arb.server.reverse_capacity import _account_after_reservations

D = Decimal
CASH = (Tier(ZERO, ZERO, ZERO, D(1)),)


async def _read(fetch, *args, **kwargs):
    """One retry for an explicit read throttle, respecting the shared gateway backoff."""
    try:
        return await fetch(*args, **kwargs)
    except RateLimitError:
        await asyncio.sleep(2)
        return await fetch(*args, **kwargs)


class OkxScanMargin:
    def __init__(self):
        self.rules = {}
        self.lock = asyncio.Lock()

    async def _rules(self, market, items):
        async def get(path, **params):
            return await _read(market.http.get, "/api/v5/public/" + path, params=params, auth=False)

        async with self.lock:
            now = time.monotonic()
            self.rules = {k: v for k, v in self.rules.items() if now - v[0] < 300}
            bases = {r.base_ccy for r in items}
            missing = sorted(b for b in bases if ("swap", b) not in self.rules)
            loans = sorted({r.base_ccy for r in items if r.score.recommended_direction == ArbDirection.NEGATIVE
                            and ("loan", r.base_ccy) not in self.rules})
            if missing:
                spots, swaps = await asyncio.gather(
                    get("instruments", instType="SPOT"), get("instruments", instType="SWAP")
                )
                spot_rows = {r["instId"]: r for r in spots if r.get("state") == "live"}
                swap_rows = {r["instId"]: r for r in swaps if r.get("state") == "live"}

            # Use the shared OKX limiter. Cross-currency debt requires an individual
            # ccy query, while OKX accepts five swap families per request.
            sem = asyncio.Semaphore(3)

            async def load(group, loan):
                params = (dict(instType="MARGIN", ccy=group[0]) if loan else
                          dict(instType="SWAP", instFamily=",".join(b + "-USDT" for b in group)))
                try:
                    async with sem:
                        rows = await get("position-tiers", tdMode="cross", **params)
                except Exception as exc:
                    logger.warning("扫描档位读取失败 {}: {}", group, type(exc).__name__)
                    return
                for base in group:
                    try:
                        if loan:
                            self.rules["loan", base] = (now, ladder(rows))
                        else:
                            pair = base + "-USDT"
                            spot = parse_okx_instrument_meta(spot_rows[pair], InstrumentType.SPOT)
                            swap = parse_okx_instrument_meta(swap_rows[pair + "-SWAP"], InstrumentType.PERP)
                            tiers = ladder([r for r in rows if r.get("instFamily") == pair], swap)
                            self.rules["swap", base] = (now, (spot, swap, tiers))
                    except (KeyError, ArithmeticError, ValueError, TypeError):
                        logger.debug("扫描缺少有效档位 {}", base)

            await asyncio.gather(
                *(load(missing[i:i+5], False) for i in range(0, len(missing), 5)),
                *(load([b], True) for b in loans),
            )
            return {k: v[1] for k, v in self.rules.items()}

    async def rank(self, items, market, account, context):
        if not items:
            return []
        try:
            rules = await self._rules(market, items)
            # Sample after the potentially slow cold tier load, never cache account sizes.
            (health, balances), positions, fx, rates, profile, execution = await asyncio.gather(
                _read(account.get_account_health_and_balances), _read(account.get_all_swap_positions),
                _read(market.get_usdt_usd_rate), _read(account.get_account_trade_fee_rates),
                _read(account.get_account_config), context(),
            )
            if (not fx or fx <= 0 or rates.source != "account" or profile.acct_lv != "3"
                    or profile.pos_mode != "net_mode" or not 0 <= now_ms() - health.ts_ms <= 20000):
                raise ValueError("incomplete account data")
            policy = RiskPolicy.model_validate({k: execution[k] for k in RiskPolicy.model_fields if k in execution})
            health, busy = _account_after_reservations(health, execution)
            busy.update(execution.get("busy_symbols", ()))
            by_symbol = {p.symbol: p for p in positions}
            fee = max(rates.spot_taker_bps, rates.swap_taker_bps, ZERO) / 10000
        except Exception as exc:
            logger.warning("扫描保证金测算不可用: {}", type(exc).__name__)
            return [(r, ScanEstimate(note="账户或档位未核实，暂按净 APR 展示")) for r in items]

        def estimate(item):
            base = item.base_ccy
            reverse = item.score.recommended_direction == ArbDirection.NEGATIVE
            spot, swap, tiers = rules["swap", base]
            loans = rules["loan", base] if reverse else CASH
            position = by_symbol.get(item.symbol)
            wallet = balances.get(base)
            debt = wallet.liability_base if wallet else ZERO
            held = wallet.equity_base if wallet else ZERO
            perp = position.position_base if position else ZERO
            if ((position and position.margin_mode != "cross") or (reverse and (perp < 0 or held > 0))
                    or (not reverse and (perp > 0 or debt or held < 0))):
                return ScanEstimate(note="已有反向或逐仓持仓，不按新增仓位估算")
            if not item.premium or not item.premium.spot_price or not item.premium.perp_price:
                return ScanEstimate(note="缺少双腿价格")
            px = item.premium.spot_price * fx
            mark = (position.mark_price if position else item.premium.perp_price) * fx
            discounts = item.collateral_tiers if item.spot_collateral_eligible else ((D("Infinity"), ZERO),)
            # This is a tier-based comparison, not a preview of a specific leverage setting.
            coin = Coin(base, held, debt, perp, px, mark, discounts, loans, tiers,
                        tiers[0].max_leverage, loans[0].max_leverage, fee)
            blocked = ""
            if base in busy:
                blocked = "任务占用中"
            elif reverse and not item.borrow_rate_confirmed:
                blocked = "借币成本未核实"
            elif reverse and not profile.auto_loan:
                blocked = "未启用自动借币"
            elif not reverse and item.spot_collateral_eligible is None:
                blocked = "抵押折算未核实"
            elif profile.is_restricted or profile.risk_state_at_risk:
                blocked = "账户受限"
            if reverse:
                limit = item.borrow_available_base
            else:
                usdt = balances.get("USDT")
                cash = usdt.available_balance_base if usdt else None
                limit = max(ZERO, cash / (item.premium.spot_price * (1 + fee))) if cash is not None else None
            return estimate_addition(
                coin, health, policy, reverse=reverse, fx=fx, step=paired_order_increment(spot, swap),
                minimum=max(spot.min_size, exchange_size_to_base_qty(swap.min_size, swap)),
                limit=limit, net_apr=item.score.net_apr_pct, blocked=blocked,
            )

        rows = []
        for item in items:
            try:
                result = estimate(item)
            except (KeyError, ValueError, ArithmeticError, TypeError):
                result = ScanEstimate(note="缺少有效交易规则或档位")
            rows.append((item, result))
        return sorted(rows, key=lambda r: (
            r[1].income is None, -(r[1].income or ZERO), -r[0].score.net_apr_pct, r[0].symbol,
        ))
