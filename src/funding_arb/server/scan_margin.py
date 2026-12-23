"""OKX scanner data adapter. Only public instrument rules survive a refresh.

Order answers "which coin is worth going after", so it uses the net carry per day of a
multi-day hold. Current borrow quota and margin room only describe what can be done
about a coin right now: they set its state, never its place among tradable coins.
"""

import asyncio
import time
from dataclasses import dataclass, replace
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
from funding_arb.strategy.funding_analysis import DEFAULT_OKX_FEE_RATES
from funding_arb.strategy.scan_ranking import ExpectedReturn, expected_return
from funding_arb.strategy.scanner import MarketOpportunity

D = Decimal
CASH = (Tier(ZERO, ZERO, ZERO, D(1)),)
# Below this the pool is only dust, and the position has to come from new releases.
MIN_READY_BORROW_USDT = D(100)


@dataclass(frozen=True, slots=True)
class ScanRow:
    item: MarketOpportunity
    estimate: ScanEstimate
    expected: ExpectedReturn | None
    # open: can add now. snipe: needs quota to be released first. busy: a task holds
    # the coin. unknown: quota or account unverified. blocked: cannot be added.
    state: str
    room: Decimal | None = None  # single-leg USDT the account could still carry

    @property
    def sort_key(self):
        group = (3 if self.expected is None else 2 if self.state == "blocked"
                 else 1 if self.expected.rate_note == "default" else 0)
        rates = (self.estimate.loan_rate, self.estimate.swap_rate)
        margin = sum(rates, ZERO) if None not in rates else D("Infinity")
        return (group, -(self.expected.net_bps if self.expected else ZERO), self.state != "open",
                margin, -self.item.score.net_apr_pct, self.item.symbol)


def _expected(item, rates, spot=None, swap=None, day_funding=None):
    """``day_funding`` is what longs paid over the past 24 hours, annualised."""
    reverse = item.score.recommended_direction == ArbDirection.NEGATIVE
    if reverse and not item.borrow_rate_confirmed:
        return None
    return expected_return(
        item.score.gross_funding_apr_pct, item.score.borrow_cost_apr_pct, reverse=reverse,
        spot_fee_bps=dict(rates.spot_group_taker_bps).get(
            spot.fee_group_id if spot else "", rates.spot_taker_bps),
        swap_fee_bps=dict(rates.swap_group_taker_bps).get(
            swap.fee_group_id if swap else "", rates.swap_taker_bps),
        day_funding_apr_pct=-day_funding if reverse and day_funding is not None else day_funding,
    )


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
        self.day_funding = {}
        self.held = frozenset()
        self.lock = asyncio.Lock()

    async def held_symbols(self, account):
        """Perpetuals with an open position. A failed read keeps the last known set."""
        try:
            positions = await _read(account.get_all_swap_positions)
            self.held = frozenset(p.symbol for p in positions if p.position_base)
        except Exception as exc:
            logger.warning("扫描持仓币种读取失败: {}", type(exc).__name__)
        return self.held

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

    async def _day_funding(self, market, items):
        """Annualised funding longs paid over the past 24 hours, by symbol.

        Only coins whose latest rate looks worth it are read: the 24h figure can lower a
        coin's place but never raise it. A failed read is left out, not guessed.
        """
        now = time.monotonic()
        self.day_funding = {k: v for k, v in self.day_funding.items() if now - v[0] < 600}
        # Count back from the newest settlement, not from now. Between a settlement and its
        # publication a plain 24h window holds two 8-hour periods instead of three.
        day_ms = 24 * 3600 * 1000
        since = now_ms() - day_ms - 9 * 3600 * 1000
        sem = asyncio.Semaphore(3)

        async def load(symbol):
            try:
                async with sem:
                    points = await _read(market.get_funding_rate_history, symbol,
                                         since_ts_ms=since, limit_per_page=34, max_pages=1)
                if points:
                    start = max(p.funding_ts_ms for p in points) - day_ms
                    settled = sum((p.realized_rate for p in points if p.funding_ts_ms > start), ZERO)
                    self.day_funding[symbol] = (now, settled * 365 * 100)
            except Exception as exc:
                logger.warning("扫描 24 小时资金费读取失败 {}: {}", symbol, type(exc).__name__)

        wanted = []
        for item in items:
            if item.symbol not in self.day_funding:
                latest = _expected(item, DEFAULT_OKX_FEE_RATES)
                if latest and latest.net_bps > 0 and latest.rate_note != "default":
                    wanted.append(item.symbol)
        await asyncio.gather(*(load(s) for s in wanted))
        return {k: v[1] for k, v in self.day_funding.items()}

    async def rank(self, items, market, account, context):
        if not items:
            return []
        day = await self._day_funding(market, items)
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
            # Return does not depend on the account, except for its fee tier.
            return sorted(
                (ScanRow(r, ScanEstimate(note="账户或档位未核实，手续费按普通用户费率估算"),
                         _expected(r, DEFAULT_OKX_FEE_RATES, day_funding=day.get(r.symbol)), "unknown") for r in items),
                key=lambda row: row.sort_key,
            )

        def estimate(item):
            """Return the size estimate, the row state and the account's remaining room."""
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
                return ScanEstimate(note="已有反向或逐仓持仓，不按新增仓位估算"), "blocked", None
            if not item.premium or not item.premium.spot_price or not item.premium.perp_price:
                return ScanEstimate(note="缺少双腿价格"), "blocked", None
            px = item.premium.spot_price * fx
            mark = (position.mark_price if position else item.premium.perp_price) * fx
            discounts = item.collateral_tiers if item.spot_collateral_eligible else ((D("Infinity"), ZERO),)
            # This is a tier-based comparison, not a preview of a specific leverage setting.
            coin = Coin(base, held, debt, perp, px, mark, discounts, loans, tiers,
                        tiers[0].max_leverage, loans[0].max_leverage, fee)
            blocked, state = "", "blocked"
            if base in busy:
                blocked, state = "任务占用中", "busy"
            elif reverse and item.borrow_supported is False:
                blocked = "不支持借币"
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

            def addition(quota):
                return estimate_addition(
                    coin, health, policy, reverse=reverse, fx=fx, step=paired_order_increment(spot, swap),
                    minimum=max(spot.min_size, exchange_size_to_base_qty(swap.min_size, swap)),
                    limit=quota, net_apr=item.score.net_apr_pct, blocked=blocked,
                )

            result = addition(limit)
            if blocked:
                return result, state, None
            if limit is None:
                return result, "unknown", None
            if reverse and limit * item.premium.spot_price < MIN_READY_BORROW_USDT:
                # Size the release that sniping waits for, as if quota were not the limit.
                room = addition(tiers[-1].end).amount
                if room:
                    return result, "snipe", room
                return replace(result, note="保证金或档位不足，额度放出也开不了一笔"), "blocked", room
            return result, "open" if result.amount else "blocked", result.amount

        rows = []
        for item in items:
            try:
                result, state, room = estimate(item)
            except (KeyError, ValueError, ArithmeticError, TypeError):
                result, state, room = ScanEstimate(note="缺少有效交易规则或档位"), "blocked", None
            spot, swap, _ = rules.get(("swap", item.base_ccy), (None, None, None))
            rows.append(ScanRow(item, result, _expected(item, rates, spot, swap, day.get(item.symbol)),
                                state, room))
        return sorted(rows, key=lambda row: row.sort_key)
