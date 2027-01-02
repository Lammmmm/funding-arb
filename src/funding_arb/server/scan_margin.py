"""OKX scanner data adapter. Only public instrument rules survive a refresh.

Order answers "which coin is worth going after", so it uses the net carry per day of a
multi-day hold. Current borrow quota and margin room only describe what can be done
about a coin right now: they set its state, never its place among tradable coins.
"""

import asyncio
import time
from dataclasses import dataclass, replace
from decimal import Decimal
from statistics import median

from loguru import logger

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.exceptions import RateLimitError
from funding_arb.core.precision import exchange_size_to_base_qty, paired_order_increment
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.mapper import parse_okx_instrument_meta
from funding_arb.risk.entry_grade import REFUSED_GRADES
from funding_arb.risk.okx_v2 import ladder
from funding_arb.risk.scan_margin import ScanEstimate, estimate_addition
from funding_arb.risk.tier_plan import (
    MIN_ADDITION_USDT, Addition, Candidate, Leg, TierStatus, coin_cap, plan_additions, tier_status,
)
from funding_arb.risk.v2 import Coin, RiskPolicy, Tier, ZERO
from funding_arb.server.reverse_capacity import _account_after_reservations
from funding_arb.strategy.funding_analysis import DEFAULT_OKX_FEE_RATES
from funding_arb.strategy.scan_ranking import (
    ExpectedReturn, TradeOutlook, expected_return, trade_outlook,
)
from funding_arb.strategy.scan_rating import GRADES, ScanRating, rate_entry, settled_funding
from funding_arb.strategy.scanner import MarketOpportunity

D = Decimal
CASH = (Tier(ZERO, ZERO, ZERO, D(1)),)
# Below this the pool is only dust, and the position has to come from new releases.
MIN_READY_BORROW_USDT = D(100)
# Interest a planned loan must absorb without moving up a tier.
INTEREST_BUFFER_DAYS = 7
# Best first. The page keeps these on top, whatever they net per day.
PINNED_GRADES = tuple(name for name, *_ in GRADES if name not in REFUSED_GRADES)
# A coin at the edge of A changes its grade within seconds. Without this it would jump
# between the top and the bottom of the list from one refresh to the next.
PIN_KEEP_SEC = 600


@dataclass(frozen=True, slots=True)
class PlanLimits:
    """What the user allows a plan to use. The risk policy's own floor still applies."""

    target_mm: Decimal = D(6)
    coin_cap_usdt: Decimal | None = D(10000)


@dataclass(frozen=True, slots=True)
class ScanRow:
    item: MarketOpportunity
    estimate: ScanEstimate
    expected: ExpectedReturn | None
    # open: can add now. snipe: needs quota to be released first. busy: a task holds
    # the coin. unknown: quota or account unverified. blocked: cannot be added.
    state: str
    room: Decimal | None = None  # single-leg USDT the account could still carry
    tier: TierStatus | None = None  # on the current position, before any addition
    unit_usdt: Decimal = ZERO  # single-leg USDT per base unit
    held_usdt: Decimal = ZERO  # larger leg of the current position
    outlook: TradeOutlook | None = None
    addition: Addition | None = None
    plan_note: str = ""  # why the plan adds nothing here
    rating: ScanRating | None = None
    catch: ScanRating | None = None  # the same for the sniper, which has to wait for quota
    was: str | None = None  # grade above B it lost less than PIN_KEEP_SEC ago

    @property
    def graded_top(self):
        return self.rating is not None and self.rating.grade in PINNED_GRADES

    @property
    def pinned(self):
        return self.graded_top or self.was is not None

    @property
    def sort_key(self):
        group = (3 if self.expected is None else 2 if self.state == "blocked"
                 else 1 if self.expected.rate_note == "default" else 0)
        rates = (self.estimate.loan_rate, self.estimate.swap_rate)
        margin = sum(rates, ZERO) if None not in rates else D("Infinity")
        return (group, -(self.expected.net_bps if self.expected else ZERO), self.state != "open",
                margin, -self.item.score.net_apr_pct, self.item.symbol)


def pin_top_grades(rows):
    """Grade A or better first, the best on top, then what has just dropped out of it.

    Within each group nothing moves.
    """
    return sorted(rows, key=lambda row: PINNED_GRADES.index(row.rating.grade) if row.graded_top
                  else len(PINNED_GRADES) + (row.was is None))


def _expected(item, rates, spot=None, swap=None, settled=None):
    day_funding = settled.day_apr_pct if settled else None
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


def _promising(items):
    """Coins whose latest rate looks worth it. The others get the lowest grade anyway."""
    for item in items:
        latest = _expected(item, DEFAULT_OKX_FEE_RATES)
        if latest and latest.net_bps > 0 and latest.rate_note != "default":
            yield item


def _premium_bps(premium):
    if not premium or not premium.spot_price or not premium.perp_price:
        return None
    return (premium.perp_price / premium.spot_price - 1) * 10000


def _ratings(item, expected, settled, usual_borrow):
    """The grade with the quota there is now, and as if it still had to be caught."""
    premium, quota = item.premium, item.borrow_available_base
    price = premium.spot_price if premium else None
    ready = bool(price and quota is not None and quota * price >= MIN_READY_BORROW_USDT)
    rating, catch = (rate_entry(
        expected, settled, reverse=item.score.recommended_direction == ArbDirection.NEGATIVE,
        latest_net_apr_pct=item.score.net_apr_pct, premium_bps=_premium_bps(premium),
        quota_ready=quota_ready,
        volume_usdt=item.volume_24h_usdt, borrow_apr_pct=item.score.borrow_cost_apr_pct,
        usual_borrow_apr_pct=usual_borrow,
    ) for quota_ready in (ready, False))
    return {"rating": rating, "catch": catch}


def _plan_note(row, health, policy, limits, plan):
    """The first reason, in the order a trader would check, why nothing is added."""
    waiting = {"snipe": "当前借不到，抢到额度后再算", "busy": "该币已有任务占用",
               "unknown": "可借额度未核实", "blocked": row.estimate.note or "当前不能加仓"}
    if row.state in waiting:
        return waiting[row.state]
    expected = row.expected
    if expected is None:
        return "借币利率未核实"
    if expected.net_bps <= ZERO:
        return "按当前费率每天不赚钱"
    outlook = row.outlook
    if outlook and outlook.profit_bps <= ZERO:
        return (f"按历史平均，每 1 万 U 做一笔资金费约赚 {outlook.carry_bps:.0f} U、基差约 "
                f"{outlook.basis_bps:+.0f} U，不够付约 {outlook.cost_bps:.0f} U 的进出成本")
    floor = max(limits.target_mm, policy.post_open)
    if health.margin_ratio is not None and health.margin_ratio <= floor:
        return f"账户 MM 已不高于规划线 {floor * 100:.0f}%"
    tier, unit = row.tier, row.unit_usdt
    if tier and limits.coin_cap_usdt:
        cap = coin_cap(limits.coin_cap_usdt, tier.rate)
        if row.held_usdt + MIN_ADDITION_USDT > cap:
            return (f"保证金率 {tier.rate * 100:.2f}% 的币单边最多 {cap:.0f} U，"
                    f"现有 {row.held_usdt:.0f} U")
    rival = "保证金先给了每 100 U 赚得更多的币" if plan else "按剩余保证金能加的量，扣掉成本后赚不到什么"
    if tier and tier.next_rate is not None and tier.room * unit < MIN_ADDITION_USDT:
        return (f"本档只剩 {tier.room * unit:.0f} U，再加会整仓升到 {tier.next_rate * 100:.2f}%，"
                f"仅升档就多占 {tier.jump_usd:.0f} USD 保证金。{rival}")
    return rival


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
        self.usual_borrow = {}
        self.held = frozenset()
        self.top_seen = {}  # (symbol, direction) -> when last graded above B, and the grade
        self.lock = asyncio.Lock()

    async def held_symbols(self, account):
        """Perpetuals with an open position. A failed read keeps the last known set."""
        try:
            positions = await _read(account.get_all_swap_positions)
            self.held = frozenset(p.symbol for p in positions if p.position_base)
        except Exception as exc:
            logger.warning("扫描持仓币种读取失败: {}", type(exc).__name__)
        return self.held

    def _ordered(self, rows):
        """Order by return, and note which rows were graded above B a moment ago."""
        now = time.monotonic()
        self.top_seen = {k: v for k, v in self.top_seen.items() if now - v[0] < PIN_KEEP_SEC}
        result = []
        for row in rows:
            key = row.item.symbol, row.item.score.recommended_direction
            if row.graded_top:
                self.top_seen[key] = now, row.rating.grade
            elif key in self.top_seen:
                row = replace(row, was=self.top_seen[key][1])
            result.append(row)
        return sorted(result, key=lambda row: row.sort_key)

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
        """What longs paid over the past 24 hours and how long the sign has held, by symbol.

        Only coins whose latest rate looks worth it are read: the 24h figure can lower a
        coin's place but never raise it. A failed read is left out, not guessed.
        """
        now = time.monotonic()
        self.day_funding = {k: v for k, v in self.day_funding.items() if now < v[0]}
        # Three days, plus one 8-hour period that may be published late. Hourly contracts
        # settle 81 times in that window, which still fits one page.
        since = now_ms() - (72 + 9) * 3600 * 1000
        sem = asyncio.Semaphore(3)

        async def load(symbol):
            try:
                async with sem:
                    points = await _read(market.get_funding_rate_history, symbol,
                                         since_ts_ms=since, limit_per_page=100, max_pages=1)
                if points:
                    settled = settled_funding(points, now_ms())
                    self.day_funding[symbol] = (now + settled.good_for_sec(now_ms()), settled)
            except Exception as exc:
                logger.warning("扫描 24 小时资金费读取失败 {}: {}", symbol, type(exc).__name__)

        wanted = [i.symbol for i in _promising(items) if i.symbol not in self.day_funding]
        await asyncio.gather(*(load(s) for s in wanted))
        return {k: v[1] for k, v in self.day_funding.items()}

    async def _usual_borrow(self, market, items):
        """Median borrow rate of the past day by coin, to tell a low rate from a brief dip."""
        now = time.monotonic()
        self.usual_borrow = {k: v for k, v in self.usual_borrow.items() if now - v[0] < 600}
        sem = asyncio.Semaphore(3)

        async def load(ccy):
            try:
                async with sem:
                    rates = await _read(market.get_borrow_rate_history, ccy)
                if rates:
                    self.usual_borrow[ccy] = (now, median(rates))
            except Exception as exc:
                logger.warning("扫描 24 小时借币利率读取失败 {}: {}", ccy, type(exc).__name__)

        wanted = {i.base_ccy for i in _promising(items)
                  if i.score.recommended_direction == ArbDirection.NEGATIVE}
        await asyncio.gather(*(load(c) for c in sorted(wanted - self.usual_borrow.keys())))
        return {k: v[1] for k, v in self.usual_borrow.items()}

    async def rank(self, items, market, account, context, limits=PlanLimits()):
        if not items:
            return []
        day, usual = await asyncio.gather(
            self._day_funding(market, items), self._usual_borrow(market, items))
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
            rows = []
            for item in items:
                settled = day.get(item.symbol)
                expected = _expected(item, DEFAULT_OKX_FEE_RATES, settled=settled)
                rows.append(ScanRow(item, ScanEstimate(note="账户或档位未核实，手续费按普通用户费率估算"),
                                    expected, "unknown",
                                    **_ratings(item, expected, settled, usual.get(item.base_ccy))))
            return self._ordered(rows)

        def estimate(item):
            """Return the size estimate, row state, remaining room, tier status and coin."""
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
                return ScanEstimate(note="已有反向或逐仓持仓，不按新增仓位估算"), "blocked", None, None, None
            if not item.premium or not item.premium.spot_price or not item.premium.perp_price:
                return ScanEstimate(note="缺少双腿价格"), "blocked", None, None, None
            px = item.premium.spot_price * fx
            mark = (position.mark_price if position else item.premium.perp_price) * fx
            discounts = item.collateral_tiers if item.spot_collateral_eligible else ((D("Infinity"), ZERO),)
            # This is a tier-based comparison, not a preview of a specific leverage setting.
            coin = Coin(base, held, debt, perp, px, mark, discounts, loans, tiers,
                        tiers[0].max_leverage, loans[0].max_leverage, fee)
            tier = tier_status([Leg(loans, debt, px)] * reverse + [Leg(tiers, abs(perp), mark)])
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

            step = paired_order_increment(spot, swap)
            minimum = max(spot.min_size, exchange_size_to_base_qty(swap.min_size, swap))
            candidate = (coin, reverse, step, minimum, limit)

            def addition(quota):
                return estimate_addition(
                    coin, health, policy, reverse=reverse, fx=fx, step=step, minimum=minimum,
                    limit=quota, net_apr=item.score.net_apr_pct, blocked=blocked,
                )

            result = addition(limit)
            if blocked:
                return result, state, None, tier, candidate
            if limit is None:
                return result, "unknown", None, tier, candidate
            if reverse and limit * item.premium.spot_price < MIN_READY_BORROW_USDT:
                # Size the release that sniping waits for, as if the pool were not the limit.
                # What OKX lends this account at most stays one.
                lent = item.loan_room_usdt
                if lent is not None and lent < MIN_READY_BORROW_USDT:
                    most = f"{item.account_loan_quota.normalize():,f} {base}"
                    return (replace(result, note=f"OKX 最多借给这个账户 {most}，已经借满"),
                            "blocked", ZERO, tier, candidate)
                coins = tiers[-1].end
                if lent is not None:
                    coins = min(coins, lent / item.premium.spot_price)
                room = addition(coins).amount
                if room:
                    return result, "snipe", room, tier, candidate
                return (replace(result, note="保证金或档位不足，额度放出也开不了一笔"), "blocked", room,
                        tier, candidate)
            return result, "open" if result.amount else "blocked", result.amount, tier, candidate

        rows, candidates = [], []
        for item in items:
            try:
                result, state, room, tier, inputs = estimate(item)
            except (KeyError, ValueError, ArithmeticError, TypeError):
                result, state, room = ScanEstimate(note="缺少有效交易规则或档位"), "blocked", None
                tier = inputs = None
            spot, swap, _ = rules.get(("swap", item.base_ccy), (None, None, None))
            settled = day.get(item.symbol)
            expected = _expected(item, rates, spot, swap, settled)
            unit = held = ZERO
            if inputs:
                coin = inputs[0]
                unit = coin.px / fx
                held = max(abs(coin.perp), abs(coin.spot), coin.debt) * unit
            outlook = trade_outlook(
                expected, reverse=item.score.recommended_direction == ArbDirection.NEGATIVE,
                premium_bps=_premium_bps(item.premium),
            ) if expected else None
            rows.append(ScanRow(item, result, expected, state, room, tier, unit, held, outlook,
                                **_ratings(item, expected, settled, usual.get(item.base_ccy))))
            if state == "open" and expected:
                candidates.append(Candidate(
                    *inputs, profit=outlook.profit_bps / 10000,
                    debt_growth=(item.score.borrow_cost_apr_pct * INTEREST_BUFFER_DAYS / 36500
                                 if inputs[1] else ZERO),
                ))
        try:
            plan = {a.symbol: a for a in plan_additions(
                candidates, health, policy, target_mm=limits.target_mm, fx=fx,
                coin_cap_usdt=limits.coin_cap_usdt)}
        except (ValueError, ArithmeticError) as exc:
            logger.warning("扫描加仓规划不可用: {}", type(exc).__name__)
        else:
            rows = [replace(row, addition=plan.get(row.item.base_ccy),
                            plan_note="" if row.item.base_ccy in plan else
                            _plan_note(row, health, policy, limits, plan)) for row in rows]
        return self._ordered(rows)
