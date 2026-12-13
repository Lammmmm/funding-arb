"""Read-only OKX acctLv=3 adapter. All endpoints used here are GET requests."""

import asyncio
import hashlib
import time
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.exceptions import RateLimitError
from funding_arb.core.precision import exchange_size_to_base_qty, paired_order_increment
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.mapper import parse_okx_funding_snapshot
from funding_arb.risk.v2 import ONE, ZERO, Coin, Frame, Tier

D = Decimal
RULE_TTL_MS = 20000
MARKET_SNIPE_RULE_TTL_MS = 120000
_RULE_CACHES: dict[tuple[str, bool, str], dict] = {}


def _rule_cache(gw):
    credentials = getattr(gw.http, "credentials", None)
    if credentials is None:
        # Test/custom transports have their own isolated scope.
        if not hasattr(gw.http, "_v2_rule_cache"):
            gw.http._v2_rule_cache = {}
        return gw.http._v2_rule_cache
    identity = hashlib.sha256(credentials.api_key.encode()).hexdigest()
    key = (identity, credentials.simulated, str(getattr(gw.http, "base_url", "")))
    return _RULE_CACHES.setdefault(key, {})


def number(row, key, *, signed=False):
    v = row.get(key)
    if v is None or v == "":
        raise ValueError(f"缺少 OKX 字段 {key}")
    n = D(str(v))
    if not n.is_finite() or (not signed and n < 0):
        raise ValueError(f"OKX 字段 {key} 无效")
    return n


def debt(row):
    return abs(number(row, "liab", signed=True))


def ladder(rows, meta=None):
    result = []
    ceiling = ZERO
    for r in sorted(rows, key=lambda v: int(v["tier"])):
        end = exchange_size_to_base_qty(number(r, "maxSz"), meta) if meta else number(r, "maxSz")
        lower = number(r, "minSz")
        lower = exchange_size_to_base_qty(lower, meta) if meta else lower
        # OKX may publish inclusive whole-contract intervals, e.g. 12000 then 12001.
        gap = exchange_size_to_base_qty(ONE, meta) if meta and result else ZERO
        if end <= ceiling or not ceiling <= lower <= ceiling + gap:
            raise ValueError("保证金阶梯不连续")
        tier = Tier(end, number(r, "mmr"), number(r, "imr"), number(r, "maxLever"))
        if not ZERO < tier.mm <= tier.im <= ONE or tier.max_leverage < ONE:
            raise ValueError("保证金阶梯比率无效")
        ceiling = end
        result.append(tier)
    if not result:
        raise ValueError("缺少该币种官方保证金阶梯")
    return tuple(result)


async def read_frame(gw, symbol, direction, slippage_bps, *, closing=False, market_snipe=False,
                     renewal_orders=()):
    """Read the account and target limits in USD using the USDT/USD index."""

    cache = _rule_cache(gw)
    rule_ttl_ms = MARKET_SNIPE_RULE_TTL_MS if market_snipe else RULE_TTL_MS

    async def fetch(path, params):
        for delay in (2, 4, None):
            try:
                return await gw.http.get(
                    "/api/v5/" + path, params=params, auth=path.startswith(("account/", "trade/"))
                )
            except RateLimitError:
                if delay is None:
                    raise
                await asyncio.sleep(delay)

    async def get(path, **params):
        cached_rule = (path in {"public/discount-rate-interest-free-quota", "account/trade-fee",
                               "public/position-tiers"}
                       or path == "public/instruments" and params.get("instType") == "MARGIN")
        if not cached_rule:
            return await fetch(path, params)
        key = (path, tuple(sorted(params.items())))
        entry = cache.get(key)
        monotonic_ms = time.monotonic_ns() // 1_000_000
        if entry is not None and 0 <= monotonic_ms - entry[0] < rule_ttl_ms:
            return deepcopy(entry[1])
        pending_key = ("pending", asyncio.get_running_loop(), key)
        job = cache.get(pending_key)
        if job is None:
            async def load_rule():
                try:
                    rows = await fetch(path, params)
                    # Failed/empty responses must never poison the short cache.
                    if rows:
                        cache[key] = (time.monotonic_ns() // 1_000_000, deepcopy(rows))
                    return rows
                finally:
                    cache.pop(pending_key, None)

            job = asyncio.create_task(load_rule())
            cache[pending_key] = job
            # Observe errors even if every caller was cancelled while the shared GET ran.
            job.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        return deepcopy(await asyncio.shield(job))

    async def one(path, **params):
        rows = await get(path, **params)
        if len(rows) != 1:
            raise ValueError(f"{path}: 预期一条明确记录，实际 {len(rows)} 条")
        return rows[0]

    config = await one("account/config")
    if config.get("acctLv") != "3" or config.get("posMode") != "net_mode":
        raise ValueError("V2 OKX 模型仅适用 acctLv=3、net_mode 全仓账户")
    discount_rows = None
    base_fees = target_fees = None
    if market_snipe:
        # Both endpoints return the complete catalog in one GET. Fetch slow
        # rule data before starting the time-sensitive account/price sample.
        margin_catalog, discount_rows, sf_base, pf_base, sf_target, pf_target = await asyncio.gather(
            get("public/instruments", instType="MARGIN"),
            get("public/discount-rate-interest-free-quota"),
            one("account/trade-fee", instType="SPOT"),
            one("account/trade-fee", instType="SWAP"),
            one("account/trade-fee", instType="SPOT", instId=symbol+"-USDT"),
            one("account/trade-fee", instType="SWAP", instFamily=symbol+"-USDT"),
        )
        base_fees, target_fees = (sf_base, pf_base), (sf_target, pf_target)
    if not market_snipe:
        margin_catalog, discount_rows = await asyncio.gather(
            get("public/instruments", instType="MARGIN"),
            get("public/discount-rate-interest-free-quota"),
        )
    markets = {
        r["baseCcy"]: r
        for r in margin_catalog
        if r.get("state") == "live" and r.get("quoteCcy") == "USDT"
    }
    market_max_lever = max((number(r, "lever") for r in markets.values()), default=ZERO)
    if direction == ArbDirection.NEGATIVE and not closing and symbol not in markets:
        raise ValueError(f"{symbol} 不支持借币")
    balance, positions, pending, fx = await asyncio.gather(
        one("account/balance"),
        get("account/positions"),
        get("trade/orders-pending"),
        one("market/index-tickers", instId="USDT-USD"),
    )
    usd = number(fx, "idxPx")
    coin_stamp: int | None = None

    def _track_ts(ts_val: int) -> None:
        nonlocal coin_stamp
        if coin_stamp is None or ts_val < coin_stamp:
            coin_stamp = ts_val
    if any(number(balance, k) for k in ("isoEq",) if balance.get(k) not in (None, "")):
        raise ValueError("账户含逐仓资产，无法验证全仓投影")
    # Trigger orders can become liabilities before a normal open-order query sees them.
    algo_pending = await asyncio.gather(*(
        get("trade/orders-algo-pending", ordType=order_type)
        for order_type in ("conditional", "oco", "trigger", "move_order_stop", "iceberg", "twap")
    ))
    if any(algo_pending):
        raise ValueError("存在未触发的算法委托，无法确认新增风险")
    if usd <= 0 or not 0 <= now_ms() - int(number(fx, "ts")) <= 20000:
        raise ValueError("USDT/USD 价格无效或过期")
    details = {r["ccy"]: r for r in balance["details"]}
    usdt = details.get("USDT")
    if usdt is None or debt(usdt) != 0:
        raise ValueError("缺少 USDT 账户明细或存在尚未建模的 USDT 债务")
    active = {}
    for row in positions:
        qty = number(row, "pos", signed=True)
        if qty == 0:
            continue
        inst = row["instId"]
        if (
            not inst.endswith("-USDT-SWAP")
            or row["mgnMode"] != "cross"
            or row.get("posSide") != "net"
        ):
            raise ValueError(f"{inst}: 账户存在模型范围外的持仓")
        base = inst.removesuffix("-USDT-SWAP")
        if base in active:
            raise ValueError(f"{inst}: 持仓不能唯一归集")
        active[base] = row
    symbols = sorted(
        {
            symbol,
            *active,
            *(
                k
                for k, r in details.items()
                if k != "USDT" and (number(r, "eq", signed=True) or debt(r))
            ),
        }
    )
    # Every execution mode samples independent currencies concurrently; dynamic
    # balances, positions and prices always bypass the rule cache.
    coins_by_sym: dict[str, Coin] = {}
    cap = borrow = depth = ZERO
    target_surplus_usd = None
    order_size_cap = None
    spot_max_size_usd = None
    swap_max_size_usd = None
    step_usd = minimum_usd = ZERO
    neg = (direction == ArbDirection.NEGATIVE) != closing

    async def read_coin(base):
        nonlocal cap, borrow, depth, target_surplus_usd
        nonlocal order_size_cap, spot_max_size_usd, swap_max_size_usd, step_usd, minimum_usd
        pair = f"{base}-USDT"
        swap = pair + "-SWAP"
        pos = active.get(base)
        wallet = details.get(base)
        meta = await gw.get_instrument_meta(swap, InstrumentType.PERP)
        if meta.base_ccy != base or meta.quote_ccy != "USDT" or meta.contract_val <= 0:
            raise ValueError(f"{swap}: 合约面值或币种冲突")
        # Coins without a live USDT margin market (e.g. VVV) have no borrow tiers or loan
        # leverage: OKX answers 50049 "doesn't support margin trading". With no liability
        # they only ever appear as a spot-held leg, so skip those queries instead of failing.
        no_margin = base not in markets and not (wallet and debt(wallet) > 0)

        async def margin_tiers_rows(base=base, no_margin=no_margin):
            if no_margin:
                return []
            return await get("public/position-tiers", instType="MARGIN", tdMode="cross", ccy=base)

        async def loan_leverage_row(base=base, no_margin=no_margin):
            if no_margin:
                return {"lever": "1"}
            return await one("account/leverage-info", ccy=base, mgnMode="cross")

        async def discount_row():
            if discount_rows is None:
                return await one("public/discount-rate-interest-free-quota", ccy=base)
            matches = [r for r in discount_rows if r.get("ccy") == base]
            if len(matches) != 1:
                raise ValueError(f"{base}: 全量抵押折扣记录缺失或重复")
            return matches[0]

        index, mark, mt, pt, discount, lever, loan_lever = await asyncio.gather(
            one("market/index-tickers", instId=pair),
            one("public/mark-price", instType="SWAP", instId=swap),
            margin_tiers_rows(),
            get("public/position-tiers", instType="SWAP", tdMode="cross", instFamily=pair),
            discount_row(),
            one("account/leverage-info", instId=swap, mgnMode="cross"),
            loan_leverage_row(),
        )
        _track_ts(int(number(index, "ts")))
        _track_ts(int(number(mark, "ts")))
        px, mark_px = number(index, "idxPx") * usd, number(mark, "markPx") * usd
        if base in markets and number(loan_lever, "lever") > number(markets[base], "lever"):
            raise ValueError(f"{base}: 账户借币杠杆超过交易对公开上限")
        if not px or not mark_px or not number(lever, "lever") or not number(loan_lever, "lever"):
            raise ValueError(f"{base}: 价格或杠杆无效")
        discounts = []
        edge = ZERO
        for r in sorted(discount["details"], key=lambda v: int(v["tier"])):
            if number(r, "minAmt") != edge:
                raise ValueError(f"{base}: 抵押折扣阶梯不连续")
            edge = D("Infinity") if r.get("maxAmt") == "" else number(r, "maxAmt")
            rate = number(r, "discountRate")
            if edge <= number(r, "minAmt") or rate > 1:
                raise ValueError(f"{base}: 折扣数据无效")
            discounts.append((edge, rate))
        if wallet and wallet.get("collateralEnabled") is False:
            discounts = [(D("Infinity"), ZERO)]
        elif not discounts and discount.get("ccy") == base and not discount.get("details"):
            # OKX publishes no discount tiers for coins that are not eligible collateral
            # (e.g. VVV): they add nothing to adjEq, so value them at a zero discount.
            discounts = [(D("Infinity"), ZERO)]
        if not discounts or discount["ccy"] != base:
            raise ValueError(f"{base}: 缺少抵押折扣")
        if market_snipe:
            # Exact target fees are unchanged. Existing non-target holdings use
            # the conservative maximum of the account's organic fee groups,
            # rather than issuing two repeated fee queries per held currency.
            sf, pf = target_fees if base == symbol else base_fees
        else:
            sf, pf = await asyncio.gather(
                one("account/trade-fee", instType="SPOT", instId=pair),
                one("account/trade-fee", instType="SWAP", instFamily=pair),
            )

        def taker_fee(row):
            groups = row.get("feeGroup") or []
            if groups:
                return max(max(ZERO, -number(g, "taker", signed=True)) for g in groups)
            return max(ZERO, -number(row, "takerU" if row.get("takerU") else "taker", signed=True))

        fee = max(taker_fee(sf), taker_fee(pf))
        raw_funding = await one("public/funding-rate", instId=swap)
        if (
            not raw_funding.get("ts")
            or not raw_funding.get("fundingTime")
            or not (raw_funding.get("prevFundingTime") or raw_funding.get("nextFundingTime"))
        ):
            raise ValueError(f"{base}: 缺少资金费率时间或结算周期")
        funding = parse_okx_funding_snapshot(raw_funding)
        if not 0 <= now_ms() - funding.ts_ms <= 180000 or funding.next_funding_ts_ms <= now_ms():
            raise ValueError(f"{base}: 资金费率记录过期")
        need_borrow = (
            base == symbol and direction == ArbDirection.NEGATIVE or wallet and debt(wallet) > 0
        )
        apr = ZERO
        if need_borrow:
            rates = await one("account/interest-limits", ccy=base)
            rate = next((r for r in rates.get("records", []) if r.get("ccy") == base), {})
            apr = number(rate, "rate") * 365 * 100
            if base == symbol and rate.get("surplusLmt") not in (None, ""):
                target_surplus_usd = number(rate, "surplusLmt") * px
                if market_snipe:
                    # Inventory is acquired by the market sell, not a max-loan
                    # pre-query. Still enforce the published account loan limit.
                    if rate.get("loanQuota") in (None, "") or rate.get("usedLmt") in (None, ""):
                        raise ValueError(f"{base}: 缺少账户借币限额，禁止抢币")
                    target_surplus_usd = min(
                        number(rate, "surplusLmt"),
                        max(ZERO, number(rate, "loanQuota") - number(rate, "usedLmt")),
                    ) * px
        swap_tiers = ladder(pt, meta)
        inst_perp_max_lever = swap_tiers[0].max_leverage
        if base != symbol and pos is not None:
            try:
                held_swap_inst = await one("public/instruments", instId=swap, instType="SWAP")
                if held_swap_inst.get("lever") not in (None, ""):
                    inst_perp_max_lever = number(held_swap_inst, "lever")
            except Exception:
                pass
        coin = Coin(
            base,
            number(wallet, "eq", signed=True) if wallet else ZERO,
            debt(wallet) if wallet else ZERO,
            exchange_size_to_base_qty(number(pos, "pos", signed=True), meta) if pos else ZERO,
            px,
            mark_px,
            tuple(discounts),
            # Fully-reserved placeholder: unborrowable coin, zero debt, 1x, never used for sizing.
            (Tier(D("Infinity"), ONE, ONE, ONE),) if no_margin else ladder(mt),
            swap_tiers,
            number(lever, "lever"),
            number(loan_lever, "lever"),
            fee,
            abs(number(wallet, "interest", signed=True)) if need_borrow and wallet else ZERO,
            apr,
            funding.annualized_apr_pct,
            number(markets[base], "lever") if base in markets else number(loan_lever, "lever"),
            inst_perp_max_lever,
        )
        coins_by_sym[base] = coin
        if base != symbol:
            return
        spot_meta = await gw.get_instrument_meta(pair, InstrumentType.SPOT)
        step_usd = paired_order_increment(spot_meta, meta) * px
        minimum_usd = max(
            exchange_size_to_base_qty(meta.min_size, meta) * px,
            spot_meta.min_size * px,
            meta.min_notional * usd,
            spot_meta.min_notional * usd,
        )
        spot_book, perp_book, swap_size, spot_size, raw_inst, raw_spot = await asyncio.gather(
            gw.get_orderbook(pair, InstrumentType.SPOT, depth=20),
            gw.get_orderbook(swap, InstrumentType.PERP, depth=20),
            one("account/max-size", instId=swap, tdMode="cross"),
            one(
                "account/max-size",
                instId=pair,
                tdMode="cross" if direction == ArbDirection.NEGATIVE else "cash",
            ),
            one("public/instruments", instId=swap, instType="SWAP"),
            one("public/instruments", instId=pair, instType="SPOT"),
        )
        if raw_inst.get("ctType") != "linear" or raw_inst.get("ctValCcy") != base:
            raise ValueError("合约面值币种或类型不支持")
        if any(inst.get("state") != "live" for inst in (raw_inst, raw_spot)):
            raise ValueError("交易对暂停交易")
        if raw_inst.get("lever") not in (None, ""):
            coins_by_sym[base] = replace(
                coin, inst_perp_max_lever=number(raw_inst, "lever")
            )
        _track_ts(spot_book.ts_ms)
        _track_ts(perp_book.ts_ms)

        def depth_usd(levels, buying, price):
            if not levels:
                return ZERO
            margin = slippage_bps / D(10000)
            limit = levels[0].price * (ONE + margin if buying else ONE - margin)
            return sum(
                (
                    lv.qty_base * price
                    for lv in levels
                    if (lv.price <= limit if buying else lv.price >= limit)
                ),
                ZERO,
            )

        depth = min(
            depth_usd(spot_book.bids if neg else spot_book.asks, not neg, px),
            depth_usd(perp_book.asks if neg else perp_book.bids, neg, px),
        )
        # SPOT maxBuy is base, maxSell is quote for this account mode. Market-order SPOT
        # maxMktSz is quote currency, limit-order maxLmtSz is base.
        spot_max_size_usd = (
            number(spot_size, "maxSell") * usd if neg else number(spot_size, "maxBuy") * px
        )
        swap_max_size_usd = (
            exchange_size_to_base_qty(number(swap_size, "maxBuy" if neg else "maxSell"), meta)
            * px
        )
        order_size_cap = min(
            exchange_size_to_base_qty(number(raw_inst, "maxMktSz"), meta) * px,
            exchange_size_to_base_qty(number(raw_inst, "maxLmtSz"), meta) * px,
            number(raw_spot, "maxLmtSz") * px,
            number(raw_spot, "maxMktSz") * usd,
        )
        for inst in (raw_inst, raw_spot):
            for key in ("maxLmtAmt", "maxMktAmt"):
                if inst.get(key) not in (None, "", "0"):
                    order_size_cap = min(order_size_cap, number(inst, key))
        cap = min(spot_max_size_usd, swap_max_size_usd, order_size_cap)
        if neg and not closing and not market_snipe:
            loans = await gw.get_max_borrowable_batch([pair])
            if pair not in loans:
                raise ValueError(f"{base}: 未取得账户实际可借额度")
            borrow = loans[pair] * px
        elif neg and not closing and market_snipe:
            if target_surplus_usd is None:
                raise ValueError(f"{base}: 缺少账户借币限额，禁止抢币")
            borrow = target_surplus_usd
            # maxSell may include momentary pool liquidity. Do not turn a zero
            # pool into a risk rejection: only an explicit order rejection is
            # classified as inventory exhaustion by the market-snipe runner.
            cap = min(swap_max_size_usd, order_size_cap)
    jobs = [asyncio.create_task(read_coin(base)) for base in symbols]
    try:
        await asyncio.gather(*jobs)
    except BaseException:
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        raise
    coins = [coins_by_sym[s] for s in sorted(coins_by_sym)]
    if len(coins) != len(symbols):
        raise ValueError(f"币种并发采样数量不一致 ({len(coins)} != {len(symbols)})")
    # Holdings must have remained stable across the tier/book collection window.
    end_balance, end_positions, end_orders = await asyncio.gather(
        one("account/balance"), get("account/positions"), get("trade/orders-pending")
    )

    def opt_dec(row, key, *, signed=False):
        return number(row, key, signed=signed) if row.get(key) not in (None, "") else ZERO

    def cash_signature(row):
        sig = {}
        for r in row["details"]:
            cb = opt_dec(r, "cashBal", signed=True)
            lb = debt(r) if r.get("liab") not in (None, "") else ZERO
            if cb != ZERO or lb != ZERO:
                sig[r["ccy"]] = (cb, lb)
        return sig

    def position_signature(rows):
        sig = []
        for r in rows:
            p = number(r, "pos", signed=True)
            if p != ZERO:
                sig.append((r["instId"], r.get("posSide"), p, r.get("mgnMode")))
        return sorted(sig)

    if cash_signature(balance) != cash_signature(end_balance) or position_signature(
        positions
    ) != position_signature(end_positions):
        raise ValueError("采样期间现货余额、负债或持仓已变化")
    pending = [*pending, *end_orders]
    balance = end_balance
    end_u_time = int(number(balance, "uTime"))
    stamp = min(end_u_time, coin_stamp) if coin_stamp is not None else end_u_time
    e, im, mm = number(balance, "adjEq"), number(balance, "imr"), number(balance, "mmr")
    ratio = number(balance, "mgnRatio") if balance.get("mgnRatio") else None
    if (
        e <= 0
        or (not ratio and (im or mm or active or any(c.debt for c in coins)))
        or (mm and (not ratio or e / ratio < mm * D(".999")))
    ):
        raise ValueError("账户有效保证金、官方 MM 与维持保证金字段冲突")
    end_details = {r["ccy"]: r for r in balance["details"]}
    pending_order_symbols = tuple(
        sorted(
            {
                str(o.get("instId", "")).split("-")[0].upper()
                for o in pending
                if o.get("instId")
            }
        )
    )
    target_detail = end_details.get(symbol)
    target_ord_frozen = (
        opt_dec(target_detail, "ordFrozen", signed=True) != ZERO
        if target_detail is not None
        else False
    )
    issues = []
    def owned_renewal_order(order):
        return any(
            bool((cid and order.get("clOrdId") == cid) or (oid and order.get("ordId") == oid))
            and (not cid or not order.get("clOrdId") or order["clOrdId"] == cid)
            and (not oid or not order.get("ordId") or order["ordId"] == oid)
            for cid, oid in renewal_orders
        )

    target_pending = [o for o in pending if str(o.get("instId", "")).split("-")[0] == symbol]
    owned_pending = bool(target_pending) and all(owned_renewal_order(o) for o in target_pending)
    if (target_pending and not owned_pending) or (target_ord_frozen and not owned_pending):
        issues.append(f"{symbol} 存在未终结委托，等待对账后放行")
    if neg and not closing and config.get("autoLoan") is not True:
        issues.append("账户未启用自动借币")
    avail_eq = number(balance, "availEq")
    borrow_limit_source = None
    if direction == ArbDirection.NEGATIVE and not closing:
        target_coin = next(c for c in coins if c.symbol == symbol)
        if target_surplus_usd is not None and (
            target_surplus_usd <= ZERO or borrow >= target_surplus_usd * D("0.95")
        ):
            borrow_limit_source = "account_surplus_limit"
        elif (borrow <= ZERO and avail_eq <= ZERO) or (
            avail_eq * target_coin.spot_lever > ZERO
            and borrow >= avail_eq * target_coin.spot_lever * D("0.95")
            and (target_surplus_usd is None or borrow < target_surplus_usd * D("0.90"))
        ):
            borrow_limit_source = "account_margin"
        else:
            borrow_limit_source = "pool_liquidity"
    return Frame(
        e,
        avail_eq,
        im,
        mm,
        ratio,
        stamp,
        tuple(coins),
        borrow,
        depth,
        cap,
        number(usdt, "availBal") * usd,
        tuple(issues),
        end_u_time,
        step_usd,
        minimum_usd,
        market_max_lever,
        target_surplus_usd,
        borrow_limit_source,
        order_size_cap,
        spot_max_size_usd,
        swap_max_size_usd,
        pending_order_symbols,
    ), usd
