"""Profit of closed positions, taken from the exchange's own bills instead of local fills.

Every balance change of a coin is in its bills, so once a position is flat the sum of its
USDT changes *is* the profit. Funding, interest and fees are read directly; whatever is
left is the price spread between entry and exit. The four parts therefore always add up.
"""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal
from functools import lru_cache
from typing import Any

from loguru import logger

from funding_arb.core.enums import InstrumentType
from funding_arb.core.types import now_ms
from funding_arb.server.schemas import dec_to_str, quantize_str
from funding_arb.storage.bill_archive import BillArchive

_ZERO = Decimal("0")
_CASH = frozenset({"USDT", "USDC", "USD"})
DUST_USDT = Decimal("1")
# A retry or a second batch shortly after going flat is still the same position.
MERGE_GAP_MS = 10 * 60_000
# Re-read a little each minute, and further back twice an hour in case a bill arrived late.
OVERLAP_MS, DEEP_OVERLAP_MS = 5 * 60_000, 2 * 3_600_000
DEEP_EVERY_MS = 30 * 60_000
MAX_PAGES = 2000
BILLS_FRESH_MS = 5 * 60_000
HOUR_MS = 3_600_000

TRANSFER, TRADE, LIQUIDATION, INTEREST, FUNDING, ADL = "1", "2", "5", "7", "8", "9"
AUTO_EARN = "381"
# Net-mode and long/short-mode sub types that move a perpetual position.
_BUY = frozenset({"1", "3", "6", "101", "102", "105", "106", "126", "127"})
_SELL = frozenset({"2", "4", "5", "100", "103", "104", "107", "125", "128"})


# The archive keeps whole bills; memory only holds what the calculation reads.
_FIELDS = ("billId", "type", "subType", "instType", "instId", "ccy", "fee", "pnl", "px", "bal",
           "ordId", "sz")


PARTS = ("funding_usdt", "interest_usdt", "fees_usdt", "spread_usdt")


def _dec(raw: Any) -> Decimal:
    return Decimal(str(raw)) if raw not in (None, "") else _ZERO


@lru_cache(maxsize=1024)
def _day_name(index: int) -> str:
    return (date(1970, 1, 1) + timedelta(days=index)).isoformat()


def _day(ts: int) -> str:
    """Beijing calendar day."""
    return _day_name((ts + 8 * 3_600_000) // 86_400_000)


@dataclass(slots=True)
class _Bill:
    raw: dict[str, Any]
    ts: int
    price: Decimal  # USDT per coin when the bill was booked
    amount: Decimal  # signed balance change in its own currency
    contracts: Decimal  # signed perpetual contracts traded

    @property
    def is_cash(self) -> bool:
        return self.raw["ccy"] in _CASH

    @property
    def usdt(self) -> Decimal:
        return self.amount if self.is_cash else self.amount * self.price

    @property
    def day(self) -> str:
        return _day(self.ts)

    def booked(self) -> tuple[str, Decimal]:
        """Which part of the profit this bill states outright, and how much in USDT."""
        kind = self.raw["type"]
        if kind == FUNDING:
            return "funding_usdt", self.usdt
        if kind == INTEREST:
            return "interest_usdt", self.usdt
        fee = _dec(self.raw.get("fee"))
        return "fees_usdt", fee if self.is_cash else fee * self.price


@dataclass(slots=True)
class Round:
    """One position from the first trade until both legs are flat."""

    coin: str
    opened_ts: int
    coin_start: Decimal
    start_price: Decimal
    known_start: bool
    bills: list[_Bill] = field(default_factory=list)
    closed_ts: int | None = None
    coin_end: Decimal = _ZERO
    # Rounds are rebuilt when a bill arrives, so what one adds up to never changes.
    _daily: dict[str, dict[str, Decimal]] | None = field(default=None, repr=False)

    @property
    def round_id(self) -> str:
        return f"{self.coin}-{self.opened_ts}"

    def parts(self) -> dict[str, Decimal]:
        stated = dict.fromkeys(PARTS, _ZERO)
        cash = moved = moved_price = _ZERO
        for bill in self.bills:
            if bill.raw["type"] == TRANSFER:
                # Moving coins between own accounts is not profit; out and back cancels out.
                moved, moved_price = moved + bill.amount, bill.price
                continue
            if bill.is_cash:
                cash += bill.amount
            name, value = bill.booked()
            stated[name] += value
        left_over = self.coin_end * self.bills[-1].price - self.coin_start * self.start_price
        net = cash + left_over - moved * moved_price
        return {**stated, "spread_usdt": net - sum(stated.values(), _ZERO), "net_usdt": net}

    def daily(self) -> dict[str, dict[str, Decimal]]:
        """The same parts by Beijing day. The spread is only known, and booked, on closing."""
        if self._daily is not None:
            return self._daily
        days: dict[str, dict[str, Decimal]] = {}
        for bill in self.bills:
            if bill.raw["type"] != TRANSFER:
                name, value = bill.booked()
                days.setdefault(bill.day, dict.fromkeys(PARTS, _ZERO))[name] += value
        if self.closed_ts is not None:
            closing = days.setdefault(_day(self.closed_ts), dict.fromkeys(PARTS, _ZERO))
            closing["spread_usdt"] += self.parts()["spread_usdt"]
        self._daily = days
        return days


def _parse(rows: list[dict[str, Any]]) -> list[_Bill]:
    price = _ZERO
    out = []
    for row in rows:
        quoted = str(row.get("instId") or "").endswith(("-USDT", "-USDT-SWAP"))
        if quoted and _dec(row.get("px")) > _ZERO:
            price = _dec(row["px"])
        contracts = _ZERO
        if row.get("instType") == "SWAP" and row["type"] in {TRADE, LIQUIDATION, ADL}:
            size = _dec(row.get("sz"))
            contracts = (
                size if row["subType"] in _BUY else -size if row["subType"] in _SELL else _ZERO
            )
        out.append(_Bill(
            {name: row.get(name) for name in _FIELDS},
            int(row["ts"]), price, _dec(row.get("balChg")), contracts,
        ))
    first = next((b.price for b in out if b.price > _ZERO), _ZERO)
    for bill in out:
        if bill.price > _ZERO:
            break
        bill.price = first
    return out


def build_rounds(coin: str, rows: list[dict[str, Any]]) -> list[Round]:
    """Split one coin's bills (oldest first) into positions. The last one may still be open."""
    bills = _parse(rows)
    first_coin = next((b for b in bills if not b.is_cash), None)
    held = _dec(first_coin.raw.get("bal")) - first_coin.amount if first_coin else _ZERO
    contracts = _ZERO
    rounds: list[Round] = []
    active: Round | None = None
    for bill in bills:
        before = held
        if not bill.is_cash:
            held += bill.amount
        contracts += bill.contracts
        flat = contracts == _ZERO and abs(held) * bill.price < DUST_USDT
        if active is None:
            last = rounds[-1] if rounds else None
            if flat and last is None:
                continue
            if last is not None and (flat or bill.ts - (last.closed_ts or 0) <= MERGE_GAP_MS):
                active = last  # dust clean-up, last interest, or an immediate re-entry
            else:
                active = Round(
                    coin, bill.ts, before, bill.price,
                    known_start=abs(before) * bill.price < DUST_USDT,
                )
                rounds.append(active)
        active.bills.append(bill)
        active.coin_end = held
        if not flat:
            active.closed_ts = None
            continue
        # Bills that only tidy up afterwards do not move the closing time.
        if active.closed_ts is None or bill.raw["type"] in {TRADE, LIQUIDATION, ADL}:
            active.closed_ts = bill.ts
        active = None
    return rounds


@dataclass(frozen=True, slots=True)
class CarryLoss:
    """How far funding less interest has fallen from its best point, in percent of the position.

    Every bill counts as a share of the position it was charged on, so adding or reducing
    does not move the figure. The best point starts at zero when the position is opened and
    is taken by the hour, because funding is booked before the interest of the same hour.
    """

    since_ts: int  # when the perpetual leg was last opened from nothing
    pct: Decimal
    settled_ts: int | None  # last settlement with both its funding and its interest booked
    settled_pct: Decimal  # the same figure as of that settlement
    borrow_apr_pct: Decimal | None


def carry_loss(position: Round, contract_values: dict[str, Decimal]) -> CarryLoss | None:
    """None when a contract value is unknown: a wrong size must not look like a loss."""
    total = best = settled = contracts = _ZERO
    since, settled_ts, apr = position.opened_ts, None, None
    held = owed = position.coin_start
    hour = funded = charged = 0
    for bill in position.bills:
        now = bill.ts // HOUR_MS * HOUR_MS
        if now != hour:
            hour, owed = now, held  # interest is charged on what was owed on the hour
            best = max(best, total)  # funding still without its interest is no best point
        if not bill.is_cash:
            held = _dec(bill.raw.get("bal"))
        if bill.contracts:
            if not contracts:
                total = best = settled = _ZERO
                since, settled_ts = bill.ts, None
            contracts += bill.contracts
        kind = bill.raw["type"]
        if kind == FUNDING:
            value = contract_values.get(str(bill.raw.get("instId") or ""))
            if value is None:
                return None
            size = abs(_dec(bill.raw.get("sz"))) * value * bill.price
            if not size:
                continue
            total += bill.usdt / size * 100
            funded = now
        elif kind == INTEREST:
            # Dust means the loan was taken after the hour; then only the balance now is known.
            base = next((abs(x) for x in (owed, held) if abs(x) * bill.price >= DUST_USDT), None)
            if base is None:
                continue
            rate = abs(bill.amount) / base * 100
            total -= rate
            charged, apr = now, rate * 8760
        else:
            continue
        # Interest of the same hour follows the funding by about a minute and a half.
        if funded == now and charged != now - HOUR_MS:
            settled_ts, settled = now, max(best, total) - total
    return CarryLoss(since, max(best, total) - total, settled_ts, settled, apr)


@dataclass(frozen=True, slots=True)
class OpenCarry:
    """What a position still open has booked so far; only the price is missing.

    Both legs are valued at one price, so the hedged quantity cancels out. What is
    left is funding, interest, fees and the spread locked in, before closing the rest.
    """

    since_ts: int
    complete: bool
    funding: Decimal
    interest_base: Decimal
    fees: Decimal
    cash: Decimal
    held_base: Decimal
    contracts: Decimal
    perp_base: Decimal | None
    avg_price: Decimal
    loss: CarryLoss | None = None

    def value(self, price: Decimal) -> dict[str, Decimal] | None:
        if self.perp_base is None or price <= _ZERO:
            return None
        net = self.cash + self.held_base * price + self.perp_base * (price - self.avg_price)
        interest = self.interest_base * price
        return {
            "funding_usdt": self.funding, "interest_usdt": interest, "fees_usdt": self.fees,
            "spread_usdt": net - self.funding - interest - self.fees, "net_usdt": net,
        }


def open_carry(position: Round, contract_values: dict[str, Decimal]) -> OpenCarry:
    cash = funding = interest = fees = moved = contracts = average = _ZERO
    for bill in position.bills:
        kind = bill.raw["type"]
        if kind == TRANSFER:
            moved += bill.amount
            continue
        if bill.is_cash:
            cash += bill.amount
        if kind == FUNDING:
            funding += bill.usdt
        elif kind == INTEREST:
            interest += bill.amount
        else:
            fee = _dec(bill.raw.get("fee"))
            fees += fee if bill.is_cash else fee * bill.price
        if bill.contracts:
            # Average cost, as the exchange does it: reducing leaves the average alone.
            price, after = _dec(bill.raw.get("px")), contracts + bill.contracts
            if contracts * bill.contracts >= _ZERO:
                average = (average * abs(contracts) + price * abs(bill.contracts)) / abs(after)
            elif contracts * after < _ZERO:
                average = price
            contracts = after
    value = contract_values.get(f"{position.coin}-USDT-SWAP")
    return OpenCarry(
        since_ts=position.opened_ts, complete=position.known_start, funding=funding,
        interest_base=interest, fees=fees, cash=cash,
        held_base=position.coin_end - position.coin_start - moved, contracts=contracts,
        perp_base=_ZERO if not contracts else contracts * value if value is not None else None,
        avg_price=average, loss=carry_loss(position, contract_values),
    )


def _closed_only(rounds: list[Round]) -> list[Round]:
    return [r for r in rounds if r.closed_ts is not None]


def _orders(position: Round, contract_values: dict[str, Decimal]) -> list[dict[str, Any]]:
    """One line per order and leg; an order often fills in dozens of pieces."""
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    for bill in position.bills:
        row, kind = bill.raw, bill.raw["type"]
        if kind in {TRANSFER, INTEREST, FUNDING}:
            continue
        leg = "perp" if row.get("instType") == "SWAP" else "spot"
        key = (str(row.get("ordId") or row["billId"]), leg)
        if kind not in {TRADE, LIQUIDATION, ADL}:
            key = (f"convert-{bill.ts}", leg)
        item = grouped.setdefault(key, {
            "ts_ms": bill.ts, "leg": leg, "signed": _ZERO, "notional": _ZERO,
            "fee": _ZERO, "pnl": _ZERO,
            "kind": {TRADE: "trade", LIQUIDATION: "liquidation", ADL: "adl"}.get(kind, "convert"),
        })
        fee = _dec(row.get("fee"))
        item["fee"] += fee if bill.is_cash else fee * bill.price
        if leg == "perp":
            item["pnl"] += _dec(row.get("pnl"))
            value = contract_values.get(str(row.get("instId") or ""))
            if value is None:
                item["signed"] = None
            elif item["signed"] is not None:
                item["signed"] += bill.contracts * value
                item["notional"] += abs(bill.contracts) * value * _dec(row.get("px"))
        elif not bill.is_cash:
            gross = bill.amount - fee  # the coin fee is taken out of what was bought
            item["signed"] += gross
            item["notional"] += abs(gross) * bill.price
    return sorted(grouped.values(), key=lambda x: x["ts_ms"])


def _peak(position: Round, contract_values: dict[str, Decimal]) -> tuple[Decimal, Decimal]:
    """Largest position in USDT, and the perpetual contracts held at its largest."""
    held, contracts = position.coin_start, _ZERO
    size = most = _ZERO
    for bill in position.bills:
        held += _ZERO if bill.is_cash else bill.amount
        contracts += bill.contracts
        if abs(contracts) > abs(most):
            most = contracts
        value = contract_values.get(f"{position.coin}-USDT-SWAP", _ZERO)
        size = max(size, abs(contracts) * value * bill.price, abs(held) * bill.price)
    return size, most


def summarize(position: Round, contract_values: dict[str, Decimal]) -> dict[str, Any]:
    size, contracts = _peak(position, contract_values)
    parts = position.parts()
    closed = position.closed_ts or position.bills[-1].ts
    return {
        "round_id": position.round_id,
        "base_ccy": position.coin,
        "direction": "negative" if contracts > 0 else "positive" if contracts < 0 else "other",
        "opened_ts_ms": position.opened_ts,
        "closed_ts_ms": closed,
        "holding_hours": quantize_str(Decimal(closed - position.opened_ts) / 3_600_000, 1),
        "peak_notional_usdt": quantize_str(size, 2),
        "return_pct": quantize_str(parts["net_usdt"] / size * 100, 3) if size > 0 else None,
        # The exchange had already dropped the opening trades when recording started.
        "complete": position.known_start,
        **{name: quantize_str(value, 4) for name, value in parts.items()},
    }


def describe(position: Round, contract_values: dict[str, Decimal]) -> dict[str, Any]:
    orders = _orders(position, contract_values)
    averages = {}
    for leg in ("spot", "perp"):
        for side, sign in (("buy", 1), ("sell", -1)):
            picked = [o for o in orders if o["leg"] == leg and (o["signed"] or _ZERO) * sign > 0]
            qty = sum((abs(o["signed"]) for o in picked), _ZERO)
            averages[f"{leg}_{side}_avg"] = (
                dec_to_str((sum((o["notional"] for o in picked), _ZERO) / qty).quantize(
                    Decimal("1E-8"))) if qty > 0 else None
            )
    daily: dict[str, dict[str, Decimal]] = {}
    for bill in position.bills:
        name = {FUNDING: "funding_usdt", INTEREST: "interest_usdt"}.get(bill.raw["type"])
        if name:
            slot = daily.setdefault(bill.day, {"funding_usdt": _ZERO, "interest_usdt": _ZERO})
            slot[name] += bill.usdt
    return {
        **summarize(position, contract_values),
        "averages": averages,
        "orders": [{
            "ts_ms": o["ts_ms"], "leg": o["leg"], "kind": o["kind"],
            "side": None if not o["signed"] else "buy" if o["signed"] > 0 else "sell",
            "qty_base": dec_to_str(abs(o["signed"])) if o["signed"] is not None else None,
            "avg_price": dec_to_str((o["notional"] / abs(o["signed"])).quantize(Decimal("1E-8")))
            if o["signed"] else None,
            "notional_usdt": quantize_str(o["notional"], 2) if o["signed"] is not None else None,
            "fee_usdt": quantize_str(o["fee"], 4),
            "realized_pnl_usdt": quantize_str(o["pnl"], 4) if o["leg"] == "perp" else None,
        } for o in orders],
        "daily": [
            {"date": day, **{k: quantize_str(v, 4) for k, v in values.items()}}
            for day, values in sorted(daily.items())
        ],
    }


def _with_totals(parts: dict[str, Decimal]) -> dict[str, str]:
    carry = parts["funding_usdt"] + parts["interest_usdt"]
    figures = {**parts, "carry_usdt": carry, "net_usdt": sum(parts.values(), _ZERO)}
    return {name: quantize_str(value, 4) for name, value in figures.items()}


def month_calendar(rounds: dict[str, list[Round]], month: str) -> dict[str, Any]:
    """Profit per Beijing day of one month (YYYY-MM), and per coin within each day."""
    days: dict[str, dict[str, dict[str, Decimal]]] = {}
    closings: dict[tuple[str, str], int] = {}
    incomplete: set[tuple[str, str]] = set()
    month_total, all_time = dict.fromkeys(PARTS, _ZERO), dict.fromkeys(PARTS, _ZERO)
    for coin, positions in rounds.items():
        for position in positions:
            for day, parts in position.daily().items():
                for name, value in parts.items():
                    all_time[name] += value
                if not day.startswith(month):
                    continue
                slot = days.setdefault(day, {}).setdefault(coin, dict.fromkeys(PARTS, _ZERO))
                for name, value in parts.items():
                    slot[name] += value
                    month_total[name] += value
            if position.closed_ts is not None:
                key = (_day(position.closed_ts), coin)
                closings[key] = closings.get(key, 0) + 1
                if not position.known_start:
                    incomplete.add(key)
    return {
        "month": month,
        "days": [{
            "date": day,
            **_with_totals({n: sum((c[n] for c in coins.values()), _ZERO) for n in PARTS}),
            "coins": [{
                "base_ccy": coin, **_with_totals(parts),
                "closed_count": closings.get((day, coin), 0),
                "complete": (day, coin) not in incomplete,
            } for coin, parts in sorted(coins.items(), key=lambda kv: -sum(kv[1].values()))],
        } for day, coins in sorted(days.items())],
        "totals": _with_totals(month_total),
        "all_time": _with_totals(all_time),
        "open_coins": sorted(c for c, found in rounds.items() if found and found[-1].closed_ts is None),
    }


class ClosedPositionService:
    """Keeps the bill archive up to date and answers from it."""

    def __init__(
        self, portfolio: Any, archive: BillArchive, *,
        clock: Callable[[], int] = now_ms, page_pause_sec: float = 0.5,
    ) -> None:
        self.portfolio = portfolio
        self.archive = archive
        self._clock = clock
        self._pause = page_pause_sec
        self._lock = asyncio.Lock()
        self._account: str | None = None
        self._account_hint = ""
        self._synced_ts: int | None = None
        self._error: str | None = None
        self._cache: dict[str, tuple[int, list[Round]]] = {}
        self._open: dict[str, OpenCarry] = {}
        self._revision = 0  # grows whenever bills are added
        self._fees: tuple[int, int, list[tuple[int, str, Decimal | None]]] | None = None
        self._wake = asyncio.Event()
        self._deep_ts = 0

    async def _read(self, call: Callable[[Any], Any]) -> Any:
        # One page per lock, so a long first import never holds up account reads.
        async with self.portfolio._gateway_lock:
            gateway = await self.portfolio._get_gateway()
            return await call(gateway)

    async def sync(self) -> int:
        async with self._lock:
            try:
                added = await self._sync()
            except Exception as exc:
                self._error = f"账单读取失败：{type(exc).__name__}"
                raise
            self._error, self._synced_ts = None, self._clock()
            self._revision += bool(added)
            if added or not self._open:
                self._open = await asyncio.to_thread(self._load_open)
            return added

    @property
    def synced_ts(self) -> int | None:
        return self._synced_ts

    @property
    def open_positions(self) -> dict[str, OpenCarry]:
        return self._open

    def nudge(self) -> None:
        """Something was just traded: read the new bills now instead of at the next interval."""
        self._wake.set()

    def _load_open(self) -> dict[str, OpenCarry]:
        rounds, values = self._load()
        return {
            coin: open_carry(found[-1], values)
            for coin, found in rounds.items() if found and found[-1].closed_ts is None
        }

    async def bills(self, coin: str, bill_type: str, since_ts: int) -> list[dict[str, Any]] | None:
        """Recorded bills, newest first, or None when the record cannot answer yet."""
        if not await self._covers(since_ts):
            return None
        rows = await asyncio.to_thread(self.archive.rows, self._account, coin)
        return [r for r in reversed(rows) if r["type"] == bill_type and int(r["ts"]) >= since_ts]

    def _is_fresh(self) -> bool:
        return (self._synced_ts is not None
                and self._clock() - self._synced_ts <= BILLS_FRESH_MS)

    async def _covers(self, since_ts: int) -> bool:
        """Whether the record is fresh and reaches back that far."""
        if self._account is None or not self._is_fresh():
            return False
        span = await asyncio.to_thread(self.archive.span, self._account)
        return span is not None and span[0] <= since_ts

    async def fees_since(self, since_ts: int) -> dict[str, Decimal | None] | None:
        """Trading fees paid per coin in USDT, or None when the record cannot answer yet.

        A coin whose fee cannot be priced is None, not a smaller sum.
        """
        if self._account is None or not self._is_fresh():
            return None
        # The patrol asks every few seconds and shares its CPU with order placement, so the
        # bills are only read again once new ones have arrived.
        cached = self._fees
        if cached is None or cached[0] != self._revision or cached[1] > since_ts:
            if not await self._covers(since_ts):
                return None
            revision = self._revision
            found = await asyncio.to_thread(self._read_fees, self._account, since_ts)
            cached = self._fees = (revision, since_ts, found)
        fees: dict[str, Decimal | None] = {}
        for ts, coin, fee in cached[2]:
            if ts >= since_ts:
                known = fees.get(coin, _ZERO)
                fees[coin] = None if known is None or fee is None else known + fee
        return fees

    def _read_fees(self, account: str, since_ts: int) -> list[tuple[int, str, Decimal | None]]:
        return [
            (bill.ts, coin,
             None if not bill.is_cash and bill.price <= _ZERO else -bill.booked()[1])
            for coin, rows in self.archive.since(account, since_ts).items()
            for bill in _parse(rows)
            if bill.raw["type"] not in {TRANSFER, FUNDING, INTEREST} and _dec(bill.raw["fee"])
        ]

    async def recent(self, since_ts: int) -> tuple[dict[str, list[_Bill]], dict[str, Decimal]]:
        """Every coin's bills since then, with the contract values needed to size them."""
        if self._account is None:
            raise ValueError("账单尚未同步")
        rows = await asyncio.to_thread(self.archive.since, self._account, since_ts)
        values = await asyncio.to_thread(self.archive.contract_values)
        return (
            {coin: _parse(found) for coin, found in rows.items()},
            {symbol: Decimal(value) for symbol, value in values.items()},
        )

    async def _sync(self) -> int:
        if self._account is None:
            profile = await self._read(lambda gw: gw.get_account_config())
            if not profile.uid:
                raise ValueError("无法识别账户")
            self._account = profile.uid
        span = await asyncio.to_thread(self.archive.span, self._account)
        deep = self._clock() - self._deep_ts >= DEEP_EVERY_MS
        until = span[1] - (DEEP_OVERLAP_MS if deep else OVERLAP_MS) if span else 0
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(MAX_PAGES):
            page = await self._read(
                lambda gw, after=cursor: gw.get_account_bills(
                    None, after=after, limit=100, archive=True)
            )
            rows += page
            if len(page) < 100 or int(page[-1]["ts"]) < until:
                break
            if str(page[-1]["billId"]) == cursor:
                raise ValueError("账单分页没有前进")
            cursor = str(page[-1]["billId"])
            await asyncio.sleep(self._pause)
        else:
            raise ValueError("账单页数超过上限")
        added = await asyncio.to_thread(self.archive.add, self._account, rows)
        if deep:
            self._deep_ts = self._clock()
        await self._learn_contracts(rows)
        return added

    async def _learn_contracts(self, rows: list[dict[str, Any]]) -> None:
        known = await asyncio.to_thread(self.archive.contract_values)
        for symbol in sorted({r["instId"] for r in rows if r.get("instType") == "SWAP"} - set(known)):
            try:
                meta = await self._read(
                    lambda gw, s=symbol: gw.get_instrument_meta(s, InstrumentType.PERP))
                value = str(meta.contract_val)
            except Exception as exc:
                # Only quantities need it; the profit itself does not.
                logger.warning("{} 合约面值读取失败：{}", symbol, type(exc).__name__)
                continue
            await asyncio.to_thread(self.archive.save_contract_value, symbol, value)

    async def run(self, interval_sec: float = 60.0) -> None:
        with suppress(Exception):  # last known figures, until the first sync after a restart
            self._open = await asyncio.to_thread(self._load_open)
        while True:
            try:
                await self.sync()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("已平仓账单同步失败，稍后重试：{}", type(exc).__name__)
            with suppress(TimeoutError):
                async with asyncio.timeout(interval_sec):
                    await self._wake.wait()
                    await asyncio.sleep(2)  # bills follow the trade by a moment
            self._wake.clear()

    def _load(self) -> tuple[dict[str, list[Round]], dict[str, Decimal]]:
        if self._account is None:
            # Right after a restart, or while the exchange is unreachable.
            known = self.archive.accounts()
            self._cache.clear()
            if len(known) != 1:
                return {}, {}
            self._account_hint = known[0]
        values = {k: Decimal(v) for k, v in self.archive.contract_values().items()}
        rounds = {}
        for coin, count in self.archive.counts(self._account or self._account_hint).items():
            if coin in _CASH or not coin:
                continue
            cached = self._cache.get(coin)
            if cached is None or cached[0] != count:
                cached = (count, build_rounds(coin, self.archive.rows(self._account or self._account_hint, coin)))
                self._cache[coin] = cached
            rounds[coin] = cached[1]
        return rounds, values

    def _overview(self) -> dict[str, Any]:
        rounds, values = self._load()
        coins, totals = [], {}
        names = ("funding_usdt", "interest_usdt", "fees_usdt", "spread_usdt", "net_usdt")
        for coin, all_rounds in rounds.items():
            closed = _closed_only(all_rounds)
            if not closed:
                continue
            parts = [r.parts() for r in closed]
            added = {n: sum((p[n] for p in parts), _ZERO) for n in names}
            totals = {n: totals.get(n, _ZERO) + added[n] for n in names}
            coins.append({
                "base_ccy": coin,
                "last_closed_ts_ms": max(r.closed_ts or 0 for r in closed),
                "still_open": len(closed) < len(all_rounds),
                **{n: quantize_str(v, 4) for n, v in added.items()},
                "rounds": [summarize(r, values) for r in reversed(closed)],
            })
        coins.sort(key=lambda c: -c["last_closed_ts_ms"])
        span = self.archive.span(self._account or self._account_hint)
        earn = sum(
            (_dec(r.get("balChg")) for r in self.archive.rows(self._account or self._account_hint, "USDT")
             if r.get("subType") == AUTO_EARN), _ZERO,
        )
        return {
            "synced_ts_ms": self._synced_ts, "error": self._error,
            "since_ts_ms": span[0] if span else None, "coins": coins,
            "totals": {n: quantize_str(totals.get(n, _ZERO), 4) for n in names},
            "auto_earn_usdt": quantize_str(earn, 4),
        }

    async def overview(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._overview)

    def _calendar(self, month: str | None) -> dict[str, Any]:
        rounds, _ = self._load()
        today = _day(self._clock())
        span = self.archive.span(self._account or self._account_hint)
        return {
            "synced_ts_ms": self._synced_ts, "error": self._error, "today": today,
            "first_day": _day(span[0]) if span else None,
            **month_calendar(rounds, month or today[:7]),
        }

    async def calendar(self, month: str | None = None) -> dict[str, Any]:
        return await asyncio.to_thread(self._calendar, month)

    def _detail(self, round_id: str) -> dict[str, Any] | None:
        rounds, values = self._load()
        for position in _closed_only(rounds.get(round_id.split("-")[0], [])):
            if position.round_id == round_id:
                return describe(position, values)
        return None

    async def detail(self, round_id: str) -> dict[str, Any] | None:
        return await asyncio.to_thread(self._detail, round_id)
