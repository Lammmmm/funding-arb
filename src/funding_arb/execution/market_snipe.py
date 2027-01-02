"""Spot-market inventory capture with an independent, fill-driven perpetual hedger.

No transfer, manual borrow or automatic position unwind is used. With ``limit_follow`` the
orders after the first market fill are limit orders, repriced by ``limit_chase``.
Every order intent is durable before submission; an unknown outcome is reconciled
by its original client ID and is never resubmitted under a new ID.
"""

import asyncio
import hashlib
import heapq
import re
import time
from collections import Counter, deque
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from decimal import ROUND_DOWN, ROUND_UP, Decimal
from datetime import datetime
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, model_validator

from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import (
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.exceptions import (
    AccountFrameInvalidated,
    AccountSamplePending,
    BatchCapacityReduced,
    ExchangeRetryPending,
    FundingRefreshPending,
    GatewayError,
    LowGradeWait,
    MarginRoomWait,
    NeedsOwner,
    NetworkTransientError,
    PositionsUnclear,
    RateLimitError,
    ReconciliationPendingError,
    StaleMarketDataError,
    UnfavorableYieldWait,
)
from funding_arb.core.precision import base_qty_to_exchange_size, rebalance_market_batches
from funding_arb.core.release_window import (
    FAST_RETRY_MS, HOUR_MS, WINDOW_END_MS, WINDOW_START_MS, retry_delay_ms,
)
from funding_arb.core.snipe_batches import (
    INITIAL_BATCH, LEAST_LOAN_USDT, LOAN_USE, MIN_LOCK_USDT, BatchLimits, LoanLimit, ladder,
)
from funding_arb.core.types import FillEvent, OrderBookSnapshot, OrderRequest, OrderState, PendingMarketHedge, now_ms
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.limit_chase import LimitChaser, chase_tag
from funding_arb.execution.snipe_keeper import TaskKeeper, needs_owner
from funding_arb.gateways.okx.constants import (
    OKX_ERR_ORDER_TOO_LARGE_CODES,
    OKX_ERR_TRY_LATER_CODES,
)
from funding_arb.gateways.okx.order_evidence import verify_empty_entry
from funding_arb.gateways.okx.http_client import priority_reads, request_timings
from funding_arb.gateways.okx.rate_limiter import BATCH_ORDERS_PER_2_SEC
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.strategy.entry_basis import (
    compute_locked_entry_basis as _compute_locked_entry_basis,
    format_locked_entry_basis_line,
    serialize_locked_entry_basis,
)
from funding_arb.strategy.quoter import compute_effective_basis_bps

D = Decimal
ZERO = D("0")
PROGRESS_ALERT_USDT = D("500")
MAX_CONCURRENT_MARKET_TASKS = 20
PREPARE_TIMEOUT_SEC = 30
LOCK_RETRY_SEC = 30
# After this many empty tries in a row, one small order per interval is enough to look.
LADDER_MISSES = 5
# Others give quota back in several pieces. For this long after the last accepted order the
# refused rest is sent again as soon as OKX has answered, and such tries do not count above.
REFILL_SEC, REFILL_RETRY_MS = 1.0, 80
# For this long requests also go on under the present account sample, while the one that
# contains the sales is read in the background. Reading it takes about a second.
SETTLE_SEC = 5
# With ``limit_follow`` the first market order may sell this far below the best bid. The
# minimum basis decides before that.
FIRST_SLIPPAGE_BPS = D("50")
# Coins already sold must be bought back. A thin perpetual book is no reason to stop.
HEDGE_SLIPPAGE_BPS = D("200")
# What is not for sale within that, or cannot be ordered just now, is tried again after this
# pause, which doubles up to the second number.
HEDGE_RETRY_SEC = 0.1, 1.0
# Hedges lift the ask themselves. Only after this time does the highest price follow it, so that
# a thin book can fill up again.
HEDGE_REFILL_SEC = 5
# From then on somebody may have levelled the account by hand. Look before each new try.
HEDGE_RECHECK_SEC = 5
# How long levelling by hand on the page waits for a hedge whose result is not known yet.
HANDS_ON_WAIT_SEC = 15
# A coin is levelled unasked only this long after the last sale or hedge of its task, because
# the account may show one without the other, and not when quota is about to be released.
LEVEL_QUIET_SEC, LEVEL_LEAD_MS = 10, 30_000
# How long new parameters wait for the answer to an order that was just sent.
EDIT_WAIT_SEC = 3
# How often a task that waits for a better grade says so in the log.
GRADE_LOG_EVERY_SEC = 600
MARGIN_RETRY_MS = 5000  # MM moves slowly, and every try reads the account
# An own sale pushes the best bid down for a while. In 51 cases it was back within 10 seconds
# 72% of the time. Until then the gap before the sale counts for the grade.
OWN_SALE_SEC = 10
# A limit order is protected by its own price, which is corrected within moments. It does
# not need a new book from the exchange, which takes 50 to 450 ms on a quiet market.
LIMIT_BOOK_AGE_MS = 3000
# No order goes out while the books are too thin. Longer gaps are logged once they end, and
# this often while they last.
DEPTH_LOG_SEC, DEPTH_LOG_EVERY_SEC = 3, 60
_UNSENT_LOCAL_ABORT_CODES = frozenset(
    {"LOCAL_DEPTH_WAIT", "LOCAL_BASIS_WAIT", "LOCAL_RECONCILIATION_WAIT", "LOCAL_SUBMISSION_ABORT",
     "LOCAL_FRAME_INVALIDATED", "LOCAL_FUNDING_WAIT", "LOCAL_EXCHANGE_WAIT"}
)


def _fmt_plain_decimal(val: Decimal) -> str:
    """Format Decimal without scientific notation while keeping zero as '0'."""
    if val == ZERO:
        return "0"
    return format(val.normalize(), "f")


class InsufficientDepth(ValueError):
    pass


class OrderLost(RuntimeError):
    """No reply, and nobody knows yet what became of the order."""


class MinimumSizeRemainder(ValueError):
    pass


class UnfavorableBasisWait(ValueError):
    pass


class TargetExceeded(NeedsOwner, RuntimeError):
    pass


class UnsupportedAccount(NeedsOwner, ValueError):
    pass


class LoanLimitReached(NeedsOwner, ValueError):
    """OKX lends this account no more of the coin, before the task has caught anything."""


# For new tasks. Of the catches graded A or better up to 2027-01-01, what was sent at a gap of
# 20 bps or more made 112 USDT on 25,900, and what was sent below it lost 114 on 29,900.
DEFAULT_MIN_BASIS_BPS = D("20")


class MarketSnipeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    task_id: str | None = Field(default=None, pattern=r"^ms[a-zA-Z0-9]{6,28}$")
    ccy: str = Field(pattern=r"^[A-Z0-9]{1,24}$")
    target_notional_usdt: Decimal = Field(gt=0, le=D("100000000"))
    retry_interval_ms: int = Field(default=1000, ge=100, le=60000)
    max_slippage_bps: Decimal = Field(default=D("20"), ge=1, le=200, multiple_of=1)
    # Tasks stored before this field existed ran with -5. New ones get `DEFAULT_MIN_BASIS_BPS`.
    min_acceptable_basis_bps: Decimal = Field(default=D("-5"), ge=D("-500"), le=D("500"))
    # Funding received minus loan interest, before trading costs.
    min_net_apr_pct: Decimal = Field(default=ZERO, ge=D("-1000"), le=D("1000"))
    # None disables this task's independent cap. Shared V2 risk and hedge-failure
    # interlocks still apply; existing explicit numeric requests remain valid.
    max_unhedged_usdt: Decimal | None = Field(default=None, ge=1, le=D("1000000"))
    auto_fit_leverage: bool = True
    # After the first market fill, take the rest of the quota with limit orders.
    limit_follow: bool = False
    # Wait while the coin is graded B or C. Only the automatic loop asks for it: a coin the owner
    # picked may be worth it for a reason the grade does not see, such as the gap closing.
    refuse_low_grades: bool = False


class MarketSnipeUpdate(BaseModel):
    """What the owner decides. Everything else is fixed."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    target_notional_usdt: Decimal = Field(gt=0, le=D("100000000"))
    min_acceptable_basis_bps: Decimal = Field(
        default=DEFAULT_MIN_BASIS_BPS, ge=D("-500"), le=D("500"))
    min_net_apr_pct: Decimal = Field(default=ZERO, ge=D("-1000"), le=D("1000"))

    @model_validator(mode="before")
    @classmethod
    def _drop_retired(cls, data):
        """A page opened before the last release still sends them."""
        retired = {"retry_interval_ms", "max_slippage_bps", "max_unhedged_usdt", "limit_follow"}
        return {k: v for k, v in data.items() if k not in retired} if isinstance(data, dict) else data


class MarketSnipeCreate(MarketSnipeUpdate):
    task_id: str | None = Field(default=None, pattern=r"^ms[a-zA-Z0-9]{6,28}$")
    ccy: str = Field(pattern=r"^[A-Z0-9]{1,24}$")

    def request(self, *, refuse_low_grades: bool = False) -> MarketSnipeRequest:
        """One market order to find quota, then limit orders for the rest."""
        return MarketSnipeRequest(
            **self.model_dump(), limit_follow=True, refuse_low_grades=refuse_low_grades)


def inventory_exhausted(exc: Exception) -> bool:
    """51008 has many meanings: only explicit *pool* exhaustion is retryable."""
    if not isinstance(exc, GatewayError) or exc.outcome_unknown or exc.code != "51008":
        return False
    text = str(exc).lower()
    return bool(
        re.search(r"insufficient .*(?:available in (?:the )?loan pool|loan pool liquidity)", text)
        or re.search(r"\bplatform(?:['’]s)?\s+loan\s+quota\s+is\s+insufficient\b", text)
        or re.search(r"(?:借币池|借贷池|出借池).*(?:不足|无库存|耗尽)", text)
        or re.search(r"平台.*(?:可借币|借币库存|借贷额度|借币额度).*不足", text)
    )


def _not_executed(exc: GatewayError) -> bool:
    """The exchange refused this order, or the request never left this machine."""
    return not exc.outcome_unknown or getattr(exc, "never_sent", False)


def _try_again(exc: GatewayError) -> bool:
    """Not executed for a passing reason: the connection, a rate limit, or a busy exchange."""
    return _not_executed(exc) and (
        isinstance(exc, (RateLimitError, NetworkTransientError))
        or exc.code in OKX_ERR_TRY_LATER_CODES)


def _decode(cls, raw):
    data = dict(raw)
    enums = {
        "venue": VenueId,
        "inst_type": InstrumentType,
        "side": OrderSide,
        "order_type": OrderType,
        "margin_mode": MarginMode,
        "status": OrderStatus,
        "leg_type": LegType,
        "leg_role": LegRole,
    }
    decimals = {
        "qty_base",
        "price",
        "filled_qty_base",
        "avg_fill_price",
        "fee_paid",
        "fill_price",
        "fill_qty_base",
        "fee",
        "market_quote_notional_usdt",
        "market_slippage_bps",
    }
    for key, val in data.items():
        if key in enums:
            data[key] = enums[key](val)
        elif key in decimals and val is not None:
            data[key] = D(val)
    return cls(**data)


@dataclass
class MarketOrder:
    task_id: str
    request: OrderRequest
    budget: Decimal
    sent_ts_ms: int = field(default_factory=now_ms)
    state: OrderState | None = None
    unknown: bool = True
    rejected: bool = False
    error: str = ""
    audited: bool = False
    reference_price: Decimal = ZERO
    audit_queued: bool = False
    real_fills: dict = field(default_factory=dict)
    error_code: str = ""
    timings: dict[str, int] = field(default_factory=dict)
    reconciliation: dict = field(default_factory=dict)
    limit_price: Decimal = ZERO  # Last price the exchange confirmed, while it rests.
    lost: bool = False  # No answer in time. `snipe_keeper` finds out what became of it.
    _terminal_event: asyncio.Event | None = field(default=None, init=False, repr=False, compare=False)
    # Set at the first report of any kind, once someone waits for it.
    accepted_event: asyncio.Event | None = field(default=None, init=False, repr=False, compare=False)
    _on_change: Any = field(default=None, repr=False, compare=False)

    def __setattr__(self, name, value):
        object.__setattr__(self, name, value)
        if name in {'state', 'unknown', 'rejected', 'audited'}:
            callback = getattr(self, '_on_change', None)
            if callback is not None:
                callback(self)

    @property
    def terminal_event(self):
        if self._terminal_event is None:
            self._terminal_event = asyncio.Event()
        return self._terminal_event

    @property
    def pending(self):
        return not self.rejected and (
            self.unknown or self.state is None or not self.state.status.is_terminal
        )

    @property
    def limit(self):
        return self.request.order_type == OrderType.LIMIT

    @property
    def resting(self):
        """Accepted and waiting for buyers, possibly for a long time."""
        return self.limit and not self.unknown and self.state is not None and self.pending

    @property
    def unfilled(self):
        filled = self.state.filled_qty_base if self.state else ZERO
        return max(ZERO, self.request.qty_base - filled)

    def payload(self):
        return dict(
            task_id=self.task_id,
            request=asdict(self.request),
            budget=str(self.budget),
            sent_ts_ms=self.sent_ts_ms,
            state=asdict(self.state) if self.state else None,
            unknown=self.unknown,
            rejected=self.rejected,
            error=self.error,
            error_code=self.error_code,
            timings=self.timings.copy(),
            reconciliation=self.reconciliation.copy(),
            audited=self.audited,
            reference_price=str(self.reference_price),
        )


class MarketTask:
    def __init__(self, request: MarketSnipeRequest):
        self.request = request
        self.task_id = request.task_id or "ms" + uuid4().hex[:24]
        self.ccy = request.ccy
        self.spot_symbol = self.ccy + "-USDT"
        self.perp_symbol = self.spot_symbol + "-SWAP"
        self.status = "draft"
        self.control = "pause"
        self.error = ""
        # The owner started it and has not paused or stopped it. An interrupted task then
        # goes on by itself, see `snipe_keeper`. `halted` means that it cannot.
        self.keep_running = False
        self.halted = False
        self.stop_reason = ""  # Why it stopped for good, kept across restarts.
        self.trouble_ts_ms: int | None = None  # Since when it does not run properly.
        self.interruptions = 0
        self.run_started = 0.0
        self.resume_at = 0.0
        self.preparation_stage = ""
        self.stage_started_ts_ms = now_ms()
        self.created_ts_ms = now_ms()
        self.next_batch = INITIAL_BATCH
        self.stepping_down = False
        self.current_batch = ZERO
        self.attempts = 0
        self.successes = 0
        self.last_capture_ms: int | None = None
        self.last_hedge_ms: int | None = None
        self.baseline_spot: Decimal | None = None
        self.baseline_perp: Decimal | None = None
        self.baseline_ts_ms: int | None = None
        self.reconciled_interest_base = ZERO
        self.ref_price = ZERO
        self.entry_fee_rate = ZERO
        self.deep_books: dict = {}
        self._deep_book_fetches: dict = {}
        self.rates: dict = {}
        self.orders: dict[str, MarketOrder] = {}
        self._durable_misses: deque[str] = deque()
        self._pending_orders: dict[str, MarketOrder] = {}
        self._unaudited_orders: dict[str, MarketOrder] = {}
        self._accepted_ids: set[str] = set()
        self._successful_ids: set[str] = set()
        self._entry_prices: dict[str, Decimal] = {}
        self._entry_price_heap: list = []
        self._indexed_order_count = 0
        self.acc = ExposureAccumulator(self.ccy, OrderSide.BUY, HedgingConfig())
        self.changed = asyncio.Event()
        self.hedge_ready = asyncio.Event()
        self.runner: asyncio.Task | None = None
        self.gw: Any = None
        self.spot_meta: Any = None
        self.perp_meta: Any = None
        self.hedge_failed = False
        # Why the last sale is not hedged yet although the hedger goes on trying, and since
        # when. Until it is, nothing more is sold.
        self.hedge_late = ""
        self.hedge_late_since = 0.0
        self.hedge_tries = 0
        self.hedge_ask = None, 0.0  # The ask that the highest price is measured from, and its time.
        self.hedge_lock = asyncio.Lock()  # One hedge at a time, see also `levelling`.
        self.levelled_ns = 0  # When somebody last levelled the position the task began with.
        self.check_base = False  # The owner resumes it, and may have traded the coin meanwhile.
        self.hedge_recheck = False  # Somebody has levelled the coin. Look before buying more.
        self.hedge_cap: Decimal | None = None  # Smaller than the stated limit, once OKX refused that.
        # Why this run must not buy the missing hedge: it may have been bought already.
        self.hedge_doubt = ""
        # What somebody else bought instead of this task, see `find_outside_hedge`.
        self.levelled_spot = self.levelled_perp = ZERO
        self.sequence = 0
        self.activity_version = 0
        self.progress_alert_milestone = 0
        self.completed_with_dust = False
        self.completion_note = ""
        self.control_version = 0
        self.depth_wait_count = 0
        self.last_depth_wait_ts_ms: int | None = None
        # The present gap for lack of depth: its start, the end of the last wait, the last log.
        self.depth_since: float | None = None
        self.depth_until = self.depth_logged = 0.0
        self.depth_reason = ""
        self.basis_wait_count = 0
        self.last_basis_wait_ts_ms: int | None = None
        # The perpetual over spot, each between its bid and ask. For the grade only.
        self.premium_bps: Decimal | None = None
        self.premium_at = self.sold_at = float("-inf")
        self.grade_logged = float("-inf")
        self.next_retry_ts_ms: int | None = None
        self.book_changed = asyncio.Event()
        self.last_wire_ns: int | None = None
        self.last_inventory_wire_ns: int | None = None
        self.retry_deadline_ns: int | None = None
        self.last_spot_terminal_ns: int | None = None
        self.frame_retries = 0
        self.data_retries = 0
        self.account_read_cancelled = False
        self.depth_retry_until_ns = 0
        self.hedge_ready_ns: int | None = None
        self.active_hedge_ns: int | None = None
        # REST balance and position reads can land on different fills of a burst.
        # More than the 2 s that count: TURBO had 149 fills in 1.6 s on 2027-01-02.
        self.patrol_history: deque[tuple[int, Decimal, Decimal]] = deque(maxlen=512)
        # Both legs of the account without this task's fills, from its last sample at rest.
        self.account_rest: tuple[Decimal, Decimal] | None = None
        self.wire_history: deque = deque()
        self.timings: dict[str, int | str] = {}
        self.request_timings: dict[str, int] = {}
        # Limit follow-up. `limit_mode` starts once this run's first market order is
        # accepted. `opening_job` then confirms its fills while the rest is being locked.
        self.limit_mode = False
        self.first_order: MarketOrder | None = None
        self.first_accepted = 0.0
        self.opening_job: asyncio.Task | None = None
        self.caught_at = 0.0  # When the last order that borrows was accepted.
        self.pool_empty = False
        self.misses = 0  # Requests in a row that found the pool empty, see REFILL_SEC.
        self.ladder_size = 0  # Orders in the last request.
        self.limit_held = False
        self.limit_note = ""  # How the last limit orders went, for the page and the log.
        self.limit_run: Any = None
        self._limit_orders: dict[str, MarketOrder] = {}
        self.resting_added = asyncio.Event()
        self.chase_wake = asyncio.Event()
        self.refit_leverage = False  # The target was raised after the leverage was matched.
        # OKX lends less than the owner wants: what they asked for, and the note on the page.
        self.loan_limit: LoanLimit | None = None  # From the last account sample.
        self.wanted_usdt: Decimal | None = None
        self.loan_note = ""
        self.loan_full = False
        self.cancel_lock = asyncio.Lock()
        # A lower price is tried from `chase_tried` on. After sales at the present price, that
        # is above `chase_sold`, buyers get until `chase_hold` before the next one.
        self.chase_tried = self.chase_hold = 0.0
        self.chase_sold = ZERO
        self.gliding = True  # Until the pool runs short, see `limit_chase.GLIDE_SEC`.
        self.chase_stop = ""
        self.protected_at = 0.0

    def track_order(self, order):
        """Update small live indexes at every order transition; retain all audit history."""
        self._ensure_order_indexes()
        cid = order.request.client_order_id
        self.orders[cid] = order
        order._on_change = self.track_order
        for index, keep in (
            (self._pending_orders, order.pending),
            (self._unaudited_orders, not order.rejected and not order.audited),
        ):
            if keep:
                index[cid] = order
            else:
                index.pop(cid, None)
        for index, keep in (
            (self._accepted_ids, not order.rejected),
            (self._successful_ids, order.request.side == OrderSide.SELL
             and order.state is not None and order.state.status == OrderStatus.FILLED),
        ):
            if keep:
                index.add(cid)
            else:
                index.discard(cid)
        self.successes = len(self._successful_ids)
        if order.limit:
            if order.rejected:
                self._limit_orders.pop(cid, None)
            else:
                self._limit_orders[cid] = order
        if (order.request.side == OrderSide.SELL and order.state
                and order.state.filled_qty_base > ZERO):
            price = order.state.avg_fill_price
            if price is not None and self._entry_prices.get(cid) != price:
                self._entry_prices[cid] = price
                heapq.heappush(self._entry_price_heap, (-price, cid))
        self._indexed_order_count = len(self.orders)

    def rebuild_order_indexes(self):
        self._indexed_order_count = len(self.orders)
        self._pending_orders.clear()
        self._unaudited_orders.clear()
        self._accepted_ids.clear()
        self._successful_ids.clear()
        self._limit_orders.clear()
        self._entry_prices.clear()
        self._entry_price_heap.clear()
        for order in self.orders.values():
            self.track_order(order)
        self._indexed_order_count = len(self.orders)

    def archive_miss(self, cid):
        """Bound resident inventory misses only after their rejection is durable."""
        order = self.orders.get(cid)
        if not order or order.error_code != "51008" or not order.rejected or order.unknown:
            return
        self._durable_misses.append(cid)
        if len(self._durable_misses) > 256:
            old = self._durable_misses.popleft()
            item = self.orders.get(old)
            if (item and item.rejected and not item.unknown and item.state is None
                    and item.request.side == OrderSide.SELL and not item.reconciliation
                    and not item.real_fills and not item.audit_queued and item.error_code == "51008"):
                self._ensure_order_indexes()
                del self.orders[old]
                self._indexed_order_count = len(self.orders)

    def _ensure_order_indexes(self):
        # Compatibility for bulk imports. Production inserts use track_order.
        if len(self.orders) != self._indexed_order_count:
            self.rebuild_order_indexes()

    @property
    def unaudited(self):
        self._ensure_order_indexes()
        return [o for o in self._unaudited_orders.values() if not o.rejected and not o.audited]

    def set_phase(self, message):
        if self.preparation_stage != message:
            self.preparation_stage = message
            self.stage_started_ts_ms = now_ms()
            self.changed.set()

    @property
    def spot_notional(self):
        return self.acc.maker_filled_notional_usdt

    @property
    def spot_net(self):
        return abs(self.acc._maker_signed_base)

    @property
    def hedged_notional(self):
        if self.spot_net <= ZERO:
            return ZERO
        ratio = min(D("1"), max(ZERO, self.acc._taker_signed_base) / self.spot_net)
        return self.spot_notional * ratio

    @property
    def pending(self):
        self._ensure_order_indexes()
        return [o for o in self._pending_orders.values() if o.pending]

    @property
    def resting(self):
        return [o for o in self.pending if o.resting]

    @property
    def resting_price(self):
        """The lowest one. Orders locked later can stand below those that could not follow."""
        return min((o.limit_price or o.request.price for o in self.resting), default=None)

    @property
    def resting_value(self):
        return sum((o.unfilled * (o.limit_price or o.request.price) for o in self.resting), ZERO)

    @property
    def in_flight(self):
        """Orders whose result is due within moments, unlike a resting limit order."""
        return [o for o in self.pending if not o.resting]

    def _applied(self, o):
        entry = self.acc._orders.get((o.request.client_order_id, o.request.inst_type, o.request.symbol))
        return (entry.applied_qty_base, entry.applied_notional_usdt) if entry else (ZERO, ZERO)

    @property
    def resting_notional(self):
        """Quota held by unfilled limit orders, at the price it was locked."""
        self._ensure_order_indexes()
        return sum((
            o.budget * (1 - min(D("1"), self._applied(o)[0] / o.request.qty_base))
            for o in self._limit_orders.values() if o.pending
        ), ZERO)

    @property
    def opening_notional(self):
        """What the first market order may still sell after it was accepted."""
        o = self.first_order
        return max(ZERO, o.budget - self._applied(o)[1]) if o is not None and o.pending else ZERO

    @property
    def progress_notional(self):
        """Progress towards the target, with limit orders counted at their lock price.

        They lock a number of coins. Counting what they later sell for would leave a
        small rest after a lower price, or exceed the target after a higher one.
        """
        self._ensure_order_indexes()
        total = self.spot_notional + self.opening_notional
        for o in self._limit_orders.values():
            qty, paid = self._applied(o)
            share = D("1") if o.pending else min(D("1"), qty / o.request.qty_base)
            total += o.budget * share - paid
        return total

    @property
    def can_edit_parameters(self):
        """New parameters only decide about later orders, so a running task may get them."""
        return self.status not in {"completed", "stopped"} and self.control != "stop"

    @property
    def committed_notional(self):
        """Filled, held by limit orders or just sent. The target cannot go below it."""
        return self.progress_notional + sum((
            max(ZERO, o.budget - self._applied(o)[1]) for o in self.in_flight
            if o.request.side == OrderSide.SELL and not o.limit and o is not self.first_order
        ), ZERO)

    @property
    def entry_slippage_bps(self):
        return FIRST_SLIPPAGE_BPS if self.request.limit_follow else self.request.max_slippage_bps

    @property
    def hedge_slippage_bps(self):
        return HEDGE_SLIPPAGE_BPS if self.request.limit_follow else self.request.max_slippage_bps

    def compute_locked_entry_basis(self):
        return _compute_locked_entry_basis(
            direction=ArbDirection.NEGATIVE,
            maker_leg=LegType.SPOT,
            symbol_base=self.ccy,
            gross_maker_filled_base=self.acc.gross_maker_filled_base,
            maker_filled_notional_usdt=self.spot_notional,
            gross_taker_filled_base=self.acc.gross_taker_filled_base,
            taker_filled_notional_usdt=self.acc.taker_filled_notional_usdt,
            maker_net_base=self.spot_net,
            taker_net_base=abs(self.acc._taker_signed_base),
            total_fees_by_ccy=self.acc.total_fees_by_ccy,
        )

    def move_base(self, leg, change):
        """An order of somebody else has changed this leg of the position the task began with."""
        spot, perp = (change, ZERO) if leg == LegType.SPOT else (ZERO, change)
        self.baseline_spot += spot
        self.baseline_perp += perp
        if self.account_rest is not None:
            self.account_rest = self.account_rest[0] + spot, self.account_rest[1] + perp
        self.activity_version += 1  # A sample that is just being read may not show it yet.
        self.levelled_ns = time.monotonic_ns()

    def payload(self):
        locked = serialize_locked_entry_basis(self.compute_locked_entry_basis())
        return dict(
            request=self.request.model_dump(mode="json"),
            task_id=self.task_id,
            status=self.status,
            control=self.control,
            keep_running=self.keep_running,
            stop_reason=self.stop_reason,
            error=self.error,
            next_batch=str(self.next_batch),
            current_batch=str(self.current_batch),
            attempts=self.attempts,
            successes=self.successes,
            last_capture_ms=self.last_capture_ms,
            last_hedge_ms=self.last_hedge_ms,
            baseline_spot=str(self.baseline_spot) if self.baseline_spot is not None else None,
            baseline_perp=str(self.baseline_perp) if self.baseline_perp is not None else None,
            baseline_ts_ms=self.baseline_ts_ms,
            reconciled_interest_base=str(self.reconciled_interest_base),
            levelled_spot=str(self.levelled_spot),
            levelled_perp=str(self.levelled_perp),
            completed_with_dust=self.completed_with_dust,
            completion_note=self.completion_note,
            limit_note=self.limit_note,
            wanted_usdt=str(self.wanted_usdt) if self.wanted_usdt is not None else None,
            loan_note=self.loan_note,
            depth_wait_count=self.depth_wait_count,
            last_depth_wait_ts_ms=self.last_depth_wait_ts_ms,
            basis_wait_count=self.basis_wait_count,
            last_basis_wait_ts_ms=self.last_basis_wait_ts_ms,
            created_ts_ms=self.created_ts_ms,
            sequence=self.sequence,
            **locked,
        )

    def snapshot(self):
        def avg(notional, qty):
            return str(notional / qty) if qty > ZERO else None

        # A pending entry reserves its whole budget until terminal confirmation.
        outstanding = sum(
            (o.budget for o in self.pending if o.request.side == OrderSide.SELL
             and not o.limit and o is not self.first_order), ZERO
        )
        available = max(ZERO, self.request.target_notional_usdt - self.progress_notional - outstanding)
        resting = self.resting
        resting_base = sum((o.unfilled for o in resting), ZERO)
        if self.status == "completed":
            available = ZERO
        locked = serialize_locked_entry_basis(self.compute_locked_entry_basis())
        return dict(
            task_id=self.task_id,
            ccy=self.ccy,
            status=self.status,
            completed_with_dust=self.completed_with_dust,
            completion_note=self.completion_note,
            depth_wait_count=self.depth_wait_count,
            last_depth_wait_ts_ms=self.last_depth_wait_ts_ms,
            basis_wait_count=self.basis_wait_count,
            last_basis_wait_ts_ms=self.last_basis_wait_ts_ms,
            min_acceptable_basis_bps=str(self.request.min_acceptable_basis_bps),
            min_net_apr_pct=_fmt_plain_decimal(self.request.min_net_apr_pct),
            limit_follow=self.request.limit_follow,
            resting_orders=len(resting),
            resting_base=_fmt_plain_decimal(resting_base),
            resting_price=str(self.resting_price) if resting else None,
            resting_usdt=str(self.resting_value.quantize(D("0.01"))),
            limit_note=self.limit_note,
            loan_note=self.loan_note,
            next_retry_ts_ms=self.next_retry_ts_ms,
            timings=self.timings.copy(),
            wire_attempts_last_minute=sum(ns >= time.monotonic_ns() - 60_000_000_000
                                          for ns in self.wire_history),
            control=self.control,
            auto_resume=self.keep_running and not self.halted
            and self.status in {"paused", "reconciling", "error"},
            stop_reason=self.stop_reason,
            can_edit_parameters=self.can_edit_parameters,
            target_notional_usdt=str(self.request.target_notional_usdt),
            current_batch_usdt=str(self.current_batch),
            next_batch_usdt=str(min(self.next_batch, available)),
            completed_notional_usdt=str(self.hedged_notional),
            remaining_notional_usdt=str(
                max(ZERO, self.request.target_notional_usdt - self.hedged_notional)
            ),
            spot_notional_usdt=str(self.spot_notional),
            spot_filled_base=str(self.acc.gross_maker_filled_base),
            spot_net_base=str(self.spot_net),
            perp_filled_base=str(self.acc.gross_taker_filled_base),
            unhedged_base=str(self.acc.confirmed_net_exposure_base),
            reconciled_interest_base=str(self.reconciled_interest_base),
            levelled_base=_fmt_plain_decimal(self.levelled_spot + self.levelled_perp),
            unhedged_usdt=str(abs(self.acc.confirmed_net_exposure_base) * self.ref_price),
            in_flight_hedge_base=str(self.acc.in_flight_hedge_qty_base),
            max_unhedged_usdt=str(self.request.max_unhedged_usdt)
            if self.request.max_unhedged_usdt is not None
            else None,
            unhedged_limit_enabled=self.request.max_unhedged_usdt is not None,
            retry_interval_ms=self.request.retry_interval_ms,
            progress_alert_interval_usdt=str(PROGRESS_ALERT_USDT),
            max_slippage_bps=str(self.entry_slippage_bps),
            attempts=self.attempts,
            successes=self.successes,
            success_rate_pct=str(D(self.successes) * 100 / self.attempts) if self.attempts else "0",
            last_capture_ms=self.last_capture_ms,
            last_hedge_ms=self.last_hedge_ms,
            spot_avg_price=avg(self.spot_notional, self.acc.gross_maker_filled_base),
            perp_avg_price=avg(
                self.acc.taker_filled_notional_usdt, self.acc.gross_taker_filled_base
            ),
            fees_by_ccy={k: str(v) for k, v in self.acc.total_fees_by_ccy.items()},
            failure_reason=self.error,
            preparation_stage=self.preparation_stage if self.status == "preparing" else None,
            stage_elapsed_ms=max(0, now_ms() - self.stage_started_ts_ms)
            if self.status == "preparing"
            else None,
            has_unknown_orders=any(o.unknown for o in self.pending),
            rates={
                **self.rates,
                "estimated_daily_net_usdt": _fmt_plain_decimal(
                    self.hedged_notional * D(self.rates["net_apr_pct"]) / D("36500")
                )
                if "net_apr_pct" in self.rates
                else None,
            },
            created_ts_ms=self.created_ts_ms,
            **locked,
        )


class MarketSnipeEngine:
    def __init__(
        self,
        *,
        store: MarketSnipeStore,
        gateway_provider,
        risk,
        alert=None,
        on_change=None,
        confirmation_timeout_ms=10000,
    ):
        self.store, self.gateway_provider, self.risk = store, gateway_provider, risk
        self.alert, self.on_change = alert, on_change
        self.confirmation_timeout_ms = confirmation_timeout_ms
        self.tasks: dict[str, MarketTask] = {}
        self._control_lock = asyncio.Lock()
        self._audit: asyncio.Queue = asyncio.Queue(maxsize=10000)
        self._writer: asyncio.Task | None = None
        self._progress_worker: asyncio.Task | None = None
        self._progress_wakeup = asyncio.Event()
        self._progress_idle = asyncio.Event()
        self._progress_idle.set()
        self._subscribed: set[int] = set()
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self._closing = False
        self._pending_posts: set[asyncio.Task] = set()
        self._reconciliation_locks: dict[str, asyncio.Lock] = {}
        self.chaser = LimitChaser(self)
        self.keeper = TaskKeeper(self)
        self._quiet_until = 0.0  # Audit writes wait while quota is being locked.
        self._levelling: Counter[str] = Counter()  # Coins that somebody levels right now.

    def patrol_hedges(self) -> dict[str, PendingMarketHedge]:
        """Expose exact leg values while a hedge is active or just settled."""
        result = {}
        now = time.monotonic_ns()
        window = min(2000, self.confirmation_timeout_ms) * 1_000_000
        for t in self.tasks.values():
            # A run that has just ended may still be seen in the middle of its last sale.
            runs = self._runs(t) and t.control == "run"
            if not runs and not (t.patrol_history and t.patrol_history[-1][0] + window > now):
                continue
            if (t.hedge_failed or t.baseline_spot is None or t.baseline_perp is None
                    or t.spot_notional <= ZERO or not runs and self._has_executable_unhedged(t)):
                continue
            # Keep the original trigger across the handoff to the HTTP/WS confirmation.
            # A later batch cannot extend the window of an earlier unfilled hedge.
            started = t.active_hedge_ns or t.hedge_ready_ns
            if t.acc.has_unknown_in_flight() or any(o.error for o in t.pending):
                continue
            history = tuple((s, p) for stamp, s, p in t.patrol_history if stamp + window > now)
            active = started is not None and t.acc.confirmed_net_exposure_base < ZERO
            if not active and (not history or t.acc.gross_taker_filled_base <= ZERO):
                continue
            deadline = started + window if active else t.patrol_history[-1][0] + window
            if now >= deadline:
                continue
            # The start of the task is hours ago, and every hour costs interest. On 2027-01-02
            # TURBO lacked 2.4 USDT of it here, and the patrol stopped the catch.
            spot, perp = t.account_rest or (
                t.baseline_spot - t.reconciled_interest_base, t.baseline_perp)
            result[t.ccy] = PendingMarketHedge(
                t.task_id, spot + t.acc._maker_signed_base, perp + t.acc._taker_signed_base,
                spot + perp, deadline, tuple((spot + s, perp + p) for s, p in history), active,
            )
        return result

    def _remember_leg_change(self, t, previous):
        if (self._initialized and t.baseline_spot is not None and t.baseline_perp is not None
                and previous != (t.acc._maker_signed_base, t.acc._taker_signed_base)):
            t.patrol_history.append((time.monotonic_ns(), *previous))

    @property
    def reconcile_blocked(self):
        return any(
            t.status != "draft"
            and (
                t.pending
                or (
                    t.status == "reconciling"
                    and (
                        bool(t._accepted_ids)
                        or t.acc.gross_maker_filled_base > ZERO
                        or t.acc.gross_taker_filled_base > ZERO
                    )
                )
                or (
                    t.perp_meta is not None
                    and t.acc.confirmed_net_exposure_base != ZERO
                    and base_qty_to_exchange_size(
                        abs(t.acc.confirmed_net_exposure_base),
                        t.perp_meta,
                        strict_min_check=False,
                        ref_price=t.ref_price if t.ref_price > ZERO else None,
                    )[1]
                    > ZERO
                )
            )
            for t in self.tasks.values()
            if t.runner is None or t.runner.done()
        )

    async def initialize(self):
        async with self._init_lock:
            await self._initialize()

    async def _initialize(self):
        if self._initialized:
            return
        await self.store.initialize()
        rows = await self.store.load(recovery=True)
        for row in rows["tasks"]:
            task = MarketTask(MarketSnipeRequest.model_validate(row["request"]))
            task.task_id = row["task_id"]
            for name in (
                "status",
                "error",
                "attempts",
                "successes",
                "last_capture_ms",
                "last_hedge_ms",
                "sequence",
                "created_ts_ms",
            ):
                setattr(task, name, row[name])
            for name in ("baseline_spot", "baseline_perp", "next_batch", "current_batch"):
                setattr(task, name, D(row[name]) if row[name] is not None else None)
            task.baseline_ts_ms = row.get("baseline_ts_ms") or task.created_ts_ms
            task.reconciled_interest_base = D(row.get("reconciled_interest_base", "0"))
            task.levelled_spot = D(row.get("levelled_spot", "0"))
            task.levelled_perp = D(row.get("levelled_perp", "0"))
            task.acc.count_outside_hedge(task.levelled_spot, task.levelled_perp)
            task.completed_with_dust = bool(row.get("completed_with_dust", False))
            task.completion_note = row.get("completion_note", "")
            task.limit_note = row.get("limit_note", "")
            task.wanted_usdt = D(row["wanted_usdt"]) if row.get("wanted_usdt") else None
            task.loan_note = row.get("loan_note", "")
            task.depth_wait_count = row.get("depth_wait_count", 0)
            task.last_depth_wait_ts_ms = row.get("last_depth_wait_ts_ms")
            task.basis_wait_count = row.get("basis_wait_count", 0)
            task.last_basis_wait_ts_ms = row.get("last_basis_wait_ts_ms")
            task.control = "stop" if task.status in {"stopped", "completed"} else "pause"
            task.stop_reason = row.get("stop_reason", "")
            if task.status not in {"draft", "stopped", "completed"}:
                task.keep_running = bool(row.get("keep_running", False))
                task.status, task.error = (
                    "reconciling",
                    "服务已重启，核对原订单后自动继续，不重复提交" if task.keep_running
                    else "重启后已暂停；继续前核对原订单，不重复提交",
                )
            self.tasks[task.task_id] = task
        for row in rows["orders"]:
            t = self.tasks[row["task_id"]]
            order = MarketOrder(
                t.task_id,
                _decode(OrderRequest, row["request"]),
                D(row["budget"]),
                row["sent_ts_ms"],
                _decode(OrderState, row["state"]) if row["state"] else None,
                row["unknown"],
                row["rejected"],
                row["error"],
                row.get("audited", False),
                D(row.get("reference_price", "0")),
                error_code=row.get("error_code", ""),
                timings=row.get('timings', {}),
                reconciliation=row.get('reconciliation', {}),
            )
            t.track_order(order)
            # Background snapshots can lag a durable order intent. Recover the
            # sequence from every order ID as well, so a restart never reuses it.
            t.sequence = max(t.sequence, int(order.request.client_order_id[21:], 16))
            if order.state:
                self._account_order(t, order, order.state)
            if order.pending and order.request.side == OrderSide.BUY:
                t.acc.lock_in_flight_hedge(
                    order.request.client_order_id, order.request.qty_base, unknown_outcome=True
                )
        for row in rows["fills"]:
            self._account_fill(
                self.tasks[row["task_id"]], _decode(FillEvent, row["fill"]), persist=False
            )
        alert_tasks = set()
        for row in rows["alerts"]:
            t = self.tasks[row["task_id"]]
            alert_tasks.add(t.task_id)
            if row["sent"]:
                t.progress_alert_milestone = max(t.progress_alert_milestone, row["milestone"])
        for t in self.tasks.values():
            # Enabling this feature must not replay old, already ended tasks.
            # A persisted unsent alert is still recovered after a restart.
            if t.status in {"completed", "stopped"} and t.task_id not in alert_tasks:
                t.progress_alert_milestone = int(t.spot_notional // PROGRESS_ALERT_USDT)
        for t in self.tasks.values():
            entries = sorted(
                (o for o in t.orders.values() if o.request.side == OrderSide.SELL),
                key=lambda o: (o.sent_ts_ms, int(o.request.client_order_id.rsplit("s", 1)[-1], 16)),
            )
            archived, largest = rows["archived_rejections"].get(t.task_id, (0, 0))
            t.sequence = max(t.sequence, largest)
            t.attempts = archived + sum(
                1
                for o in entries
                if not (
                    o.rejected
                    and not o.unknown
                    and o.state is None
                    and o.error_code in _UNSENT_LOCAL_ABORT_CODES
                )
            )
            t.successes = sum(
                o.state is not None and o.state.status == OrderStatus.FILLED for o in entries
            )
            if entries:
                # Known-unsent depth checks do not reset an already doubled
                # batch, including after a process restart.
                last = next(
                    (
                        o
                        for o in reversed(entries)
                        if not (o.rejected and o.error_code in {
                            "LOCAL_DEPTH_WAIT", "LOCAL_BASIS_WAIT", "LOCAL_FRAME_INVALIDATED",
                            "LOCAL_FUNDING_WAIT", "LOCAL_RECONCILIATION_WAIT", "LOCAL_EXCHANGE_WAIT",
                        })
                    ),
                    None,
                )
                if last is not None:
                    t.next_batch = (
                        last.budget * 2
                        if last.state and last.state.status == OrderStatus.FILLED and not last.limit
                        else INITIAL_BATCH
                    )
        self._writer = asyncio.create_task(self._write_audit(), name="market-snipe-audit")
        self._initialized = True
        self._progress_worker = asyncio.create_task(
            self._write_progress_alerts(), name="market-snipe-progress-alerts"
        )
        for t in self.tasks.values():
            self._schedule_progress_alert(t)
        if await self.store.pending_control_alerts():
            self._progress_idle.clear()
            self._progress_wakeup.set()
        self.keeper.start()

    async def create(self, req: MarketSnipeRequest):
        async with self._control_lock:
            if req.task_id and req.task_id in self.tasks:
                old = self.tasks[req.task_id]
                if old.request != req:
                    raise ValueError("任务 ID 已存在且参数不同")
                return old.snapshot()
            if any(
                t.ccy == req.ccy and t.status not in {"stopped", "completed"}
                for t in self.tasks.values()
            ):
                raise ValueError("该币种已有循环抢币任务")
            t = MarketTask(req)
            await self.store.put("tasks", t.task_id, t.payload())
            self.tasks[t.task_id] = t
            return t.snapshot()

    async def control(self, task_id, action):
        if action == "reconcile":
            return await self.reconcile_task(task_id)
        async with self._control_lock:
            t = self.tasks[task_id]
            if action in {"start", "resume"}:
                await self._begin(t, action)
            elif action in {"pause", "stop"}:
                interrupted, t.keep_running = t.keep_running, False
                t.trouble_ts_ms = None
                if t.status in {'completed', 'stopped'} or (
                    t.control == action and t.status in {'paused', 'pausing', 'stopping', 'reconciling'}
                ):
                    if interrupted:
                        # It was only waiting to go on. Now it stays as it is.
                        t.next_retry_ts_ms = None
                        await self._queue_control_alert(t, action)
                        self._notify(t)
                    return t.snapshot()
                t.control_version += 1
                t.control = action
                if not t.runner or t.runner.done():
                    needs_reconcile = (
                        bool(t.pending)
                        or t.hedge_failed
                        or self._has_executable_unhedged(t)
                        or (
                            t.status == "reconciling"
                            and (
                                bool(t._accepted_ids)
                                or t.acc.gross_maker_filled_base > ZERO
                                or t.acc.gross_taker_filled_base > ZERO
                            )
                        )
                    )
                    if needs_reconcile:
                        t.status = "reconciling"
                    else:
                        t.status = "stopped" if action == "stop" else "paused"
                else:
                    t.status = "stopping" if action == "stop" else "pausing"
                t.changed.set()
                await self._queue_control_alert(t, action)
            else:
                raise ValueError("不支持的任务操作")
            return t.snapshot()

    async def _begin(self, t, action=None):
        """Start or resume a task. Without ``action`` it goes on by itself."""
        if t.status in {"completed", "stopped"}:
            raise ValueError("已结束任务不能再次启动")
        if t.runner and not t.runner.done():
            raise ValueError("上一轮仍在完成成交确认或对冲，请等待")
        reconciliation_lock = self._reconciliation_locks.get(t.task_id)
        if reconciliation_lock is not None and reconciliation_lock.locked():
            raise ValueError("正在只读核对原订单，请等待对账完成")
        active = [other for other in self.tasks.values()
                  if other.runner is not None and not other.runner.done()]
        cfg_fn = getattr(self.risk, "_cfg", None)
        risk_cfg = cfg_fn() if callable(cfg_fn) else None
        max_concurrent = (
            getattr(risk_cfg, "max_active_open_tasks", None) or MAX_CONCURRENT_MARKET_TASKS
        )
        if len(active) >= max_concurrent:
            raise ValueError(
                f"最多同时运行 {max_concurrent} 个循环任务；"
                f"当前运行：{'、'.join(other.ccy for other in active)}"
            )
        check_start = getattr(self.risk, "check_start", None)
        if check_start:
            check_start(t)
        before = t.control, t.status, t.error
        t.control, t.hedge_failed = "run", False
        t.status, t.error = "preparing", ""
        t.keep_running, t.halted, t.stop_reason = True, False, ""
        t.completed_with_dust, t.completion_note = False, ""
        t.next_retry_ts_ms = None
        t.set_phase("连接账户并核对原订单")
        try:
            if action:
                t.trouble_ts_ms, t.interruptions, t.check_base = None, 0, True
                await self._queue_control_alert(t, action)
            else:
                await self.store.put("tasks", t.task_id, t.payload())
        except Exception:
            t.control, t.status, t.error = before
            raise
        t.runner = asyncio.create_task(self._run(t), name="market-snipe-" + t.task_id)

    async def resume_by_itself(self, t) -> bool:
        """Go on after an interruption, unless the owner has decided otherwise meanwhile."""
        async with self._control_lock:
            if not self.keeper.waiting(t):
                return False
            await self._begin(t)
            return True

    def halt(self, t, reason=""):
        """Stop for good. The reason stays on the page until the owner starts it again."""
        t.keep_running, t.halted = False, True
        t.stop_reason, t.next_retry_ts_ms = reason or t.error, None
        self._queue("tasks", t, t.payload())

    @staticmethod
    def _has_executable_unhedged(t) -> bool:
        residual = abs(t.acc.confirmed_net_exposure_base)
        if residual <= ZERO:
            return False
        if t.perp_meta is None:
            return True
        _, executable = base_qty_to_exchange_size(
            residual,
            t.perp_meta,
            strict_min_check=False,
            ref_price=t.ref_price if t.ref_price > ZERO else None,
        )
        return executable > ZERO

    async def update_parameters(self, task_id: str, update: MarketSnipeUpdate):
        """Takes effect at once. Nothing is paused, cancelled, started or sent by this."""
        deadline = time.monotonic() + EDIT_WAIT_SEC
        while True:
            async with self._control_lock:
                t = self.tasks[task_id]
                if not t.can_edit_parameters:
                    raise ValueError("任务已结束或正在停止，不能修改参数")
                if update.target_notional_usdt >= t.committed_notional:
                    return await self._apply_parameters(t, update)
                sent = any(o.request.side == OrderSide.SELL for o in t.in_flight)
                if not sent or time.monotonic() >= deadline:
                    lowest = t.committed_notional.quantize(D("0.01"), rounding=ROUND_UP)
                    held = t.resting_notional
                    raise ValueError(
                        f"累计目标不能低于 {lowest} USDT（已成交 {t.spot_notional:.2f}" + (
                            f"，挂单已锁定 {held:.2f}；要放弃挂单，请先暂停任务）"
                            if held > ZERO else "）")
                    )
            # Most orders are refused within moments, and then no longer count.
            await asyncio.sleep(0.02)

    async def _apply_parameters(self, t, update):
        # Set before the first await: an order is either counted above, or approved for
        # the new parameters, see `_admit_batch`.
        old, limited = t.request, (t.wanted_usdt, t.loan_note)
        t.request = new = MarketSnipeRequest.model_validate({
            **old.model_dump(), **update.model_dump(exclude_unset=True),
        })
        if new.target_notional_usdt != old.target_notional_usdt:
            # Checked against the loan limit anew, see `_fit_target`.
            t.wanted_usdt, t.loan_note, t.loan_full = None, "", False
        try:
            await self.store.set_request(t.task_id, new.model_dump(mode="json"))
        except Exception:
            # Orders sent meanwhile must still fit into the target.
            t.request = old.model_copy(update={
                "target_notional_usdt": max(old.target_notional_usdt, t.committed_notional)})
            t.wanted_usdt, t.loan_note = limited
            raise
        # The queue may still hold a snapshot taken before the change.
        self._queue("tasks", t, t.payload())
        if new.target_notional_usdt > old.target_notional_usdt:
            t.refit_leverage = True
            if t.limit_mode and t.misses < LADDER_MISSES:
                t.next_batch = max(INITIAL_BATCH, self._unlocked(t))
        logger.info(
            "Market snipe {} new parameters while {}: target {} -> {}, basis {} -> {}, net APR {} -> {}",
            t.task_id, t.status, old.target_notional_usdt, new.target_notional_usdt,
            old.min_acceptable_basis_bps, new.min_acceptable_basis_bps,
            old.min_net_apr_pct, new.min_net_apr_pct,
        )
        t.changed.set()
        t.chase_wake.set()
        self._notify(t)
        return t.snapshot()

    async def reconcile_task(self, task_id):
        """Settle an idle original intent; never resume or hedge.

        Read-only, except that limit orders left resting by a crash are cancelled.
        """
        t = self.tasks[task_id]
        lock = self._reconciliation_locks.setdefault(task_id, asyncio.Lock())
        async with lock:
            if (t.runner is not None and not t.runner.done()) or t.control == "run":
                raise ValueError("任务运行中，请先暂停并等待当前订单终结")
            if t.status == "reconciling" and t.acc.gross_maker_filled_base > ZERO:
                return await self._reconcile_filled_task(t)
            if (t.status != "reconciling" or t.baseline_spot is None
                    or t.baseline_perp is None or t.acc.gross_maker_filled_base
                    or t.acc.gross_taker_filled_base or t.acc.in_flight_hedge_qty_base):
                return t.snapshot()
            proven = [o for o in t.orders.values() if o.reconciliation and o.rejected]
            rejected_only = bool(t.orders) and not t.pending and all(
                o.rejected and not o.unknown and o.state is None
                and o.request.side == OrderSide.SELL
                for o in t.orders.values()
            )
            if (t.baseline_spot or t.baseline_perp) and not (
                (proven or len(t.pending) == 1 and t.baseline_spot < ZERO < t.baseline_perp)
                and all(o.rejected or o.pending for o in t.orders.values())
            ):
                return t.snapshot()
            if rejected_only:
                # Restart also fences tasks whose submissions were all explicitly
                # rejected (or never submitted). Verify account positions below;
                # no uncertain intent is reclassified or resubmitted here.
                order = None
            elif len(t.pending) == 1:
                order = t.pending[0]
            elif not t.pending and proven:
                order = proven[-1]  # Recover a crash after proof commit, before budget release.
            else:
                return t.snapshot()
            if order is not None and (order.request.side != OrderSide.SELL or order.state is not None):
                return t.snapshot()
            acquire = getattr(self.risk, "acquire_task", None)
            if acquire:
                acquire(t)
            try:
                t.gw = await self.gateway_provider()
                if order is not None:
                    proof = order.reconciliation or await verify_empty_entry(
                        t.gw, t.spot_symbol, order.request.client_order_id, order.sent_ts_ms,
                        baseline_spot=t.baseline_spot, baseline_perp=t.baseline_perp,
                        baseline_ts_ms=t.baseline_ts_ms,
                    )
                    if proof is None:
                        return t.snapshot()
                t.spot_meta, t.perp_meta = await asyncio.gather(
                    t.gw.get_instrument_meta(t.spot_symbol, InstrumentType.MARGIN),
                    t.gw.get_instrument_meta(t.perp_symbol, InstrumentType.PERP),
                )
                if order is not None:
                    await self.reject_unexecuted(t, order, proof)
                await self._finish(t)
                t.status = "stopped" if t.control == "stop" else "paused"
                t.error = "已核实历史请求未产生仓位，已解除对账拦截；" + self._after_check(t)
                await self.store.put("tasks", t.task_id, t.payload())
                self._notify(t)
                return t.snapshot()
            finally:
                ledger = getattr(self.risk, "ledger", None)
                if ledger is not None:
                    ledger.unlock_executor(t.task_id)

    async def reject_unexecuted(self, t, order, proof):
        previous = (order.reconciliation, order.unknown, order.rejected,
                    order.error_code, order.error)
        order.reconciliation = proof
        order.unknown, order.rejected = False, True
        order.error_code = "VERIFIED_NO_EXECUTION"
        order.error = "只读对账已核实无成交、无挂单、无新增持仓；原请求保留，不重复提交"
        # Evidence must survive before releasing either risk reservation.
        try:
            await self.store.put("orders", t.task_id, order.payload(), order.request.client_order_id)
        except BaseException:
            (order.reconciliation, order.unknown, order.rejected,
             order.error_code, order.error) = previous
            raise
        if order.request.side == OrderSide.BUY:
            t.acc.release_in_flight_hedge(order.request.client_order_id)

    @staticmethod
    def _after_check(t):
        if t.keep_running:
            return "即将自动继续"
        reason = f"（暂停原因：{t.stop_reason}）" if t.stop_reason else ""
        return f"任务保持暂停，继续需手动恢复{reason}"

    async def _reconcile_filled_task(self, t):
        """Recover delayed trade evidence, including after restart."""
        if any(o.limit for o in t.pending):
            t.gw = await self.gateway_provider()
            await self.chaser.cancel(t, "服务重启前留下的挂单")
        if t.pending or t.acc.in_flight_hedge_qty_base:
            return t.snapshot()
        if t.baseline_spot is None or t.baseline_perp is None:
            return t.snapshot()  # Without the durable baseline, ownership cannot be proved.
        acquire = getattr(self.risk, "acquire_task", None)
        if acquire:
            acquire(t)
        try:
            t.gw = await self.gateway_provider()
            t.spot_meta, t.perp_meta = await asyncio.gather(
                t.gw.get_instrument_meta(t.spot_symbol, InstrumentType.MARGIN),
                t.gw.get_instrument_meta(t.perp_symbol, InstrumentType.PERP),
            )
            # A hedge that failed waits for the owner. They may have levelled it by hand.
            await self.find_outside_hedge(t)
            if t.hedge_failed:
                return t.snapshot()
            await self._audit.join()
            for order in t.orders.values():
                if not order.rejected and not order.audited:
                    if order.state is None or not order.state.status.is_terminal:
                        return t.snapshot()
                    order.audit_queued = True
                    try:
                        await self._audit_order_fills(t, order)
                    finally:
                        order.audit_queued = False
            await self._audit.join()
            # Success counts are evidence-derived, including an entry whose runner
            # stopped before incrementing its old loop-local counter.
            t._ensure_order_indexes()
            t.successes = len(t._successful_ids)
            await self._books(t)
            self._take_caught_as_target(t)
            if t.progress_notional > t.request.target_notional_usdt + self._quote_rounding_tolerance(t):
                raise ValueError("成交本金超出交易粒度允许的尾差，需核对")
            completed = await self._dust_remainder(t)
            await self._finish(t)
            if completed:
                self._complete_with_dust(t)
            else:
                t.status = "stopped" if t.control == "stop" else "paused"
                t.error = "真实成交、对冲及仓位已核实；剩余目标保留，" + self._after_check(t)
        except Exception as exc:
            t.status, t.error = "reconciling", f"订单或仓位对账未通过，保留预占：{exc}"
        finally:
            await self.store.put("tasks", t.task_id, t.payload())
            self._notify(t)
            ledger = getattr(self.risk, "ledger", None)
            if ledger is not None:
                ledger.unlock_executor(t.task_id)
        return t.snapshot()

    async def reconcile_inactive(self):
        """Check idle tasks without letting an ineligible record starve others."""
        for t in self.tasks.values():
            if t.status == "reconciling" and (t.runner is None or t.runner.done()):
                try:
                    if t.pending and not self.keeper.waiting(t):
                        await self.keeper.settle_idle(t)
                    else:
                        await self.reconcile_task(t.task_id)
                except Exception as exc:
                    logger.warning("Market snipe {} read-only recovery deferred: {}", t.task_id, exc)

    def list_tasks(self):
        return [
            t.snapshot()
            for t in sorted(self.tasks.values(), key=lambda t: t.created_ts_ms, reverse=True)
        ]

    async def _finish(self, t):
        async with t.hedge_lock:  # Not between a purchase by `levelling` and its count.
            await self.risk.finish(t)

    def ensure_close_allowed(self, ccy):
        """A same-coin entry could have started while close preparation awaited I/O."""
        if any(t.ccy == ccy and (
            t.control == "run" or t.keep_running or (t.runner and not t.runner.done()) or t.pending
            or t.status == "reconciling" or t.hedge_failed
        ) for t in self.tasks.values() if t.status not in {"completed", "stopped", "draft"}):
            raise ValueError(f"{ccy} 抢币任务仍有在途操作，请等待核对完成")
        if ccy in self.risk.adjusting_symbols:
            raise ValueError(f"{ccy} 正在核实杠杆变更，请稍后重试")

    def ensure_may_level(self, ccy):
        """Raises if the task of this coin has more to do than to wait for quota.

        It used to be enough that it ran. So the interest of a coin grew for as long as its task
        was looking for quota, until the patrol would have stopped the task for it.
        """
        t = self._open_task(ccy)
        if t is None or not self._runs(t) or t.control != "run":
            return self.ensure_close_allowed(ccy)
        if (t.baseline_spot is None or t.resting or t.hedge_failed or t.hedge_late or t.hedge_doubt
                or self._has_executable_unhedged(t) or t.acc.in_flight_hedge_qty_base
                or any(o.lost for o in t.pending)):
            raise ValueError(f"{ccy} 抢币任务还有挂单或对冲没完成")
        if t.patrol_history and (
                time.monotonic_ns() - t.patrol_history[-1][0] < LEVEL_QUIET_SEC * 1_000_000_000):
            raise ValueError(f"{ccy} 刚抢到货，等仓位稳定")
        if WINDOW_START_MS - LEVEL_LEAD_MS <= now_ms() % HOUR_MS < WINDOW_END_MS:
            raise ValueError("快到放额度的时间，先不打断抢币")
        if ccy in getattr(self.risk, "adjusting_symbols", ()):
            raise ValueError(f"{ccy} 正在核实杠杆变更，请稍后重试")

    async def stop_entries(self, *, action="pause", ccy=None, settle=False, reason=""):
        selected = [
            t
            for t in self.tasks.values()
            if (ccy is None or t.ccy == ccy) and t.status not in {"completed", "stopped", "draft"}
        ]
        for t in selected:
            await self.control(t.task_id, action)
            if reason:
                t.error = t.stop_reason = reason
                self._queue("tasks", t, t.payload())
        if settle:
            jobs = [t.runner for t in selected if t.runner and not t.runner.done()]
            if jobs:
                _, pending = await asyncio.wait(jobs, timeout=15)
                if pending:
                    raise ValueError("循环抢币仍在确认成交或对冲，暂不允许并发平仓")
            if any(t.pending or t.hedge_failed or t.status == "reconciling" for t in selected):
                raise ValueError("循环抢币尚有订单或敞口待对账，暂不允许自动平仓")
        return [t.task_id for t in selected]

    def _notify(self, t):
        t.changed.set()
        t.chase_wake.set()
        if self.on_change:
            self.on_change()

    def _schedule_progress_alert(self, t):
        if (
            self._initialized
            and self.alert
            and t.spot_notional >= (t.progress_alert_milestone + 1) * PROGRESS_ALERT_USDT
        ):
            self._progress_idle.clear()
            self._progress_wakeup.set()

    async def _queue_control_alert(self, t, action):
        if not self.alert:
            await self.store.put("tasks", t.task_id, t.payload())
            return
        labels = dict(
            start="启动请求已接受",
            resume="恢复请求已接受",
            pause="暂停请求已接受",
            stop="停止请求已接受",
            auto_paused="任务异常暂停",
            service_paused="服务退出，任务暂停",
        )
        event_id = uuid4().hex
        stamp = datetime.fromtimestamp(now_ms() // 1000, ZoneInfo("Asia/Shanghai")).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        note = (
            "正在核对原订单和执行风控；此通知不代表借币或成交成功。"
            if action in {"start", "resume"}
            else "已禁止新增抢币；已受理订单仍会继续确认并完成可执行对冲，保留已有持仓。"
        )
        payload = dict(
            # The unique event key prevents the shared dispatcher cooldown from
            # suppressing another genuine control of this task within 5 minutes.
            event=f"market_snipe_{action}:{event_id}",
            title=f"循环抢币 {t.ccy} · {labels[action]}",
            detail=f"时间：{stamp}（北京时间）\n任务：{t.task_id}\n"
            f"累计目标：{t.request.target_notional_usdt} USDT\n"
            f"现货已成交：{t.spot_notional} USDT；已配对：{t.hedged_notional} USDT\n"
            f"未对冲：{t.acc.confirmed_net_exposure_base} {t.ccy}；在途对冲：{t.acc.in_flight_hedge_qty_base} {t.ccy}\n"
            f"状态：{t.status}\n{note}" + (f"\n原因：{t.error}" if action == "auto_paused" else ""),
        )
        await self.store.save_control_alert(t.task_id, t.payload(), event_id, payload)
        self._progress_idle.clear()
        self._progress_wakeup.set()

    async def _write_progress_alerts(self):
        # One independent sender keeps Telegram/network/storage off both order
        # paths. Each pass serves at most one milestone per coin for fairness.
        while True:
            await self._progress_wakeup.wait()
            self._progress_wakeup.clear()
            failed = False
            if self.alert:
                for event_id, payload in await self.store.pending_control_alerts():
                    try:
                        sent = await self.alert(payload['event'], payload['title'], payload['detail'])
                        if sent is False:
                            failed = True
                            break
                        await self.store.mark_control_alert_sent(event_id)
                    except Exception as exc:
                        failed = True
                        logger.warning('Market snipe control alert retry: {}', type(exc).__name__)
                        break
            for t in list(self.tasks.values()):
                milestone = t.progress_alert_milestone + 1
                threshold = milestone * PROGRESS_ALERT_USDT
                if not self.alert or t.spot_notional < threshold:
                    continue
                payload = dict(
                    event="market_snipe_progress",
                    title=f"抢币成交 {t.ccy} · {threshold} USDT · {t.task_id}",
                    detail=(
                        f"现货实际成交累计达到 {threshold} USDT\n"
                        f"当前现货成交金额 {t.spot_notional} / {t.request.target_notional_usdt} USDT\n"
                        f"现货成交数量 {t.acc.gross_maker_filled_base} {t.ccy}\n"
                        f"永续已对冲数量 {t.acc.gross_taker_filled_base} {t.ccy}\n"
                        f"双腿已配对金额 {t.hedged_notional} USDT\n"
                        f"未对冲敞口 {t.acc.confirmed_net_exposure_base} {t.ccy}\n"
                        f"{format_locked_entry_basis_line(t.compute_locked_entry_basis())}\n"
                        "成交金额为单边本金；抢币成交不代表永续已全部对冲"
                    ),
                )
                try:
                    payload, sent = await self.store.queue_progress_alert(
                        t.task_id, milestone, payload
                    )
                    if not sent:
                        await self.alert(payload["event"], payload["title"], payload["detail"])
                        await self.store.mark_progress_alert_sent(t.task_id, milestone)
                    t.progress_alert_milestone = milestone
                except Exception as exc:
                    failed = True
                    logger.warning("Market snipe {} progress alert failed: {}", t.task_id, exc)
            pending = self.alert and any(
                t.spot_notional >= (t.progress_alert_milestone + 1) * PROGRESS_ALERT_USDT
                for t in self.tasks.values()
            )
            pending_control = self.alert and bool(await self.store.pending_control_alerts())
            if pending or pending_control:
                if failed:
                    await asyncio.sleep(1)
                self._progress_wakeup.set()
            else:
                self._progress_idle.set()

    def _queue(self, table, t, payload, key=None):
        if table == "fetch_fills":
            o = t.orders[key]
            if o.audited or o.audit_queued:
                return
            o.audit_queued = True
        try:
            self._audit.put_nowait((table, t.task_id, payload, key))
        except asyncio.QueueFull:
            t.control, t.status, t.error = (
                "pause",
                "error",
                "成交审计队列已满，停止新增抢币，保留对冲",
            )
            t.halted = True
            self._notify(t)

    async def _audit_order_fills(self, t, o):
        """Acknowledge an audit only after complete native fills share a durable commit."""
        key = o.request.client_order_id
        for _ in range(3):
            if sum((f.fill_qty_base for f in o.real_fills.values()), ZERO) >= o.state.filled_qty_base:
                break
            fills = await t.gw.get_order_fills(
                o.request.symbol, o.request.inst_type, client_order_id=key,
                exchange_order_id=o.state.exchange_order_id,
                leg_type=LegType.SPOT if o.request.side == OrderSide.SELL else LegType.PERP,
                leg_role=LegRole.MAKER if o.request.side == OrderSide.SELL else LegRole.TAKER,
            )
            for fill in fills or []:
                self._account_fill(t, fill, persist=False)
            if sum((f.fill_qty_base for f in o.real_fills.values()), ZERO) >= o.state.filled_qty_base:
                break
            await asyncio.sleep(0.1)
        confirmed_fills = list(o.real_fills.values())
        complete = sum((f.fill_qty_base for f in confirmed_fills), ZERO) == o.state.filled_qty_base
        records = [
            ("fills", t.task_id, dict(task_id=t.task_id, fill=asdict(fill)),
             "|".join(map(str, fill.dedup_key)))
            for fill in confirmed_fills
        ]
        audited_payload = o.payload()
        audited_payload["audited"] = complete
        records.append(("orders", t.task_id, audited_payload, key))
        # Preserve even partial real evidence for recovery, but never certify it.
        await self.store.put_many(records)
        o.audited = complete
        if not complete:
            raise RuntimeError("已成交订单暂未取得完整真实成交明细，保留原订单等待只读补账")

    async def _write_audit(self):
        carry = None
        while True:
            item = carry if carry is not None else await self._audit.get()
            carry = None
            table, tid, payload, key = item
            batch = [item]
            while time.monotonic() < self._quiet_until:
                await asyncio.sleep(0.005)  # The disk belongs to the next intent.
            try:
                if table == "fetch_fills":
                    t = self.tasks[tid]
                    o = t.orders[key]
                    await self._audit_order_fills(t, o)
                else:
                    # Batch ordinary WS audit rows without crossing a fill-audit
                    # barrier. Snapshot live state at flush time to avoid regressions.
                    while len(batch) < 128:
                        try:
                            following = self._audit.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                        if following[0] == "fetch_fills":
                            carry = following
                            break
                        batch.append(following)
                    records = []
                    for row_table, row_tid, row_payload, row_key in batch:
                        current = self.tasks[row_tid]
                        if row_table == "orders":
                            row_payload = current.orders[row_key].payload()
                        elif row_table == "tasks":
                            row_payload = current.payload()
                        records.append((row_table, row_tid, row_payload, row_key))
                    await self.store.put_many(records)
                    for row_table, row_tid, row_payload, row_key in records:
                        if row_table == "orders" and row_payload.get("error_code") == "51008":
                            self.tasks[row_tid].archive_miss(row_key)
            except Exception as exc:
                for failed_tid in {row[1] for row in batch}:
                    t = self.tasks[failed_tid]
                    if t.control == "run":
                        t.control = "pause"
                    t.status, t.error = "error", f"审计落盘失败：{exc}"
                    # Missing trade details are read again later. A failing disk is not.
                    t.halted = t.halted or table != "fetch_fills"
                    self._notify(t)
            finally:
                if table == "fetch_fills":
                    self.tasks[tid].orders[key].audit_queued = False
                for _ in batch:
                    self._audit.task_done()

    def _execution_guard(self, t, o, price, average=None):
        """Look at what was just filled at ``price``. ``average`` is that of the whole order."""
        if not self._initialized:
            return
        # Checks stop new entries; the independent hedger continues to reduce
        # already confirmed exposure even while the task is paused.
        reason = ""
        if (
            t.request.max_unhedged_usdt is not None
            and abs(t.acc.confirmed_net_exposure_base) * max(t.ref_price, price or ZERO)
            > t.request.max_unhedged_usdt
        ):
            reason = "实际未对冲敞口超过任务上限，停止新增抢币并继续对冲"
        # The order as a whole counts. Its last few coins may well cost more than the limit.
        if o.reference_price and average:
            sold = o.request.side == OrderSide.SELL
            adverse = (
                (o.reference_price - average if sold else average - o.reference_price)
                / o.reference_price
                * D("10000")
            )
            limit = t.entry_slippage_bps if sold else t.hedge_slippage_bps
            slipped = (f"{'现货' if sold else '永续'}这笔均价滑点 {adverse:.1f} bps，"
                       f"超过任务上限 {limit} bps")
            if t.request.limit_follow:
                # Everything after the first market order is sold at a fixed price that is
                # checked by itself. Stopping here would only give back the quota.
                if o.state.status.is_terminal and "slippage_bps" not in o.timings:
                    o.timings["slippage_bps"] = int(adverse)
                    if adverse > limit:
                        logger.warning(
                            "Market snipe {} goes on with limit orders: {}", t.task_id, slipped)
            elif adverse > limit:
                reason = f"{slipped}，停止新增抢币并核对成交"
        if reason:
            t.control, t.status, t.error = "pause", "error", reason

    def _fail_hedge(self, t, reason):
        first = not t.hedge_failed
        t.control, t.status, t.hedge_failed, t.halted = "pause", "error", True, True
        if first:
            t.error = f"永续对冲异常：{reason}"
        self._notify(t)
        if first and self.alert:
            asyncio.create_task(self._send_alert(t, "hedge_error", t.error))

    def _delay_hedge(self, t, reason):
        """A hedge is held up, and `_hedger` goes on trying. Sell nothing more meanwhile."""
        if not t.hedge_late:
            t.hedge_late_since = time.monotonic()
            logger.warning("Market snipe {} hedge is held up: {}", t.task_id, reason)
        missing = _fmt_plain_decimal(max(ZERO, -t.acc.confirmed_net_exposure_base))
        t.hedge_late = f"还差 {missing} {t.ccy} 的永续对冲，正在自动重试，补上前不再借币（{reason}）"
        if t.status != "error":
            t.error = t.hedge_late
        if t.control == "run":
            t.status = "waiting_hedge"
        self._notify(t)

    def _hedge_caught_up(self, t):
        if not t.hedge_late or t.acc.in_flight_hedge_qty_base:
            return
        logger.warning("Market snipe {} is hedged again after {:.1f} s and {} more tries",
                       t.task_id, time.monotonic() - t.hedge_late_since, t.hedge_tries)
        if t.error == t.hedge_late:
            t.error = ""
        t.hedge_late, t.hedge_tries = "", 0
        self._notify(t)

    def _leave_hedge(self, t, reason):
        """End this run. The keeper finds out what is unclear, and then the task goes on."""
        logger.warning("Market snipe {} hedge is unclear: {}", t.task_id, reason)
        if t.control == "run":
            t.control = "pause"
        t.status, t.error = "error", reason
        self._notify(t)

    async def find_outside_hedge(self, t) -> bool:
        """Before a hedge is bought late: has somebody else levelled the account meanwhile?

        Then it counts as this task's hedge, and nothing is missing any more. Raises if the
        account fits neither, because buying would be a guess.
        """
        count = getattr(self.risk, "count_outside_hedge", None)
        if (count is None or t.baseline_spot is None or t.baseline_perp is None
                or t.acc.confirmed_net_exposure_base >= ZERO
                or not self._has_executable_unhedged(t)):
            t.hedge_doubt, t.hedge_recheck = "", False
            return False
        try:
            found = await count(t)
        except PositionsUnclear as exc:
            t.hedge_doubt = str(exc)
            raise
        t.hedge_doubt, t.hedge_recheck = "", False
        if found:
            await self._hedged_by_hand(t)
        return found

    async def _hedged_by_hand(self, t):
        logger.warning(
            "Market snipe {} was levelled by somebody else: {} coins and {} perpetuals count as "
            "its hedge", t.task_id, t.levelled_spot, t.levelled_perp)
        t.hedge_failed = t.hedge_failed and self._has_executable_unhedged(t)
        await self.store.put("tasks", t.task_id, t.payload())
        self._queue("tasks", t, t.payload())  # The queue may still hold an older snapshot.
        t.hedge_ready.set()
        self._notify(t)

    def _open_task(self, ccy):
        """The task of this coin that is not over yet. Its last comparison is still a part of it."""
        found = [t for t in self.tasks.values() if t.ccy == ccy and t.status != "draft" and (
            t.status not in {"completed", "stopped"} or self._runs(t))]
        return found[-1] if found else None

    @asynccontextmanager
    async def levelling(self, ccy, *, unattended=False):
        """Somebody levels this coin. Its borrow task sells nothing and buys no hedge meanwhile.

        Yields a function that takes the leg and by how much it has changed, or None if that is
        not known for sure. What the task lacked counts as its own hedge. Everything else, such
        as interest, belongs to the position it began with. If that is not clear, the task looks
        at the account before it buys more. So nothing is bought twice, and the owner is never
        locked out. An ``unattended`` purchase is given up as soon as the task is busy.
        """
        t, counted = self._open_task(ccy), False

        async def count(leg, change):
            nonlocal counted
            if t is None or not change:
                return
            if self._has_executable_unhedged(t):
                counted = change > ZERO and self.risk.count_levelled(t, leg, change)
                if counted:
                    await self._hedged_by_hand(t)
            elif t.baseline_spot is not None and t.baseline_perp is not None and not t.pending:
                t.move_base(leg, change)
                logger.info(
                    "Market snipe {} goes on from a levelled position: {:+f} {} on the {} leg, now "
                    "{} coins and {} perpetuals before its own", t.task_id, change.normalize(), ccy,
                    leg.value, t.baseline_spot, t.baseline_perp)
                if discard := getattr(self.risk, "discard_sample", None):
                    discard(t)
                await self.store.put("tasks", t.task_id, t.payload())
                self._queue("tasks", t, t.payload())  # It may still hold an older snapshot.

        self._levelling[ccy] += 1
        try:
            if t is None:
                yield count
                return
            # An order that was just sent may sell. Then the task buys the hedge itself first.
            deadline = time.monotonic() + EDIT_WAIT_SEC
            while any(not o.lost for o in t.in_flight) and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            try:
                await asyncio.wait_for(
                    t.hedge_lock.acquire(), 1 if unattended else HANDS_ON_WAIT_SEC)
            except TimeoutError:
                raise ValueError(f"{ccy} 的抢币任务正在确认一笔对冲，请过几秒再试") from None
            try:
                if unattended:  # Giving up leaves no trace, so the hedge of a new sale is not late.
                    if t.pending:
                        raise ValueError(f"{ccy} 抢币任务有订单还没有结果")
                    self.ensure_may_level(ccy)
                try:
                    yield count
                finally:
                    t.hedge_recheck = (
                        self._has_executable_unhedged(t) and (t.hedge_recheck or not counted))
            finally:
                t.hedge_lock.release()
        finally:
            self._levelling[ccy] -= 1

    def _require_not_levelling(self, t):
        if self._levelling[t.ccy]:
            raise ReconciliationPendingError(f"正在补平 {t.ccy} 的仓位差额，补完自动继续")

    @staticmethod
    def _runs(t):
        return t.runner is not None and not t.runner.done()

    def _hedging(self, ccy):
        """Tasks about to buy a hedge that this coin lacks. No automatic order may do it then.

        Also while the keeper looks for a lost order. But an account that fits neither the
        fills nor a hedge waits for the owner to level it.
        """
        return [
            t for t in self.tasks.values()
            if t.ccy == ccy and not t.halted and (not t.hedge_doubt or t.pending)
            and (self._runs(t) or self.keeper.waiting(t))
            and (t.hedge_late or self._has_executable_unhedged(t))
        ]

    def hedges_by_itself(self, ccy) -> bool:
        return bool(self._hedging(ccy))

    def only_hedges(self, ccy) -> bool:
        """It sells nothing more until the missing hedge is bought. So there is nothing to stop,
        and a pause would only keep it from going on afterwards.
        """
        return any(t.hedge_late or not self._runs(t) for t in self._hedging(ccy))

    @staticmethod
    def _require_hedged(t):
        if t.hedge_late:
            raise InsufficientDepth(t.hedge_late)

    @staticmethod
    def _require_entry_enabled(t):
        if t.control != "run" or t.hedge_failed:
            raise GatewayError(
                t.error or "提交前已暂停，未发送至交易所", code="LOCAL_SUBMISSION_ABORT"
            )

    def _account_order(self, t, o, state):
        if o.state and state.filled_qty_base < o.state.filled_qty_base:
            return
        if o.state and o.state.status.is_terminal and not state.status.is_terminal:
            return
        first_terminal = not o.terminal_event.is_set()
        # A new price, or the same answer again, does not disturb an account sample.
        news = o.state is None or any(
            getattr(o.state, name) != getattr(state, name)
            for name in ("status", "filled_qty_base", "avg_fill_price", "fee_paid"))
        o.state = replace(state, inst_type=o.request.inst_type)
        o.unknown = False
        if o.accepted_event is not None:
            o.accepted_event.set()
        if self._initialized and state.filled_qty_base > ZERO:
            o.timings.setdefault('first_fill_seen_ts_ms', now_ms())
        if state.status.is_terminal:
            if self._initialized:
                o.timings.setdefault('terminal_seen_ts_ms', now_ms())
            o.terminal_event.set()
            if (self._initialized and first_terminal and o.request.side == OrderSide.SELL
                    and not o.limit):
                if state.status == OrderStatus.FILLED:
                    t.last_spot_terminal_ns = time.monotonic_ns()
        role = LegRole.MAKER if o.request.side == OrderSide.SELL else LegRole.TAKER
        leg = LegType.SPOT if role == LegRole.MAKER else LegType.PERP
        previous = (t.acc._maker_signed_base, t.acc._taker_signed_base)
        t.acc.apply_order_snapshot(o.state, leg_type=leg, leg_role=role)
        self._remember_leg_change(t, previous)
        self._schedule_progress_alert(t)
        self._execution_guard(t, o, state.avg_fill_price, state.avg_fill_price)
        if role == LegRole.TAKER and state.status.is_terminal:
            t.acc.release_in_flight_hedge(o.request.client_order_id)
            # The private stream can beat the HTTP acknowledgement. Block
            # entries synchronously on that first explicit failure event.
            if self._initialized and state.status == OrderStatus.CANCELED:
                if first_terminal:  # `_hedger` buys the rest.
                    self._delay_hedge(t, "永续市价单没有全部成交")
            elif self._initialized and (
                state.status != OrderStatus.FILLED or state.filled_qty_base < o.request.qty_base
            ):
                self._fail_hedge(t, "永续市价单未完整成交，停止后续抢币")
        t.activity_version += news
        self._wake_hedger(t)
        self._notify(t)
        if self._initialized and state.status.is_terminal:
            # The runner can drain and cancel the hedge coroutine before its
            # HTTP/confirmation await resumes. Audit terminal evidence here so
            # finishing never depends on that coroutine getting another turn.
            self._queue("fetch_fills", t, {}, o.request.client_order_id)

    def _account_fill(self, t, fill, persist=True):
        o = t.orders.get(fill.client_order_id)
        if o is None:
            return
        role = LegRole.MAKER if o.request.side == OrderSide.SELL else LegRole.TAKER
        fill = replace(
            fill,
            inst_type=o.request.inst_type,
            leg_role=role,
            leg_type=LegType.SPOT if role == LegRole.MAKER else LegType.PERP,
        )
        previous = (t.acc._maker_signed_base, t.acc._taker_signed_base)
        is_new = t.acc.record_fill(fill)
        if is_new:
            if role == LegRole.MAKER:
                t.sold_at = time.monotonic()
            self._remember_leg_change(t, previous)
            if self._initialized:
                o.timings.setdefault('first_fill_seen_ts_ms', now_ms())
            o.real_fills[fill.dedup_key] = fill
            self._execution_guard(t, o, fill.fill_price)
            t.activity_version += 1
            self._schedule_progress_alert(t)
            if persist:
                self._queue(
                    "fills",
                    t,
                    dict(task_id=t.task_id, fill=asdict(fill)),
                    "|".join(map(str, fill.dedup_key)),
                )
            self._wake_hedger(t)
            self._notify(t)

    @staticmethod
    def _wake_hedger(t):
        need = max(ZERO, -t.acc.projected_unhedged_signed_base)
        if t.hedge_ready_ns is None and need > ZERO and t.perp_meta is not None:
            _, executable = base_qty_to_exchange_size(
                need, t.perp_meta, strict_min_check=False, ref_price=t.ref_price
            )
            if executable > ZERO:
                t.hedge_ready_ns = time.monotonic_ns()
        t.hedge_ready.set()

    def _on_order(self, state):
        for t in self.tasks.values():
            o = t.orders.get(state.client_order_id)
            if o is not None:
                o.timings['ws_order_age_ms'] = max(0, now_ms() - state.updated_ts_ms)
                self._account_order(t, o, state)
                self._queue("orders", t, o.payload(), state.client_order_id)
                return

    def _on_fill(self, fill):
        for t in self.tasks.values():
            if fill.client_order_id in t.orders:
                t.orders[fill.client_order_id].timings['ws_fill_age_ms'] = max(0, now_ms() - fill.ts_ms)
                self._account_fill(t, fill)
                return

    def _on_book(self, book):
        for t in self.tasks.values():
            if book.symbol in {t.spot_symbol, t.perp_symbol}:
                t.book_changed.set()
                t.chase_wake.set()
                if t.status == 'waiting_depth':
                    t.changed.set()

    async def _wait_after_ladder(self, t, exc):
        """No more quota for now. What is already held keeps selling meanwhile."""
        t.next_batch = INITIAL_BATCH if t.misses >= LADDER_MISSES else max(
            INITIAL_BATCH, self._unlocked(t))
        if not t.resting and not self._just_caught(t):
            await self._settle_and_release_before_wait(t)
        if t.control != "run" or t.hedge_failed:
            return
        t.status, t.error = "waiting_inventory", str(exc)
        delay_ms = self._retry_delay_ms(t)
        if time.monotonic() - t.caught_at < REFILL_SEC:
            # Evenly spaced within OKX's limit, instead of a stop once it is used up.
            delay_ms = min(delay_ms, max(
                REFILL_RETRY_MS, t.ladder_size * 2000 // BATCH_ORDERS_PER_2_SEC))
        elif t.misses < LADDER_MISSES:
            delay_ms = min(delay_ms, FAST_RETRY_MS)
        sent_ns = t.last_wire_ns or time.monotonic_ns()
        t.retry_deadline_ns = sent_ns + delay_ms * 1_000_000
        t.next_retry_ts_ms = now_ms() + max(0, (t.retry_deadline_ns - time.monotonic_ns()) // 1_000_000)
        self._queue("tasks", t, t.payload())
        self._notify(t)

    def _just_caught(self, t):
        """Whether quota was taken moments ago and the pool may well be filled up again."""
        return (t.limit_mode and time.monotonic() - t.caught_at < SETTLE_SEC
                and hasattr(self.risk, "settle_sales"))

    async def _settle_sales(self, t) -> bool:
        """Nothing rests any more. Free the reservation of what was sold.

        Returns True if that took a pause, so that the caller starts over with a new
        account sample. Right after a catch there is none: see `SETTLE_SEC`.
        """
        run = t.limit_run
        if self._just_caught(t) and all(
                o.state.status == OrderStatus.FILLED for o in (run.orders if run else ())):
            if await self.risk.settle_sales(t) and t.limit_held:
                t.limit_held = False
                self.chaser.report(t)
            return False
        if not t.limit_held:
            return False
        # Long sold, or taken back. Judge the next entry by a new sample with new rates.
        await self._judge_anew(t)
        t.limit_held, t.stepping_down, t.next_batch = False, False, INITIAL_BATCH
        self.chaser.report(t)
        return True

    async def _judge_anew(self, t):
        """Wait for all hedges, free the reservation and drop the account sample."""
        await self._finish_opening(t)
        await self._settle_and_release_before_wait(t)
        discard = getattr(self.risk, "discard_sample", None)
        if discard:
            discard(t)

    async def _prepare(self, t):
        t.gw = await self.gateway_provider()
        profile = await t.gw.get_account_config(force_refresh=True)
        if profile.acct_lv != "3" or profile.pos_mode != "net_mode" or not profile.auto_loan:
            raise UnsupportedAccount("仅支持已开启自动借币的 OKX 跨币种全仓 net_mode；不会自动修改账户设置")
        if t.spot_symbol not in await t.gw.list_usdt_margin_markets():
            raise UnsupportedAccount("该币种不支持现货杠杆借币")
        t.spot_meta, t.perp_meta = await asyncio.gather(
            t.gw.get_instrument_meta(t.spot_symbol, InstrumentType.MARGIN),
            t.gw.get_instrument_meta(t.perp_symbol, InstrumentType.PERP),
        )
        if id(t.gw) not in self._subscribed:
            t.gw.event_bus.subscribe(OrderState, self._on_order)
            t.gw.event_bus.subscribe(FillEvent, self._on_fill)
            t.gw.event_bus.subscribe(OrderBookSnapshot, self._on_book)
            self._subscribed.add(id(t.gw))
        instruments = [(t.spot_symbol, InstrumentType.MARGIN), (t.perp_symbol, InstrumentType.PERP)]
        await t.gw.subscribe_market_data(instruments)
        await t.gw.subscribe_private_streams(instruments)
        if t.baseline_spot is None:
            # A purchase that levels the coin just now may be missing in it. One that comes
            # later finds this task, and moves the base.
            while self._levelling[t.ccy] and t.control == "run":
                await asyncio.sleep(0.05)
            async with t.hedge_lock:
                t.baseline_spot, t.baseline_perp = await asyncio.gather(
                    t.gw.get_net_position_base(t.spot_symbol, InstrumentType.MARGIN),
                    t.gw.get_net_position_base(t.perp_symbol, InstrumentType.PERP),
                )
                t.baseline_ts_ms = now_ms()
            t.check_base = False
        await self.chaser.cancel(t, "继续前先撤回上次留下的挂单")
        # Resume reconciles every original ID before permitting another sell.
        for o in list(t.pending):
            await self._confirm(t, o)
        for o in t.unaudited:
            if not o.pending and not o.rejected and o.state and not o.audited:
                self._queue("fetch_fills", t, {}, o.request.client_order_id)
        if any(o.state for o in t.unaudited):
            t.set_phase("核对原订单真实成交明细")
            await self._audit.join()
            if t.unaudited:
                raise ValueError("原订单真实成交明细尚未核对完整，未发送新增订单")
        check = getattr(self.risk, "check_settled", None)
        if t.check_base and check is not None and not t.pending:
            # Later the base tells whether somebody else has bought a late hedge.
            with suppress(AdmissionDenied):  # It is compared again at the end.
                async with t.hedge_lock:
                    await check(t)
        t.check_base = False
        await self.store.put("tasks", t.task_id, t.payload())

    @staticmethod
    def _book_matches_latest(book, latest):
        # A deep snapshot may supplement only the levels not visible on WS.
        # Every currently visible price AND quantity must agree on both sides;
        # never splice conflicting snapshots or replace a newer best price.
        return (
            book.symbol == latest.symbol and book.venue == latest.venue
            and bool(latest.bids and latest.asks)
            and book.bids[:len(latest.bids)] == latest.bids
            and book.asks[:len(latest.asks)] == latest.asks
        )

    def _cached_book(self, t, symbol, kind, fallback=None, *, prefer_depth=False):
        candidates = [
            t.gw.get_cached_orderbook(symbol, kind, max_age_ms=1000),
            t.deep_books.get((symbol, kind)),
            t._deep_book_fetches.get((symbol, kind, 400), (None, None))[1],
            fallback,
        ]
        valid = [b for b in candidates if b is not None and 0 <= now_ms() - b.ts_ms <= 1000]
        if not valid:
            return None
        # WS wins equal timestamps as well. Depth is considered only after the
        # newest shallow snapshot has proved insufficient for this batch.
        latest = max(valid, key=lambda b: b.ts_ms)
        if not prefer_depth:
            return latest
        consistent = [b for b in valid if b is latest or self._book_matches_latest(b, latest)]
        return max(consistent, key=lambda b: (len(b.bids) + len(b.asks), b.ts_ms))

    async def _books(self, t, *, depth=None, depth_symbols=None):
        started_ns = time.monotonic_ns()
        async def book(symbol, kind):
            requested_depth = depth if depth_symbols is None or symbol in depth_symbols else None
            cached = None if requested_depth else self._cached_book(t, symbol, kind)
            if requested_depth:
                fetched = t._deep_book_fetches.get((symbol, kind, requested_depth))
                if (fetched is not None
                        and time.monotonic_ns() - fetched[0] < 250_000_000):
                    cached = self._cached_book(
                        t, symbol, kind, fetched[1], prefer_depth=True,
                    )
                    if cached is None:
                        raise InsufficientDepth("近期深盘口已失效，等待新鲜行情后重新获取")
            if cached is not None:
                return cached
            try:
                result = await t.gw.get_orderbook(symbol, kind, depth=requested_depth or 20)
            except (TimeoutError, NetworkTransientError, RateLimitError) as exc:
                raise ExchangeRetryPending(
                    f"盘口读取暂不可用（{type(exc).__name__}），本批尚未发送"
                ) from exc
            t.timings['book_rest_requests'] = int(t.timings.get('book_rest_requests', 0)) + 1
            previous = t.deep_books.get((symbol, kind))
            if previous is None or result.ts_ms >= previous.ts_ms:
                t.deep_books[(symbol, kind)] = result
            if requested_depth:
                t._deep_book_fetches[(symbol, kind, requested_depth)] = (time.monotonic_ns(), result)
            # A WS update can arrive during this REST await. Reconcile against
            # that latest snapshot before returning any older deep response.
            return self._cached_book(
                t, symbol, kind, result, prefer_depth=bool(requested_depth),
            ) or result

        # During a burst both WS snapshots are usually available in this turn.
        # Keep the original REST fallback and the independent post-admission and
        # pre-wire checks. Do not reuse a pair across an await.
        spot = perp = None
        if depth is None and t.last_spot_terminal_ns is not None:
            spot = self._cached_book(t, t.spot_symbol, InstrumentType.MARGIN)
            perp = self._cached_book(t, t.perp_symbol, InstrumentType.PERP)
        if spot is None or perp is None:
            spot, perp = await asyncio.gather(
                book(t.spot_symbol, InstrumentType.MARGIN), book(t.perp_symbol, InstrumentType.PERP)
            )
            # The other leg's REST read may have yielded after this leg completed.
            spot = self._cached_book(
                t, t.spot_symbol, InstrumentType.MARGIN, spot,
                prefer_depth=bool(depth) and (depth_symbols is None or t.spot_symbol in depth_symbols),
            ) or spot
            perp = self._cached_book(
                t, t.perp_symbol, InstrumentType.PERP, perp,
                prefer_depth=bool(depth) and (depth_symbols is None or t.perp_symbol in depth_symbols),
            ) or perp
        t.timings['book_read_ms'] = (time.monotonic_ns() - started_ns) // 1_000_000
        if any(not 0 <= now_ms() - b.ts_ms <= 1500 for b in (spot, perp)):
            # A stale public snapshot is a known pre-send wait, not an account
            # or execution failure. The hedge path still treats it as a failure
            # and immediately interlocks new entries if exposure already exists.
            raise InsufficientDepth("双腿盘口过期，等待新鲜行情后自动继续")
        if not spot.best_bid or not perp.best_ask:
            raise InsufficientDepth("双腿盘口缺失，等待新鲜行情后自动继续")
        t.ref_price = max(spot.best_bid.price, perp.best_ask.price)
        return spot, perp

    @staticmethod
    def check_depth(levels, qty, slippage_bps, buy):
        if not levels or qty <= ZERO:
            raise ValueError("盘口深度或数量无效")
        first = levels[0].price
        limit = first * (1 + slippage_bps / D("10000") if buy else 1 - slippage_bps / D("10000"))
        left, total = qty, ZERO
        for level in levels:
            if (buy and level.price > limit) or (not buy and level.price < limit):
                break
            take = min(left, level.qty_base)
            total += take * level.price
            left -= take
            if left <= ZERO:
                return total / qty
        raise InsufficientDepth("允许滑点内盘口深度不足；不缩小批次")

    @staticmethod
    def quote_sell_depth(levels, budget, slippage_bps):
        """Estimate base actually sold to receive this fixed quote budget."""
        if not levels or budget <= ZERO:
            raise InsufficientDepth("现货买盘缺失或批次金额无效")
        floor = levels[0].price * (1 - slippage_bps / D("10000"))
        left, base = budget, ZERO
        for lv in levels:
            if lv.price < floor:
                break
            received = min(left, lv.price * lv.qty_base)
            base += received / lv.price
            left -= received
            if left <= ZERO:
                return base, budget / base
        raise InsufficientDepth(
            f"现货卖出 {budget} U：允许滑点内可见买盘仅 {budget - left} U，深度不足；不缩小批次"
        )

    def _entry_depth(self, t, budget, spot, perp):
        base, avg = self.quote_sell_depth(spot.bids, budget, t.entry_slippage_bps)
        hedge = base * (1 + t.entry_fee_rate) + abs(t.acc.confirmed_net_exposure_base)
        try:
            perp_avg = self.check_depth(perp.asks, hedge, t.entry_slippage_bps, True)
        except InsufficientDepth as exc:
            raise InsufficientDepth(
                f"永续买入预计 {hedge} {t.ccy}：允许滑点内可见卖盘深度不足；不缩小批次"
            ) from exc
        validator = getattr(self.risk, "validate_execution_basis", None)
        if validator:
            validator(t, avg, perp.best_ask.price)
        eff_basis_bps = compute_effective_basis_bps(buy_leg_price=perp_avg, sell_leg_price=avg)
        if eff_basis_bps < t.request.min_acceptable_basis_bps:
            raise UnfavorableBasisWait(
                f"等待有利基差（当前可执行 {eff_basis_bps:.2f} bps < 门槛 {t.request.min_acceptable_basis_bps:.2f} bps）"
            )
        return avg

    def _entry_book_gaps(self, t, budget, spot, perp):
        """Identify legs needing depth without granting risk admission."""
        missing = set()
        try:
            base, _ = self.quote_sell_depth(spot.bids, budget, t.entry_slippage_bps)
        except InsufficientDepth:
            missing.add(t.spot_symbol)
            # Even without the deeper spot VWAP, an ample perp book can prove
            # it covers the worst permitted base quantity. Otherwise fetch it.
            base = budget / (spot.best_bid.price * (1 - t.entry_slippage_bps / D("10000")))
        hedge = base * (1 + t.entry_fee_rate) + abs(t.acc.confirmed_net_exposure_base)
        try:
            self.check_depth(perp.asks, hedge, t.entry_slippage_bps, True)
        except InsufficientDepth:
            missing.add(t.perp_symbol)
        return missing

    async def _hedge_book(self, t, qty):
        """The perpetual asks, and how much of ``qty`` they sell within the allowed slippage.

        The coins are sold already, so a slow or missing spot book does not matter here.
        """
        symbol, kind = t.perp_symbol, InstrumentType.PERP

        def room(book):
            ask, since = t.hedge_ask
            if (ask is None or book.best_ask.price < ask
                    or time.monotonic() - since > HEDGE_REFILL_SEC):
                ask = book.best_ask.price
                t.hedge_ask = ask, time.monotonic()
            limit = ask * (1 + t.hedge_slippage_bps / D("10000"))
            return sum((level.qty_base for level in book.asks if level.price <= limit), ZERO)

        for prefer_depth in (False, True):
            book = self._cached_book(t, symbol, kind, prefer_depth=prefer_depth)
            if book is not None and book.asks and room(book) >= qty:
                t.deep_books[(symbol, kind)] = book
                return book, qty
        # Five levels say nothing about what is for sale behind them. Ask for all of it, and
        # do not wait for the 250 ms in which entries share one answer.
        deep, problem = None, "允许滑点内的永续卖盘不够"
        try:
            deep = await t.gw.get_orderbook(symbol, kind, depth=400, whole=True)
            if now_ms() - deep.ts_ms > 1500:
                deep, problem = None, "读到的永续深盘口已过期"
        except Exception as exc:
            problem = f"读不到永续深盘口：{exc}"
        latest = self._cached_book(t, symbol, kind)
        if deep is not None:
            t.deep_books[(symbol, kind)] = deep
            if latest is None or not latest.asks or latest.ts_ms <= deep.ts_ms:
                latest = deep
            else:
                # Trades change the top every few milliseconds, one's own hedges first of
                # all. There the newest update counts, and behind it the answer still holds.
                last = latest.asks[-1].price
                latest = replace(latest, asks=(
                    *latest.asks, *(level for level in deep.asks if level.price > last)))
        if latest is None or not latest.asks:
            raise InsufficientDepth(problem)
        _, size = base_qty_to_exchange_size(
            min(qty, room(latest)), t.perp_meta, strict_min_check=False,
            ref_price=latest.best_ask.price,
        )
        if size <= ZERO:
            raise InsufficientDepth(problem)
        return latest, size

    async def _liquid_books(self, t, *, budget=None, hedge_qty=None):
        if hedge_qty is not None:
            return None, *await self._hedge_book(t, hedge_qty)

        def validate(spot, perp):
            return self._entry_depth(t, budget, spot, perp)

        spot, perp = await self._books(t)
        try:
            avg = validate(spot, perp)
        except InsufficientDepth:
            # A five-level update cannot establish that the wider permitted
            # price interval is empty. Reuse only coherent deeper evidence.
            spot = self._cached_book(t, t.spot_symbol, InstrumentType.MARGIN, spot, prefer_depth=True) or spot
            perp = self._cached_book(t, t.perp_symbol, InstrumentType.PERP, perp, prefer_depth=True) or perp
            try:
                avg = validate(spot, perp)
            except InsufficientDepth:
                missing = self._entry_book_gaps(t, budget, spot, perp)
                spot, perp = await self._books(t, depth=400, depth_symbols=missing)
                latest_spot = self._cached_book(t, t.spot_symbol, InstrumentType.MARGIN, spot) or spot
                latest_perp = self._cached_book(t, t.perp_symbol, InstrumentType.PERP, perp) or perp
                try:
                    avg = validate(latest_spot, latest_perp)
                    spot, perp = latest_spot, latest_perp
                except InsufficientDepth:
                    avg = validate(spot, perp)
        return spot, perp, avg

    async def _confirm(self, t, o):
        deadline = time.monotonic_ns() + self.confirmation_timeout_ms * 1_000_000
        while o.pending and time.monotonic_ns() < deadline:
            t.changed.clear()
            try:
                await asyncio.wait_for(t.changed.wait(), timeout=0.1)
            except TimeoutError:
                if not o.pending:
                    break
                query = asyncio.create_task(t.gw.get_order(
                    o.request.symbol, o.request.inst_type,
                    client_order_id=o.request.client_order_id,
                ))
                terminal = asyncio.create_task(o.terminal_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {query, terminal}, return_when=asyncio.FIRST_COMPLETED,
                        timeout=max(0, (deadline - time.monotonic_ns()) / 1_000_000_000),
                    )
                    if query in done and o.pending:
                        self._account_order(t, o, query.result())
                except GatewayError as exc:
                    o.error = str(exc)
                finally:
                    for job in (query, terminal):
                        if not job.done():
                            job.cancel()
                    await asyncio.gather(query, terminal, return_exceptions=True)
        if o.pending:
            o.unknown = o.lost = True
            self._queue("orders", t, o.payload(), o.request.client_order_id)
            raise OrderLost("订单结果未确认；冻结原订单 ID，禁止重复下单或对冲")
        # Real fill IDs refine cumulative snapshots, fees and restart dedup. This
        # audit is off the entry producer's critical path.
        o.timings.setdefault('confirmed_ts_ms', now_ms())
        self._queue("orders", t, o.payload(), o.request.client_order_id)
        if not o.audited:
            self._queue("fetch_fills", t, {}, o.request.client_order_id)
        return o.state

    @staticmethod
    def _note_entry_sent(t, o, sent_ns):
        o.timings.update(t.request_timings)
        if t.last_inventory_wire_ns is not None:
            o.timings['probe_interval_ms'] = (sent_ns - t.last_inventory_wire_ns) // 1_000_000
            t.last_inventory_wire_ns = None
        if t.last_spot_terminal_ns is not None:
            o.timings['burst_gap_ms'] = (sent_ns - t.last_spot_terminal_ns) // 1_000_000
            t.last_spot_terminal_ns = None
        o.timings["frame_retries"] = t.frame_retries
        t.frame_retries = 0
        t.data_retries = 0
        t.depth_retry_until_ns = 0
        t.last_wire_ns = sent_ns
        t.wire_history.append(sent_ns)
        while t.wire_history and t.wire_history[0] < sent_ns - 60_000_000_000:
            t.wire_history.popleft()
        t.next_retry_ts_ms = None
        t.timings.update(o.timings)
        costs = {key: o.timings.get(key, 0) for key in (
            'risk_prepare_ms', 'risk_admit_ms', 'book_read_ms',
            'intent_persist_ms', 'http_rate_limit_ms', 'http_time_sync_ms',
        )}
        slowest = max(costs, key=costs.get)
        t.timings['slow_loop_reason'] = slowest if costs[slowest] >= 50 else ''

    @staticmethod
    def _client_id(t, kind):
        t.sequence += 1
        return f"ms{hashlib.sha256(t.task_id.encode()).hexdigest()[:18]}{kind}{t.sequence:x}"

    async def _persist_intent(self, t, *orders):
        """The intent and its sequence must survive a crash BEFORE any order is sent."""
        started_ns = time.monotonic_ns()
        if len(orders) == 1:
            o = orders[0]
            await self.store.save_intent(t.task_id, t.payload(), o.payload(), o.request.client_order_id)
        else:
            await self.store.save_intents(
                t.task_id, t.payload(), {o.request.client_order_id: o.payload() for o in orders})
        for o in orders:
            o.timings.update({key: t.timings[key] for key in (
                'admission_ms', 'risk_prepare_ms', 'risk_admit_ms',
                'account_sample_ms', 'book_read_ms', 'book_rest_requests',
                'sample_lock_ms', 'sibling_wait_ms',
                'sample_conflicts',
            ) if key in t.timings})
            o.timings['intent_persist_ms'] = (time.monotonic_ns() - started_ns) // 1_000_000
            o.timings['intent_durable_ts_ms'] = now_ms()

    def _check_limit_entry(self, t, price):
        """The last look before the network request. No REST or await here."""
        try:
            self._require_entry_enabled(t)
            self._require_not_levelling(t)
            self._require_hedged(t)
            books = self._known_books(t)
            if books is None:
                raise InsufficientDepth("发送前双腿盘口过期或缺失，未发送订单，等待新鲜行情")
            spot, perp = books
            if price < self.chaser.lowest_price(t, spot, perp):
                raise StaleMarketDataError("发送前基差变差，限价已低于门槛，按最新盘口重新定价")
            validator = getattr(self.risk, "validate_entry", None)
            if validator:
                validator(t, spot, perp, book_age_ms=LIMIT_BOOK_AGE_MS)
        except (InsufficientDepth, StaleMarketDataError) as exc:
            raise GatewayError(str(exc), code="LOCAL_DEPTH_WAIT") from exc
        except GatewayError:
            raise
        except Exception as exc:
            raise GatewayError(str(exc), code="LOCAL_SUBMISSION_ABORT") from exc

    async def _submit_limits(self, t, rungs, price):
        """Take quota with resting sales at ``price``, all in one request.

        Returns once the exchange has answered. Raises the refusal if there was any, also
        when some of the orders were accepted: the pool is empty then, or something else
        forbids more, and the caller treats both the same way as without a success.
        """
        orders = []
        for qty, budget in rungs:
            o = MarketOrder(t.task_id, OrderRequest(
                self._client_id(t, "s"), VenueId.OKX, t.spot_symbol, InstrumentType.MARGIN,
                OrderSide.SELL, OrderType.LIMIT, qty, price, margin_mode=MarginMode.CROSS,
                auto_borrow_repay=True, tag=chase_tag(t.task_id),
            ), budget)
            o.limit_price = price
            t.track_order(o)
            orders.append(o)
        t.ladder_size = len(orders)
        await self._persist_intent(t, *orders)
        started_ns = time.monotonic_ns()

        def before_send():
            self._check_limit_entry(t, price)
            sent_ns = time.monotonic_ns()
            for o in orders:
                o.timings['wire_send_ts_ms'] = now_ms()
                o.timings['pre_wire_wait_ms'] = (sent_ns - started_ns) // 1_000_000
            self._note_entry_sent(t, orders[0], sent_ns)

        before_send.timings = orders[0].timings
        before_send.market_entry = True
        try:
            results = await t.gw.place_orders([o.request for o in orders], pre_submit_check=before_send)
        except GatewayError as exc:
            results = [exc] * len(orders)
        self._quiet_until = 0.0
        refusals = []
        for o, result in zip(orders, results, strict=True):
            o.timings['http_return_ts_ms'] = now_ms()
            if not isinstance(result, GatewayError):
                self._account_order(t, o, result)
            elif o.state is None:
                o.error, o.error_code = str(result), result.code or ""
                if _not_executed(result):
                    o.unknown, o.rejected = False, True
                    refusals.append(result)
            self._queue("orders", t, o.payload(), o.request.client_order_id)
        held = [o for o in orders if o.state is not None]
        if refusals:
            t.gliding = False
        if held:
            self.chaser.accepted(t, held, price, refused=len(refusals))
        elif any(inventory_exhausted(refusal) for refusal in refusals):
            t.misses += time.monotonic() - t.caught_at >= REFILL_SEC
            if not t.pool_empty:
                t.pool_empty = True
                logger.info("Market snipe {} found the pool empty, no room for any order of {} U",
                            t.task_id, "/".join(f"{o.budget:.0f}" for o in orders))
        await self._recover_limits(
            t, [o for o in orders if o.pending and o.state is None], price)
        if held and all(o.state.status.is_terminal and o.state.status != OrderStatus.FILLED
                        for o in held):
            await self._wait(t, 1000)  # The exchange cancelled them at once. Do not race it.
        # Several reasons at once: an empty pool is the usual one, so name the other.
        for refusal in sorted(refusals, key=inventory_exhausted):
            raise refusal

    async def _recover_limits(self, t, missing, price):
        """The reply was lost. The private stream or a query knows which orders exist."""
        deadline = time.monotonic_ns() + self.confirmation_timeout_ms * 1_000_000
        while missing:
            await asyncio.gather(*(self.chaser.refresh(t, o) for o in missing))
            if found := [o for o in missing if o.state is not None]:
                for o in found:
                    o.error = ""
                self.chaser.accepted(t, found, price)
            missing = [o for o in missing if o.pending and o.state is None]
            if missing:
                if time.monotonic_ns() > deadline:
                    for o in missing:
                        o.lost = True
                    raise RuntimeError("限价单结果未确认；冻结原订单 ID，禁止重复下单")
                await asyncio.sleep(0.5)  # Hedges share the quota for order queries.

    async def _submit(self, t, *, spot, qty, budget=ZERO, reference_price=ZERO):
        hedge_trigger_ns = t.hedge_ready_ns if not spot else None
        if not spot:
            # This hedge owns the recorded trigger; later spot fills can now
            # timestamp the next hedge while this intent/HTTP is in flight.
            t.active_hedge_ns = hedge_trigger_ns
            t.hedge_ready_ns = None
        cid = self._client_id(t, "s" if spot else "h")
        req = OrderRequest(
            cid,
            VenueId.OKX,
            t.spot_symbol if spot else t.perp_symbol,
            InstrumentType.MARGIN if spot else InstrumentType.PERP,
            OrderSide.SELL if spot else OrderSide.BUY,
            OrderType.MARKET,
            qty,
            margin_mode=MarginMode.CROSS,
            auto_borrow_repay=spot,
            tag="arbmaker" if spot else "arbtaker",
            market_quote_notional_usdt=budget if spot else None,
            market_slippage_bps=t.entry_slippage_bps if spot else None,
        )
        o = MarketOrder(t.task_id, req, budget)
        o.reference_price = reference_price
        t.track_order(o)
        if not spot:
            t.acc.lock_in_flight_hedge(cid, qty)
        await self._persist_intent(t, o)
        send_check = None
        if spot:
            try:
                self._require_entry_enabled(t)
                sbook, pbook, _ = await self._liquid_books(t, budget=budget)

                def send_check():
                    try:
                        self._require_entry_enabled(t)
                        self._require_not_levelling(t)
                        self._require_hedged(t)
                        # No REST or await here: this check also runs after the
                        # HTTP limiter, immediately before the network request.
                        sb = (
                            self._cached_book(t, t.spot_symbol, InstrumentType.MARGIN, sbook)
                            or sbook
                        )
                        pb = (
                            self._cached_book(t, t.perp_symbol, InstrumentType.PERP, pbook) or pbook
                        )
                        if (
                            any(not 0 <= now_ms() - b.ts_ms <= 1500 for b in (sb, pb))
                            or not sb.best_bid
                            or not pb.best_ask
                        ):
                            raise InsufficientDepth("发送前双腿盘口过期或缺失，未发送订单，等待新鲜行情")
                        worst_qty = (
                            budget
                            / (sb.best_bid.price * (1 - t.entry_slippage_bps / D("10000")))
                            * (1 + t.entry_fee_rate)
                        )
                        ref = max(sb.best_bid.price, pb.best_ask.price)
                        if worst_qty > qty or (
                            t.request.max_unhedged_usdt is not None
                            and (worst_qty + abs(t.acc.confirmed_net_exposure_base)) * ref
                            > t.request.max_unhedged_usdt
                        ):
                            # The approval no longer covers this price. Size and
                            # admit the batch again instead of stopping the task.
                            raise StaleMarketDataError(
                                "发送前盘口变化超出已批准数量或敞口，未发送订单，按最新盘口重新核算"
                            )
                        try:
                            self._entry_depth(t, budget, sb, pb)
                        except InsufficientDepth:
                            sb = self._cached_book(t, t.spot_symbol, InstrumentType.MARGIN, sbook, prefer_depth=True) or sb
                            pb = self._cached_book(t, t.perp_symbol, InstrumentType.PERP, pbook, prefer_depth=True) or pb
                            self._entry_depth(t, budget, sb, pb)
                        cap = self._batch_limits(t).cap
                        if cap is not None and budget > cap:
                            raise AccountFrameInvalidated("发送前单笔限额已降低，重新拆批，未发送订单")
                        validator = getattr(self.risk, "validate_entry", None)
                        if validator:
                            validator(t, sb, pb)
                        t.ref_price, o.reference_price = ref, sb.best_bid.price
                    except UnfavorableBasisWait as exc:
                        raise GatewayError(str(exc), code="LOCAL_BASIS_WAIT") from exc
                    except (InsufficientDepth, StaleMarketDataError) as exc:
                        raise GatewayError(str(exc), code="LOCAL_DEPTH_WAIT") from exc
                    except GatewayError:
                        raise
                    except Exception as exc:
                        raise GatewayError(str(exc), code="LOCAL_SUBMISSION_ABORT") from exc

                send_check()
            except Exception as exc:
                o.unknown, o.rejected, o.error = False, True, str(exc)
                o.error_code = (
                    "LOCAL_BASIS_WAIT"
                    if isinstance(exc, UnfavorableBasisWait)
                    else "LOCAL_DEPTH_WAIT"
                    if isinstance(exc, (InsufficientDepth, StaleMarketDataError))
                    else getattr(exc, "code", "") or ""
                )
                self._queue("orders", t, o.payload(), cid)
                raise
        def before_send():
            if send_check:
                send_check()
            sent_ns = time.monotonic_ns()
            o.timings['wire_send_ts_ms'] = now_ms()
            o.timings['pre_wire_wait_ms'] = (sent_ns - submit_started_ns) // 1_000_000
            if spot:
                self._note_entry_sent(t, o, sent_ns)
                return
            if hedge_trigger_ns is not None:
                o.timings['hedge_dispatch_ms'] = (sent_ns - hedge_trigger_ns) // 1_000_000
            t.timings.update(o.timings)

        before_send.timings = o.timings
        before_send.market_entry = spot

        async def post_order():
            try:
                state = await t.gw.place_order(req, pre_submit_check=before_send)
                o.timings['http_return_ts_ms'] = now_ms()
                self._account_order(t, o, state)
            except GatewayError as exc:
                o.timings['http_return_ts_ms'] = now_ms()
                # A terminal private-stream fill is authoritative even if its
                # slower HTTP acknowledgement times out or arrives out of order.
                if o.state is not None and o.state.status == OrderStatus.FILLED:
                    o.error_code = exc.code or ''
                    return
                o.error = str(exc)
                o.error_code = exc.code or ""
                accounting = t.acc._orders.get((cid, req.inst_type, req.symbol))
                has_fills = bool(o.state and o.state.filled_qty_base) or bool(accounting and accounting.applied_qty_base)
                refused = _not_executed(exc) and not has_fills
                if not spot and refused and not (
                        _try_again(exc) or exc.code in OKX_ERR_ORDER_TOO_LARGE_CODES):
                    self._fail_hedge(t, str(exc))
                elif not spot:
                    # Sell nothing more before it is bought again, or `_confirm` has found it.
                    self._delay_hedge(t, str(exc))
                if refused:
                    o.unknown, o.rejected = False, True
                    if not spot:
                        t.acc.release_in_flight_hedge(cid)
                    raise
            finally:
                self._queue('orders', t, o.payload(), cid)

        o.timings['submit_called_ts_ms'] = now_ms()
        submit_started_ns = time.monotonic_ns()
        post = asyncio.create_task(post_order(), name='market-post-'+cid)
        self._pending_posts.add(post)
        def post_finished(job):
            self._pending_posts.discard(job)
            if not job.cancelled():
                job.exception()  # Retrieve a late exception after authoritative WS completion.
        post.add_done_callback(post_finished)
        opening = spot and t.request.limit_follow
        reported = o.terminal_event
        if opening:
            reported = o.accepted_event = asyncio.Event()
            if o.state is not None:
                reported.set()
        reported = asyncio.create_task(reported.wait())
        try:
            await asyncio.wait({post, reported}, return_when=asyncio.FIRST_COMPLETED)
            if post.done():
                await post
        finally:
            reported.cancel()
            await asyncio.gather(reported, return_exceptions=True)
        if opening and o.state is not None:
            # There is quota. Every moment until the rest is locked counts, so the
            # fills are confirmed on the side and `_finish_opening` judges them.
            self._quiet_until = time.monotonic() + 0.25
            t.first_order, t.first_accepted = o, time.monotonic()
            t.sold_at = t.first_accepted
            t.opening_job = asyncio.create_task(self._confirm(t, o), name="market-opening-" + cid)
            return o.state
        # With only an OPEN acknowledgement, _confirm still queries the
        # same ID and never counts acceptance as a completed capture.
        state = await self._confirm(t, o)
        if opening:
            t.first_order, t.first_accepted = o, time.monotonic()
            t.sold_at = t.first_accepted
        return state

    @staticmethod
    def _require_full_fill(state):
        if (
            state.status != OrderStatus.FILLED
            or state.filled_qty_base <= ZERO
            or not state.avg_fill_price
        ):
            raise RuntimeError("现货市价单未完整成交；已成交部分继续对冲，不自动重下")

    async def _finish_opening(self, t):
        """The first market order was only known to be accepted. It must also fill completely."""
        job, t.opening_job = t.opening_job, None
        if job is not None:
            self._require_full_fill(await job)

    async def _hedger(self, t):
        """Buy back every sale at once, and go on trying while that is only held up.

        Only an order that the exchange refuses for good ends this, see `_fail_hedge`. If a
        reply is lost, `_confirm` looks for the order, and after that the keeper does.
        """
        while not asyncio.current_task().cancelling():
            await t.hedge_ready.wait()
            t.hedge_ready.clear()
            async with t.hedge_lock:
                held_up = await self._buy_hedge(t)
            if held_up and not t.hedge_failed:
                self._delay_hedge(t, held_up)
                first, longest = HEDGE_RETRY_SEC
                pause = min(longest, first * 2 ** min(t.hedge_tries, 10))
                t.hedge_tries += 1
                await asyncio.sleep(pause)

    async def _buy_hedge(self, t) -> str:
        """One order for what is missing. Returns what kept it from buying all of that."""
        if t.hedge_failed or t.hedge_doubt:
            return ""
        need = max(ZERO, -t.acc.projected_unhedged_signed_base)
        _, qty = base_qty_to_exchange_size(
            need, t.perp_meta, strict_min_check=False, ref_price=t.ref_price
        )
        if qty <= ZERO:
            self._hedge_caught_up(t)
            return ""
        started, size, held_up = now_ms(), ZERO, ""
        try:
            late = t.hedge_late and time.monotonic() - t.hedge_late_since > HEDGE_RECHECK_SEC
            if (late or t.hedge_recheck) and await self._levelled_meanwhile(t):
                return ""
            # The exchange limits the size of a market order. The rest follows at once.
            qty = rebalance_market_batches(qty, t.perp_meta, t.ref_price)[0]
            qty = min(qty, t.hedge_cap or qty)
            _, book, size = await self._liquid_books(t, hedge_qty=qty)
            started = now_ms()
            state = await self._submit(
                t, spot=False, qty=size, reference_price=book.best_ask.price
            )
            if state.filled_qty_base < qty:
                held_up = "永续卖盘不够，先买了一部分"
        except OrderLost:
            self._leave_hedge(t, "永续对冲没有收到交易所回复，核实是否成交后自动继续")
        except PositionsUnclear as exc:
            t.hedge_doubt = str(exc)
            self._leave_hedge(t, t.hedge_doubt)
        except (InsufficientDepth, StaleMarketDataError) as exc:
            held_up = str(exc)
        except GatewayError as exc:
            smaller = None
            if exc.code in OKX_ERR_ORDER_TOO_LARGE_CODES:
                # The limit has been lowered since it was read. Go on with half of it.
                smaller = base_qty_to_exchange_size(
                    size / 2, t.perp_meta, strict_min_check=False)[1] or None
            if smaller or _try_again(exc):
                t.hedge_cap, held_up = smaller or t.hedge_cap, str(exc)
            else:
                self._fail_hedge(t, str(exc))
        except Exception as exc:
            self._fail_hedge(t, str(exc))
        finally:
            t.last_hedge_ms = now_ms() - started
            t.active_hedge_ns = None
            t.hedge_ready.set()
        self._queue("tasks", t, t.payload())
        return held_up

    async def _levelled_meanwhile(self, t):
        """A late hedge may be one too many. Positions tell only once every order is settled."""
        if any(o.lost for o in t.pending):
            raise PositionsUnclear("有订单没收到交易所回复，核实后再补永续对冲")
        if t.pending:
            raise StaleMarketDataError("挂单还没撤完，撤完并核对持仓后再补")
        try:
            return await self.find_outside_hedge(t)
        except PositionsUnclear:
            raise
        except Exception as exc:
            raise StaleMarketDataError(f"补单前读不到账户持仓：{exc}") from exc

    async def _wait(self, t, milliseconds):
        deadline = time.monotonic_ns() + milliseconds * 1_000_000
        while t.control == "run" and time.monotonic_ns() < deadline:
            if t.status == 'waiting_depth' and t.book_changed.is_set():
                return
            t.changed.clear()
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    t.changed.wait(), timeout=min(0.1, max(0.001, (deadline - time.monotonic_ns()) / 1_000_000_000))
                )

    async def _release_inflight_if_settled(self, t, *, positions_changed: bool = True):
        release_fn = getattr(self.risk, "release_inflight", None)
        if callable(release_fn):
            try:
                await release_fn(t, positions_changed=positions_changed)
            except TypeError:
                await release_fn(t)

    async def _settle_and_release_before_wait(self, t):
        has_fills = (
            callable(getattr(self.risk, "has_unsettled_burst_fills", None))
            and self.risk.has_unsettled_burst_fills(t)
        ) or bool(t.pending or t.acc.in_flight_hedge_qty_base)
        if not has_fills:
            unfilled_fn = getattr(self.risk, "release_unfilled_inflight", None)
            if callable(unfilled_fn):
                await unfilled_fn(t)
                return
            await self._release_inflight_if_settled(t, positions_changed=False)
            return
        await self._drain(t)
        await self._release_inflight_if_settled(t, positions_changed=True)

    @staticmethod
    def _is_sibling_sampling_wait(exc: Exception) -> bool:
        return "启动采样" in str(exc)

    async def _wait_sampling(self, t) -> None:
        if t.control != "run" or t.hedge_failed:
            return
        had_burst_fills = (
            callable(getattr(self.risk, "has_unsettled_burst_fills", None))
            and self.risk.has_unsettled_burst_fills(t)
        )
        if not had_burst_fills and not t.pending and not t.acc.in_flight_hedge_qty_base:
            unfilled_fn = getattr(self.risk, "release_unfilled_inflight", None)
            if callable(unfilled_fn):
                await unfilled_fn(t)
            else:
                await self._release_inflight_if_settled(t, positions_changed=False)
        else:
            await self._release_inflight_if_settled(t, positions_changed=had_burst_fills)
        wait_entry = getattr(self.risk, "wait_entry", None)
        if callable(wait_entry):
            await wait_entry(t)
        else:
            await self._wait(t, 100)

    async def _refresh_before_entry(self, t, exc):
        # Only local rejections before wire_send may enter this path. No order is replayed.
        self._require_entry_enabled(t)
        if t.frame_retries >= 2:
            # Immediate rechecks keep losing the race. Back off, then take a
            # fresh sample; the wait still pauses if an order is unsettled.
            t.frame_retries = 0
            await self._wait_for_data(t, AccountSamplePending(f"账户快照连续失效：{exc}"))
            return
        t.frame_retries += 1
        t.set_phase("其他任务结清，重新采样并检查新批次")
        logger.info("Market snipe {} recheck {}/2: {}", t.task_id, t.frame_retries, exc)
        # Do not release earlier fills or cancel an independent hedge during resampling.
        if t.in_flight or t.acc.in_flight_hedge_qty_base or t.hedge_ready_ns is not None:
            await self._drain(t)
        self._require_entry_enabled(t)
        # A resting order may sell, and be hedged, at any moment.
        if t.in_flight or not t.resting and (
            t.acc.in_flight_hedge_qty_base or t.hedge_ready_ns is not None
        ):
            raise ValueError("原订单尚未结清，未重新准入")

    async def _wait_depth(self, t, exc):
        if t.control != "run" or t.hedge_failed or t.hedge_late:  # See `_wait_for_hedge`.
            return
        had_burst_fills = (
            callable(getattr(self.risk, "has_unsettled_burst_fills", None))
            and self.risk.has_unsettled_burst_fills(t)
        )
        # A brief book gap within an active burst need not discard its valid frame
        # or its cumulative claim. Re-run full admission on the next book. The window
        # is fixed per filled batch and never applies to inventory or risk rejection.
        now = time.monotonic_ns()
        if had_burst_fills and t.last_spot_terminal_ns is not None:
            if not t.depth_retry_until_ns:
                t.depth_retry_until_ns = min(now + 250_000_000, t.last_spot_terminal_ns + 500_000_000)
            if now < t.depth_retry_until_ns:
                t.set_phase("连续加码等待盘口恢复")
                t.depth_wait_count += 1
                t.last_depth_wait_ts_ms = now_ms()
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        t.book_changed.wait(), min(.025, (t.depth_retry_until_ns - now) / 1e9)
                    )
                return
        if not had_burst_fills and not t.pending and not t.acc.in_flight_hedge_qty_base:
            unfilled_fn = getattr(self.risk, "release_unfilled_inflight", None)
            if callable(unfilled_fn):
                await unfilled_fn(t)
            else:
                await self._release_inflight_if_settled(t, positions_changed=False)
        else:
            await self._release_inflight_if_settled(t, positions_changed=had_burst_fills)
        changed = t.status != "waiting_depth"
        t.status, t.error = "waiting_depth", str(exc)
        t.depth_wait_count += 1
        t.last_depth_wait_ts_ms = now_ms()
        if t.depth_since is None:
            t.depth_since = t.depth_logged = time.monotonic()
        t.depth_reason = str(exc)
        # WS depth recovery wakes this wait immediately; a bounded fallback
        # serves quiet feeds without REST storms or inventory's fixed delay.
        delay_ms = min(250, t.request.retry_interval_ms)
        t.next_retry_ts_ms = now_ms() + delay_ms
        self._notify(t)
        if changed:
            self._queue("tasks", t, t.payload())
        try:
            await self._wait(t, delay_ms)
        finally:
            t.next_retry_ts_ms = None
            t.depth_until = time.monotonic()

    @staticmethod
    def _log_depth_wait(t, over=False):
        """Say how long thin or stale books kept the task from sending. Short gaps are normal."""
        if t.depth_since is None:
            return
        waited = t.depth_until - t.depth_since
        if over or t.status != "waiting_depth":
            t.depth_since = None
            if waited >= DEPTH_LOG_SEC:
                logger.info("Market snipe {} sent no new order for {:.1f} s for lack of depth: {}",
                            t.task_id, waited, t.depth_reason)
        elif t.depth_until - t.depth_logged >= DEPTH_LOG_EVERY_SEC:
            t.depth_logged = t.depth_until
            logger.info("Market snipe {} still waits for depth after {:.0f} s: {}",
                        t.task_id, waited, t.depth_reason)

    async def _wait_basis(self, t, exc):
        if t.control != "run" or t.hedge_failed:
            return
        had_burst_fills = (
            callable(getattr(self.risk, "has_unsettled_burst_fills", None))
            and self.risk.has_unsettled_burst_fills(t)
        )
        if not had_burst_fills and not t.pending and not t.acc.in_flight_hedge_qty_base:
            unfilled_fn = getattr(self.risk, "release_unfilled_inflight", None)
            if callable(unfilled_fn):
                await unfilled_fn(t)
            else:
                await self._release_inflight_if_settled(t, positions_changed=False)
        else:
            await self._release_inflight_if_settled(t, positions_changed=had_burst_fills)
        status = ("waiting_yield" if isinstance(exc, UnfavorableYieldWait)
                  else "waiting_grade" if isinstance(exc, LowGradeWait)
                  else "waiting_margin" if isinstance(exc, MarginRoomWait) else "waiting_basis")
        if (status in {"waiting_grade", "waiting_margin"}
                and time.monotonic() - t.grade_logged >= GRADE_LOG_EVERY_SEC):
            t.grade_logged = time.monotonic()
            logger.info("Market snipe {} does not borrow: {}", t.task_id, exc)
        changed = t.status != status or t.error != str(exc)
        t.status, t.error = status, str(exc)
        if status == "waiting_basis":
            t.basis_wait_count += 1
            t.last_basis_wait_ts_ms = now_ms()
        delay_ms = self._retry_delay_ms(t)
        if status == "waiting_margin":
            delay_ms = max(delay_ms, MARGIN_RETRY_MS)
        t.next_retry_ts_ms = now_ms() + delay_ms
        self._notify(t)
        if changed:
            self._queue("tasks", t, t.payload())
        try:
            await self._wait(t, delay_ms)
        finally:
            t.next_retry_ts_ms = None

    async def _wait_for_data(self, t, exc):
        # Outside both sampling and admission locks. A stale quote cannot
        # reset the batch or interrupt hedging of already executed entries.
        await self._settle_and_release_before_wait(t)
        if t.control != "run" or t.hedge_failed:
            return
        status = "waiting_exchange" if isinstance(exc, ExchangeRetryPending) else "waiting_funding"
        if isinstance(exc, AccountSamplePending):
            if t.in_flight or not t.resting and (
                t.acc.in_flight_hedge_qty_base or self._has_executable_unhedged(t)
            ):
                raise ValueError("账户采样失败且原订单或对冲尚未结清，暂停新增抢币") from exc
            # Keep the old baseline for settlement above, then force a fresh
            # account read even if a speculative refresh failed before expiry.
            self.risk.discard_sample(t)
            status = "waiting_account"
            t.set_phase("等待重新采集 V2 账户资料")
        delay = max(t.request.retry_interval_ms, min(30000, 1000 << min(t.data_retries, 5)))
        t.data_retries += 1
        if t.status != status or t.data_retries % 10 == 0:
            logger.info("Market snipe {} {} retry {} in {}ms: {}", t.task_id, status, t.data_retries, delay, exc)
        t.status, t.error = status, str(exc)
        t.next_retry_ts_ms = now_ms() + delay
        self._notify(t)
        self._queue("tasks", t, t.payload())
        try:
            await self._wait(t, delay)
        finally:
            t.next_retry_ts_ms = None

    async def _wait_reconciliation(self, t, exc):
        if t.control != "run" or t.hedge_failed:
            return
        had_burst_fills = (
            callable(getattr(self.risk, "has_unsettled_burst_fills", None))
            and self.risk.has_unsettled_burst_fills(t)
        )
        if not had_burst_fills and not t.pending and not t.acc.in_flight_hedge_qty_base:
            unfilled_fn = getattr(self.risk, "release_unfilled_inflight", None)
            if callable(unfilled_fn):
                await unfilled_fn(t)
            else:
                await self._release_inflight_if_settled(t, positions_changed=False)
        else:
            await self._release_inflight_if_settled(t, positions_changed=had_burst_fills)
        t.status, t.error = "waiting_reconcile", str(exc)
        t.next_retry_ts_ms = now_ms() + t.request.retry_interval_ms
        self._notify(t)
        self._queue("tasks", t, t.payload())
        try:
            await self._wait(t, t.request.retry_interval_ms)
        finally:
            t.next_retry_ts_ms = None

    @staticmethod
    def _unlocked(t):
        """The part of the target that is neither filled nor held by a limit order."""
        return max(ZERO, t.request.target_notional_usdt - t.progress_notional)

    def _fit_target(self, t) -> bool:
        """Aim no higher than what OKX lends this account of the coin. True if the target changed.

        The limit is a number of coins and depends on the VIP level. What lies beyond it can
        never be caught, would count as planned for the leverage of every coin, and would end
        the task with an error once all the rest is held. The target follows the price, up to
        what the owner asked for.
        """
        limit = t.loan_limit
        if (limit is None or t.pending or t.acc.in_flight_hedge_qty_base
                or limit.sold != t.acc.gross_maker_filled_base):
            return False
        old = t.request.target_notional_usdt
        wanted, room = t.wanted_usdt or old, limit.free_usdt * LOAN_USE
        full = room < LEAST_LOAN_USDT
        # As the target counts it: limit orders at their lock price, whatever they sold for.
        caught = t.progress_notional
        if caught + room >= wanted:
            if t.wanted_usdt is None:
                return False
            t.wanted_usdt, t.loan_note, t.loan_full = None, "", False
            self._aim(t, wanted)
            return True
        most = f"OKX 最多借给这个账户 {limit.quota.normalize():,f} {t.ccy}"
        if full and t.spot_notional <= ZERO:
            raise LoanLimitReached(
                f"{most}，已经借了 {limit.used:,.0f}，不能再抢。平掉一部分后可以继续")
        new = caught if full else (caught + room).to_integral_value(ROUND_DOWN)
        t.loan_full = full
        if new == old or not full and t.loan_note and abs(new - old) < old / 100:
            return False
        t.wanted_usdt = wanted
        t.loan_note = f"{most}，目标从 {wanted:,.0f} U 改为 {new:,.0f} U" + ("，已借满" if full else "")
        self._aim(t, new)
        return True

    def _take_caught_as_target(self, t):
        """End a task whose target was cut to the loan limit at whatever the catch came to."""
        caught = t.progress_notional
        if t.wanted_usdt is not None and caught <= t.wanted_usdt and (
                t.loan_full or caught > t.request.target_notional_usdt):
            self._aim(t, caught)

    def _aim(self, t, target):
        target = D(_fmt_plain_decimal(target))
        if target == t.request.target_notional_usdt:
            return
        logger.info("Market snipe {} target {} -> {}: {}", t.task_id,
                    t.request.target_notional_usdt, target, t.loan_note or "within the loan limit")
        t.request = t.request.model_copy(update={"target_notional_usdt": target})
        self._queue("tasks", t, t.payload())
        self._notify(t)

    def _next_budget(self, t):
        remaining = self._unlocked(t)
        if t.limit_mode:  # Split into orders later.
            return min(remaining, t.next_batch)
        return self._batch_limits(t).next_budget(remaining, t.next_batch)

    async def _wait_for_hedge(self, t):
        """Nothing more is sold until the hedge that is held up has been bought."""
        t.status, t.error = "waiting_hedge", t.hedge_late
        self._notify(t)
        while t.hedge_late and t.control == "run":
            t.changed.clear()
            with suppress(TimeoutError):
                await asyncio.wait_for(t.changed.wait(), 0.1)

    async def _wait_for_sales(self, t, reason="", seconds=1):
        """Keep the quota that rests. ``reason`` says why more cannot be locked now."""
        if t.control != "run" or t.hedge_failed:
            return
        changed = t.status != "waiting_sale" or t.error != reason
        t.status, t.error = "waiting_sale", reason
        if changed:
            self._queue("tasks", t, t.payload())
            self._notify(t)
        deadline, request = time.monotonic() + seconds, t.request
        while (t.control == "run" and t.resting and t.request is request
               and time.monotonic() < deadline):
            await self._wait(t, 500)

    def _retry_delay_ms(self, t):
        # A completed task keeps control == "run"; only a live runner sends entries. One that
        # waits for its grade sends none either, unless it still has quota to sell. It does not
        # slow down the others, and checks no more often than if it counted.
        running = sum(
            bool(o.runner and not o.runner.done())
            and (t.status == "waiting_grade" or o.status != "waiting_grade" or bool(o.resting))
            for o in self.tasks.values()
        )
        return retry_delay_ms(t.request.retry_interval_ms, now_ms(), running)

    def _batch_limits(self, t):
        get_limits = getattr(self.risk, "batch_limits", None)
        if get_limits:
            return get_limits(t)
        get_cap = getattr(self.risk, "order_size_cap_usdt", None)
        return BatchLimits(get_cap(t) if callable(get_cap) else None)

    async def _admit_batch(self, t, budget):
        """Size and approve an entry. It counts only for the parameters it started with."""
        request = t.request
        try:
            admission = await self._admit_entry(t, budget)
        except (ValueError, GatewayError) as exc:
            if t.request is request:
                raise
            raise StaleMarketDataError("参数已修改，按新参数重新核算") from exc
        if admission is not None and t.request is not request:
            raise StaleMarketDataError("参数已修改，按新参数重新核算")
        return admission

    async def _admit_entry(self, t, budget):
        admission_started_ns = time.monotonic_ns()
        t.account_read_cancelled = False
        t.book_changed.clear()
        t.timings['book_rest_requests'] = 0
        t.timings['account_sample_ms'] = 0
        t.timings['sample_lock_ms'] = 0
        t.timings['sample_conflicts'] = 0
        t.request_timings = {'rest_requests': 0}
        request_timings.set(t.request_timings)
        wait_entry = getattr(self.risk, "wait_entry", None)
        if wait_entry:
            await wait_entry(t)
        t.timings["sibling_wait_ms"] = (time.monotonic_ns() - admission_started_ns) // 1_000_000
        preparer = getattr(self.risk, "prepare", None)
        try:
            if preparer:
                prepare_started_ns = time.monotonic_ns()
                async with asyncio.timeout(PREPARE_TIMEOUT_SEC):
                    prewarm = getattr(self.risk, 'prepare_retry', None)
                    if prewarm and t.retry_deadline_ns is not None:
                        remaining_ms = max(0, (t.retry_deadline_ns - time.monotonic_ns()) // 1_000_000)
                        await prewarm(t, remaining_ms)
                    await preparer(t)
                t.timings['risk_prepare_ms'] = (time.monotonic_ns() - prepare_started_ns) // 1_000_000
        except TimeoutError as exc:
            if t.account_read_cancelled:
                raise AccountSamplePending("V2 账户资料采集超时，本批尚未发送") from exc
            raise ValueError("V2 账户资料采集超时，本批尚未发送") from exc
        self._require_entry_enabled(t)
        if self._fit_target(t):
            return None
        # Startup, resume and periodic sampling can populate or replace the
        # frame *after* the producer chose a budget. Re-enter sizing before
        # depth, admission or intent creation, keeping the retry deadline.
        if self._next_budget(t) != budget:
            return None
        if t.retry_deadline_ns is not None:
            remaining_ms = max(0, (t.retry_deadline_ns - time.monotonic_ns()) // 1_000_000)
            # Place necessary book reads inside the already-required inventory
            # wait. Stay within the existing 250ms depth reuse window; every
            # normal admission and final send guard still runs after the wait.
            if remaining_ms > 200:
                # Start near the deadline to limit intervening WS changes.
                # Slow reads may delay a send; they never permit an early one.
                await self._wait(t, remaining_ms - 50)
                self._require_entry_enabled(t)
                try:
                    spot, perp = await self._books(t)
                    missing = not t.limit_mode and self._entry_book_gaps(t, budget, spot, perp)
                    if missing:
                        await self._books(t, depth=400, depth_symbols=missing)
                except (GatewayError, ValueError):
                    pass  # Speculative reads never replace post-wait checks.
            # Prepare within the inventory wait without reserving margin or
            # creating an in-flight intent for an order that cannot yet send.
            await self._wait(t, max(0, (t.retry_deadline_ns - time.monotonic_ns() + 999_999) // 1_000_000))
            t.retry_deadline_ns = None
            self._require_entry_enabled(t)
        if t.limit_mode:
            return await self._admit_limits(t, budget, admission_started_ns)
        for _ in range(3):
            t.set_phase("读取双腿盘口并检查深度")
            spot, perp = await self._books(t)
            # Reserve startup account capacity even while liquidity is thin.
            # Physical depth is mandatory below before any order can be sent.
            # The shared risk adapter admits the whole target only once.
            spot_avg = spot.best_bid.price
            try:
                _, spot_avg = self.quote_sell_depth(spot.bids, budget, t.entry_slippage_bps)
            except InsufficientDepth:
                pass
            slip = 1 - t.entry_slippage_bps / D("10000")
            needed = budget / (spot.best_bid.price * slip) * (1 + t.entry_fee_rate)
            # Reserve one additional configured slippage interval for movement
            # during admission. This is a conservative risk/quantity buffer;
            # native market slippage and actual quote budget are unchanged.
            qty = needed / slip
            for meta in (t.spot_meta, t.perp_meta):
                _, minimum = base_qty_to_exchange_size(
                    needed, meta, strict_min_check=False, ref_price=t.ref_price
                )
                if minimum <= ZERO:
                    raise MinimumSizeRemainder("剩余目标低于双腿最小下单粒度，保留真实剩余金额")
            required = (abs(t.acc.confirmed_net_exposure_base) + qty) * t.ref_price
            if needed * t.ref_price < max(t.spot_meta.min_notional, t.perp_meta.min_notional):
                raise MinimumSizeRemainder("剩余目标低于双腿最小委托额，保留真实剩余金额")
            if t.request.max_unhedged_usdt is not None and required > t.request.max_unhedged_usdt:
                if qty * t.ref_price > t.request.max_unhedged_usdt:
                    raise ValueError("下一加码批次超过未对冲敞口上限；不缩量，请调整任务上限或目标")
                t.status = "waiting_hedge"
                await self._wait(t, 100)
                return None
            t.set_phase("检查 V2 风控准入")
            # Native fill audits may refine the previous batch's actual quote
            # amount during awaits. Recompute the tail in the producer; never
            # relax authorize's strict remaining-target bound or send this size.
            if budget > max(ZERO, t.request.target_notional_usdt - t.spot_notional):
                return None
            try:
                risk_started_ns = time.monotonic_ns()
                self._note_premium(t, spot, perp)
                async with asyncio.timeout(20):
                    await self.risk.authorize(t, budget, required, spot_avg, perp.best_ask.price)
                t.timings['risk_admit_ms'] = (time.monotonic_ns() - risk_started_ns) // 1_000_000
            except TimeoutError as exc:
                if t.account_read_cancelled:
                    raise AccountSamplePending("V2 账户资料采集超时，本批尚未发送") from exc
                raise ValueError("V2 风控计算超时，本批尚未发送") from exc
            self._require_entry_enabled(t)
            # Every admission await may outlive a book, including a re-admission.
            # Never hand an older book to the final synchronous freshness guard.
            t.set_phase("风控通过，刷新下单盘口")
            spot, perp, _ = await self._liquid_books(t, budget=budget)
            fresh_qty = budget / (spot.best_bid.price * slip) * (1 + t.entry_fee_rate)
            fresh_required = (abs(t.acc.confirmed_net_exposure_base) + fresh_qty) * t.ref_price
            if fresh_qty > qty or fresh_required > required:
                continue
            validator = getattr(self.risk, "validate_entry", None)
            if validator:
                validator(t, spot, perp)
            self._require_entry_enabled(t)
            t.timings['admission_ms'] = (time.monotonic_ns() - admission_started_ns) // 1_000_000
            return qty, spot.best_bid.price
        raise StaleMarketDataError("连续盘口变化超出本批已批准数量，尚未发送订单，按最新盘口重新核算")

    @staticmethod
    def _note_premium(t, spot, perp):
        """The gap the grade is based on. An own sale does not change it at once."""
        now = time.monotonic()
        if t.sold_at >= t.premium_at and now - t.premium_at < OWN_SALE_SEC:
            return
        if (sold := spot.mid_price) and (bought := perp.mid_price):
            t.premium_bps, t.premium_at = (bought / sold - 1) * 10000, now

    def _known_books(self, t):
        """The newest books already here, for limit orders only. None if there are none."""
        books = []
        for symbol, kind in (
            (t.spot_symbol, InstrumentType.MARGIN), (t.perp_symbol, InstrumentType.PERP)
        ):
            known = [
                t.gw.get_cached_orderbook(symbol, kind, max_age_ms=LIMIT_BOOK_AGE_MS),
                t.deep_books.get((symbol, kind)),
            ]
            known = [b for b in known if b and 0 <= now_ms() - b.ts_ms <= LIMIT_BOOK_AGE_MS]
            if not known:
                return None
            books.append(max(known, key=lambda b: b.ts_ms))
        spot, perp = books
        if not spot.best_bid or not perp.best_ask:
            return None
        t.ref_price = max(spot.best_bid.price, perp.best_ask.price)
        return spot, perp

    async def _admit_limits(self, t, budget, admission_started_ns):
        """Size limit sales in coins at their own price. They need no depth to be accepted."""
        t.set_phase("按当前盘口计算限价和币数")
        spot, perp = self._known_books(t) or await self._books(t)
        price = self.chaser.entry_price(t, spot, perp)
        smallest = max(MIN_LOCK_USDT, t.spot_meta.min_notional, t.perp_meta.min_notional)
        cap = self._batch_limits(t).cap
        amounts = [min(budget, cap or budget)]
        if t.misses < LADDER_MISSES:
            amounts = ladder(budget, smallest, cap)
        rungs, left = [], sum(amounts)
        for number, amount in enumerate(amounts, 1):
            # The last order also takes what rounding left over.
            wanted = min(left, cap or budget) if number == len(amounts) else amount
            _, qty = base_qty_to_exchange_size(
                wanted / price, t.spot_meta, strict_min_check=False, ref_price=price)
            left -= qty * price
            _, hedge = base_qty_to_exchange_size(
                qty, t.perp_meta, strict_min_check=False, ref_price=price)
            if min(qty, hedge) > ZERO and qty * price >= max(
                t.spot_meta.min_notional, t.perp_meta.min_notional
            ):
                rungs.append((qty, amount))
        if not rungs:
            raise MinimumSizeRemainder("剩余目标低于双腿最小下单粒度，保留真实剩余金额")
        # Everything that rests could be bought at the same moment, before its hedge.
        held = abs(t.acc.confirmed_net_exposure_base) + sum((o.unfilled for o in t.resting), ZERO)
        if t.opening_notional:
            held += t.first_order.unfilled
        required = (held + sum(qty for qty, _ in rungs)) * max(price, t.ref_price)
        cap = t.request.max_unhedged_usdt
        if cap is not None and required > cap:
            room = (cap / max(price, t.ref_price) - held) * price
            room = room.to_integral_value(rounding=ROUND_DOWN)
            if MIN_LOCK_USDT <= room < budget:
                raise BatchCapacityReduced("未对冲敞口上限只容得下较小的限价单", budget=room)
            raise ValueError("限价单已达到任务的未对冲敞口上限")
        t.set_phase("检查 V2 风控准入")
        started_ns = time.monotonic_ns()
        try:
            self._note_premium(t, spot, perp)
            async with asyncio.timeout(20):
                await self.risk.authorize(
                    t, sum(amount for _, amount in rungs), required, price, perp.best_ask.price,
                    max(amount for _, amount in rungs),
                )
        except TimeoutError as exc:
            if t.account_read_cancelled:
                raise AccountSamplePending("V2 账户资料采集超时，本批尚未发送") from exc
            raise ValueError("V2 风控计算超时，本批尚未发送") from exc
        t.timings['risk_admit_ms'] = (time.monotonic_ns() - started_ns) // 1_000_000
        self._require_entry_enabled(t)
        spot, perp = self._known_books(t) or await self._books(t)
        latest = self.chaser.entry_price(t, spot, perp)
        if latest > price * D("1.01"):
            raise StaleMarketDataError("准入期间价格上涨超过 1%，尚未发送订单，按最新盘口重新核算")
        t.timings['admission_ms'] = (time.monotonic_ns() - admission_started_ns) // 1_000_000
        return rungs, latest

    @staticmethod
    def _quote_rounding_tolerance(t):
        # quote_ccy market sells can cross the quote target by one BASE lot.
        # Preserve the actual amount; this bound never enlarges an order budget.
        t._ensure_order_indexes()
        while t._entry_price_heap and t._entry_prices.get(t._entry_price_heap[0][1]) != -t._entry_price_heap[0][0]:
            heapq.heappop(t._entry_price_heap)
        execution_price = -t._entry_price_heap[0][0] if t._entry_price_heap else t.ref_price
        return max(D("0.00000001"), t.spot_meta.lot_size * max(t.ref_price, execution_price))

    @staticmethod
    def _complete_with_dust(t):
        t.status, t.control, t.error = "completed", "stop", ""
        t.completed_with_dust = True
        t.keep_running, t.trouble_ts_ms = False, None
        remaining = max(ZERO, t.request.target_notional_usdt - t.spot_notional)
        t.completion_note = (
            f"已按最小交易粒度正常完成；真实剩余目标 {remaining} USDT，"
            f"交易尾差 {t.acc.confirmed_net_exposure_base} {t.ccy}，保留原数值"
        )
        if t.progress_notional != t.spot_notional:
            t.completion_note = (
                f"锁定的币数已全部卖出并对冲，实际成交 {t.spot_notional:.2f} USDT；"
                f"与目标的差额来自挂单期间的价格变化，交易尾差 {t.acc.confirmed_net_exposure_base} {t.ccy}"
            )

    async def _dust_remainder(self, t):
        if (
            t.spot_notional <= ZERO
            or t.pending
            or t.hedge_failed
            or t.acc.in_flight_hedge_qty_base
            or any(
                not o.rejected
                and (not o.audited or not o.state or o.state.status != OrderStatus.FILLED
                     # Another hedge has bought what one that ended early did not.
                     and not ((o.limit or o.request.side == OrderSide.BUY)
                              and o.state.status.is_terminal))
                for o in t.orders.values()
            )
        ):
            return False
        spot, _ = await self._books(t)
        remaining = self._unlocked(t)
        if remaining > ZERO:
            needed = (
                remaining
                / (spot.best_bid.price * (1 - t.entry_slippage_bps / D("10000")))
                * (1 + t.entry_fee_rate)
            )
            minimum = max(t.spot_meta.min_notional, t.perp_meta.min_notional)
            executable_entry = needed * t.ref_price >= minimum and all(
                base_qty_to_exchange_size(
                    needed, meta, strict_min_check=False, ref_price=t.ref_price
                )[1]
                > ZERO
                for meta in (t.spot_meta, t.perp_meta)
            )
            if executable_entry:
                return False
        _, executable_hedge = base_qty_to_exchange_size(
            abs(t.acc.confirmed_net_exposure_base),
            t.perp_meta,
            strict_min_check=False,
            ref_price=t.ref_price,
        )
        return executable_hedge <= ZERO

    async def _run(self, t):
        # Task-local: the hedger and the account sample created below inherit it.
        priority_reads.set(True)
        hedger = chaser = None
        dust_candidate, tail_batch = False, False
        control_version = t.control_version
        final, failure = False, None  # Final: going on by itself would not help.
        aim = None  # The target that was reached, but for a small rest.
        t.run_started = time.monotonic()
        try:
            t.patrol_history.clear()
            t.data_retries = 0
            t.frame_retries = 0
            t.depth_retry_until_ns = 0
            t.limit_mode, t.limit_held = False, False
            t.limit_run = t.first_order = t.opening_job = None
            t.misses, t.gliding = 0, True
            t.hedge_late, t.hedge_tries = "", 0
            t.loan_limit, t.loan_full = None, False
            if t.request.limit_follow:
                t.next_batch = INITIAL_BATCH
            acquire = getattr(self.risk, "acquire_task", None)
            if acquire:
                acquire(t)
            await self._prepare(t)
            if not t.ref_price and t.acc.gross_maker_filled_base:
                # No book was read since the restart. The own price says enough to size a hedge.
                t.ref_price = t.spot_notional / t.acc.gross_maker_filled_base
            # An interrupted run can have left a sale without its hedge. Buy that first, unless
            # somebody has levelled it by hand.
            await self.find_outside_hedge(t)
            if t.acc.confirmed_net_exposure_base < ZERO and self._has_executable_unhedged(t):
                self._delay_hedge(t, "上次中断时没补上")
            hedger = asyncio.create_task(self._hedger(t), name="market-hedge-" + t.task_id)
            t.hedge_ready.set()
            if t.request.limit_follow:
                chaser = asyncio.create_task(self.chaser.run(t), name="market-chase-" + t.task_id)
            while t.control == "run":
                self._log_depth_wait(t)
                if t.opening_job is not None and t.opening_job.done():
                    await self._finish_opening(t)
                if t.hedge_late:
                    await self._wait_for_hedge(t)
                    continue
                if t.limit_mode and not t.resting and await self._settle_sales(t):
                    continue
                remaining = self._unlocked(t)
                if t.resting and remaining < MIN_LOCK_USDT:
                    await self._wait_for_sales(t)
                    continue
                if remaining <= ZERO:
                    break
                budget = self._next_budget(t)
                tail_batch = budget == remaining
                t.current_batch = budget
                try:
                    self._require_not_levelling(t)
                    admission = await self._admit_batch(t, budget)
                except BatchCapacityReduced as exc:
                    # Strictly smaller each time, and it passes full admission again.
                    # With under 500 U of room this repeats on every probe.
                    logger.log(
                        "INFO" if budget > INITIAL_BATCH else "DEBUG",
                        "Market snipe {} batch {} -> {}: {}", t.task_id, budget, exc.budget, exc,
                    )
                    t.next_batch = exc.budget
                    continue
                except (AccountSamplePending, FundingRefreshPending, ExchangeRetryPending) as exc:
                    await self._wait_for_data(t, exc)
                    continue
                except AccountFrameInvalidated as exc:
                    await self._refresh_before_entry(t, exc)
                    continue
                except ReconciliationPendingError as exc:
                    await self._wait_reconciliation(t, exc)
                    continue
                except (UnfavorableBasisWait, UnfavorableYieldWait, LowGradeWait) as exc:
                    if isinstance(exc, UnfavorableYieldWait):
                        t.chase_stop = str(exc)  # Quota at a loss is not worth holding.
                    await self._wait_basis(t, exc)
                    continue
                except (InsufficientDepth, StaleMarketDataError) as exc:
                    if self._is_sibling_sampling_wait(exc):
                        await self._wait_sampling(t)
                    else:
                        await self._wait_depth(t, exc)
                    continue
                except ValueError as exc:
                    if not t.resting:
                        if self._just_caught(t):
                            # Refused under the sample from before the catch. A new one decides.
                            t.caught_at = 0.0
                            await self._judge_anew(t)
                            continue
                        if isinstance(exc, MarginRoomWait):
                            # Others judge their room by what this task no longer needs.
                            await self._judge_anew(t)
                            await self._wait_basis(t, exc)
                            continue
                        if self._fit_target(t):  # Refused under a sample from after the last fit.
                            continue
                        raise
                    # No room for more, or too small a rest. That is no reason to
                    # give back the quota already held.
                    await self._wait_for_sales(t, f"暂时不再加锁额度：{exc}", LOCK_RETRY_SEC)
                    continue
                if admission is None:
                    continue
                size, reference_price = admission
                t.status, t.error = "running", ""
                t.attempts += 1
                previous_wire = t.last_wire_ns
                started = now_ms()
                try:
                    if t.limit_mode:
                        await self._submit_limits(t, size, reference_price)
                    else:
                        result = await self._submit(
                            t, spot=True, qty=size, budget=budget, reference_price=reference_price
                        )
                except UnfavorableBasisWait as exc:
                    t.attempts = max(0, t.attempts - 1)
                    t.last_capture_ms = now_ms() - started
                    await self._wait_basis(t, exc)
                    continue
                except (InsufficientDepth, StaleMarketDataError) as exc:
                    t.attempts = max(0, t.attempts - 1)
                    t.last_capture_ms = now_ms() - started
                    if self._is_sibling_sampling_wait(exc):
                        await self._wait_sampling(t)
                    else:
                        await self._wait_depth(t, exc)
                    continue
                except GatewayError as exc:
                    if isinstance(exc, (FundingRefreshPending, ExchangeRetryPending)):
                        if exc.outcome_unknown or t.last_wire_ns != previous_wire:
                            raise
                        t.attempts = max(0, t.attempts - 1)
                        await self._wait_for_data(t, exc)
                        continue
                    if exc.code in _UNSENT_LOCAL_ABORT_CODES and not exc.outcome_unknown:
                        t.attempts = max(0, t.attempts - 1)
                    t.last_capture_ms = now_ms() - started
                    if isinstance(exc, AccountFrameInvalidated):
                        if exc.outcome_unknown or t.last_wire_ns != previous_wire:
                            raise
                        await self._refresh_before_entry(t, exc)
                        continue
                    if exc.code == "LOCAL_BASIS_WAIT" and not exc.outcome_unknown:
                        await self._wait_basis(t, exc)
                        continue
                    if exc.code == "LOCAL_RECONCILIATION_WAIT" and not exc.outcome_unknown:
                        await self._wait_reconciliation(t, exc)
                        continue
                    if exc.code == "LOCAL_DEPTH_WAIT" and not exc.outcome_unknown:
                        if self._is_sibling_sampling_wait(exc):
                            await self._wait_sampling(t)
                        else:
                            await self._wait_depth(t, exc)
                        continue
                    if isinstance(exc, (RateLimitError, NetworkTransientError)) and _not_executed(exc):
                        # Rejected by the rate limit, or never sent at all. An
                        # ambiguous reply is outcome_unknown and still freezes.
                        if t.last_wire_ns == previous_wire:
                            t.attempts = max(0, t.attempts - 1)
                        await self._wait_for_data(t, ExchangeRetryPending(
                            f"下单接口暂不可用（{type(exc).__name__}），本笔未成交"
                        ))
                        continue
                    if inventory_exhausted(exc):
                        t.last_inventory_wire_ns = t.last_wire_ns
                        t.last_spot_terminal_ns = None
                        if t.limit_mode:
                            # Taken in turn, the orders have found what there was. Look
                            # again soon: quota is often released in several pieces.
                            await self._wait_after_ladder(t, exc)
                            continue
                        if budget > INITIAL_BATCH:
                            # The pool may still hold less than this batch. Try
                            # half at once, on the same frame and reservation.
                            t.next_batch = max(
                                INITIAL_BATCH, (budget / 2).to_integral_value(rounding=ROUND_DOWN)
                            )
                            t.stepping_down = True
                            continue
                        t.next_batch, t.stepping_down = INITIAL_BATCH, False
                        await self._settle_and_release_before_wait(t)
                        if t.control != "run" or t.hedge_failed:
                            break
                        t.status, t.error = "waiting_inventory", str(exc)
                        t.retry_deadline_ns = (t.last_wire_ns or time.monotonic_ns()) + self._retry_delay_ms(t) * 1_000_000
                        t.next_retry_ts_ms = now_ms() + max(0, (t.retry_deadline_ns - time.monotonic_ns()) // 1_000_000)
                        self._queue("tasks", t, t.payload())
                        continue
                    if t.resting and not exc.outcome_unknown:
                        await self._wait_for_sales(t, f"暂时不再加锁额度：{exc}", LOCK_RETRY_SEC)
                        continue
                    await self._settle_and_release_before_wait(t)
                    raise
                t.last_capture_ms = now_ms() - started
                if t.limit_mode:
                    # All accepted: the quota is held.
                    t.next_batch = max(INITIAL_BATCH, self._unlocked(t))
                    self._queue("tasks", t, t.payload())
                    self._notify(t)
                    continue
                if t.request.limit_follow and t.first_order is not None:
                    # There is quota. Hold the rest of it with limit orders at once.
                    if t.opening_job is None:
                        self._require_full_fill(result)
                    t.limit_mode, t.stepping_down, t.misses = True, False, 0
                    t.caught_at, t.pool_empty = time.monotonic(), False
                    t.next_batch = max(INITIAL_BATCH, self._unlocked(t))
                    continue
                self._require_full_fill(result)
                if t.progress_notional > t.request.target_notional_usdt + self._quote_rounding_tolerance(t):
                    raise TargetExceeded("实际成交名义本金超出目标，停止新增订单并保留成交证据")
                # Double the executed slice, consistent with restart recovery.
                # After a larger size was refused, less than this slice is left:
                # keep halving, and grow again only from the smallest size.
                t.stepping_down = t.stepping_down and budget > INITIAL_BATCH
                t.next_batch = (
                    max(INITIAL_BATCH, (budget / 2).to_integral_value(rounding=ROUND_DOWN))
                    if t.stepping_down
                    else budget * 2
                )
                self._queue("tasks", t, t.payload())
                self._notify(t)
            aim = t.request.target_notional_usdt
            await self.chaser.cancel(t)
            await self._finish_opening(t)
            await self._audit.join()
            await self._drain(t)
            await self._audit.join()
            await self._drain(t)
            # Native fills can replace an earlier average-price watermark while
            # draining. Recheck the real amount before choosing a final status.
            self._take_caught_as_target(t)
            aim = t.request.target_notional_usdt
            if t.progress_notional > t.request.target_notional_usdt + self._quote_rounding_tolerance(t):
                raise TargetExceeded("实际成交名义本金超出目标，停止新增订单并保留成交证据")
            if t.control == "stop":
                t.status = "stopped"
            elif t.control == "pause":
                if t.status not in {"error", "reconciling"}:
                    t.status = "paused"
            elif t.hedged_notional >= t.request.target_notional_usdt:
                t.status = "completed"
            else:
                t.status, t.error = "paused", "目标已下满，但尾差未完全配对，未计入已完成金额"
                dust_candidate, final = self._unlocked(t) <= ZERO, True
        except Exception as exc:
            final, failure = needs_owner(exc) or isinstance(exc, MinimumSizeRemainder), exc
            aim = t.request.target_notional_usdt if isinstance(exc, MinimumSizeRemainder) else None
            dust_candidate = (
                isinstance(exc, MinimumSizeRemainder) and tail_batch and t.control == "run"
            )
            logger.warning(
                "Market snipe {} paused at {}: {}", t.task_id, t.preparation_stage, str(exc)
            )
            if t.control != "stop":
                t.control = "pause"
            await self.chaser.cancel(t)
            with suppress(Exception):  # The task already stops, for the reason above.
                await self._finish_opening(t)
            if t.status != "error":
                t.status = (
                    "reconciling" if t.pending else ("stopped" if t.control == "stop" else "paused")
                )
                t.error = str(exc)
            if hedger:
                await self._audit.join()
                await self._drain(t)
            if t.status == "reconciling" and not t.pending and not t.hedge_failed:
                t.status = "paused"
        finally:
            jobs = [job for job in (hedger, chaser, t.opening_job) if job]
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
            self._log_depth_wait(t, over=True)
            self.chaser.report(t)
            await self._audit.join()
            reason = t.error  # The settlement below can fail as a consequence of it.
            try:
                dust_ok = (
                    dust_candidate
                    and t.status == "paused"
                    and t.control_version == control_version
                    and await self._dust_remainder(t)
                )
                await self._finish(t)
                if dust_ok and t.status == "paused" and t.control_version == control_version:
                    self._complete_with_dust(t)
            except Exception as exc:
                t.status, t.error = "reconciling", f"订单或仓位对账未通过，保留预占：{exc}"
                failure = None
            await self._audit.join()
            if t.status == "completed":
                t.keep_running, t.trouble_ts_ms = False, None
            elif t.keep_running and not self._closing:
                raised = aim is not None and t.request.target_notional_usdt > aim
                if t.halted or final and not raised:
                    self.halt(t, reason)
                else:
                    self.keeper.interrupted(t, failure)
            await self.store.put("tasks", t.task_id, t.payload())
            self._notify(t)
            if (t.status == 'paused' and t.error and t.control_version == control_version
                    and not t.keep_running and not self._closing):
                await self._queue_control_alert(t, 'auto_paused')
            if self.alert and t.status in {"completed", "error", "reconciling"}:
                basis_line = (
                    f"\n{format_locked_entry_basis_line(t.compute_locked_entry_basis())}"
                    if t.status == "completed"
                    else ""
                )
                await self._send_alert(
                    t,
                    t.status,
                    f"{t.ccy}: {t.status}\n配对金额 {t.hedged_notional} / {t.request.target_notional_usdt} USDT"
                    f"\n现货成交 {t.acc.gross_maker_filled_base}，永续对冲 {t.acc.gross_taker_filled_base}"
                    f"\n未对冲 {t.acc.confirmed_net_exposure_base} {t.ccy}"
                    f"\n已核实入账借币利息 {t.reconciled_interest_base} {t.ccy}"
                    f"{basis_line}"
                    f"\n{t.completion_note or t.error}",
                )

    async def _send_alert(self, t, event, detail):
        try:
            await self.alert(
                "market_snipe_" + event, f"循环抢币 {t.ccy} · {t.task_id} · {event}", detail
            )
        except Exception as exc:
            t.error += f"；Telegram 通知失败：{exc}"
            await self.store.put("tasks", t.task_id, t.payload())
            self._notify(t)

    async def _drain(self, t):
        t.hedge_ready.set()
        deadline = now_ms() + self.confirmation_timeout_ms
        # A hedge that is only held up gets all the time it needs. But a service that stops
        # does not wait for it: the keeper goes on with it after the start.
        while not (t.hedge_failed or t.hedge_doubt) and (
                now_ms() < deadline or t.hedge_late and not self._closing):
            need = max(ZERO, -t.acc.projected_unhedged_signed_base)
            _, qty = base_qty_to_exchange_size(
                need, t.perp_meta, strict_min_check=False, ref_price=t.ref_price
            )
            # Nobody asks for a lost order here. The sooner this run ends, the sooner the
            # keeper does, and a filled one gets its hedge.
            if qty <= ZERO and all(o.lost for o in t.in_flight):
                self._hedge_caught_up(t)
                break
            t.changed.clear()
            with suppress(TimeoutError):
                await asyncio.wait_for(t.changed.wait(), timeout=0.1)

    async def shutdown(self):
        self._closing = True
        await self.keeper.stop()
        for t in self.tasks.values():
            if t.runner and not t.runner.done() and t.control == 'run':
                t.control = "pause"
                t.changed.set()
                await self._queue_control_alert(t, 'service_paused')
        jobs = [t.runner for t in self.tasks.values() if t.runner and not t.runner.done()]
        if jobs:
            _, pending = await asyncio.wait(jobs, timeout=15)
            for job in pending:
                job.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        if self._pending_posts:
            _, pending = await asyncio.wait(self._pending_posts, timeout=15)
            for post in pending:
                post.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        await self._audit.join()
        if self._progress_worker:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._progress_idle.wait(), timeout=5)
            self._progress_worker.cancel()
            await asyncio.gather(self._progress_worker, return_exceptions=True)
        if self._writer:
            self._writer.cancel()
            await asyncio.gather(self._writer, return_exceptions=True)
        for gw in {id(t.gw): t.gw for t in self.tasks.values() if t.gw is not None}.values():
            gw.event_bus.unsubscribe(OrderState, self._on_order)
            gw.event_bus.unsubscribe(FillEvent, self._on_fill)
            gw.event_bus.unsubscribe(OrderBookSnapshot, self._on_book)
        self._subscribed.clear()
        if isinstance(self.store, MarketSnipeStore):
            await asyncio.to_thread(self.store.close_writer)
