"""V2 dynamic per-batch in-flight risk admission and tier-aware leverage fitting.

Waiting tasks (`waiting_inventory` / `waiting_depth`) hold a coin mutex without
freezing global account margin. Each live batch claims only its in-flight
marginal IMR/MMR/fees under the global admission lock and releases it once the
batch's spot and perp legs settle.
"""

import asyncio
import time
from contextlib import suppress
from decimal import ROUND_DOWN, Decimal
from typing import Any

from loguru import logger

from funding_arb.core.enums import ArbDirection, InstrumentType, LegType
from funding_arb.core.exceptions import (
    AccountFrameInvalidated,
    AccountSamplePending,
    BatchCapacityReduced,
    FundingRefreshPending,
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
from funding_arb.core.precision import base_qty_to_exchange_size, truncate_to_step
from funding_arb.core.release_window import sample_before_peak
from funding_arb.core.snipe_batches import LEAST_LOAN_USDT, BatchLimits, LoanLimit
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.http_client import request_timings
from funding_arb.gateways.okx.interest import cross_interest_since
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.entry_grade import REFUSED_GRADES, PastMarket, grade_catch
from funding_arb.risk.ledger import AdmissionDenied, ReleasedFrame, sample_predates_release
from funding_arb.risk.leverage_engine import (
    apply_portfolio_leverage_plan,
    plan_portfolio_leverage,
)
from funding_arb.risk.okx_v2 import public_snipe_limits, read_frame
from funding_arb.risk.usual_borrow import UsualBorrow
from funding_arb.risk.v2 import CloseActivity, Evaluator, with_inflight_reservations

D = Decimal
ZERO = D("0")
IDLE_REFRESH_MS = 15000
FRAME_PRE_SEND_HEADROOM_MS = 2500
# An idle sample is renewed in the background from this age on, long before the
# limits above, so probes never wait and a burst starts with most of its 20 s left.
BACKGROUND_REFRESH_MS = 8000
# The 20 s limit counts from the oldest exchange timestamp in the sample, which can be
# seconds before it was collected. Renew by that age too, 7 s before it is too old.
BACKGROUND_DATA_AGE_MS = 10500
# A price OKX itself updates rarely stays old however often it is read.
BACKGROUND_MIN_SPACING_MS = 3000
BACKGROUND_READ_TIMEOUT_SEC = 15
BACKGROUND_RETRY_MS = 1000
# Quote budgets become base quantities at the fill price, not the sampled one.
CAPACITY_USE = D("0.99")
BLOCKED_GRACE_SEC = 10
# The account may show the last fill a moment after the order is done.
LOOK_AGAIN_SEC = 1
# What a close by hand may leave behind. The patrol does not mind it either.
TRIFLE_USDT = D("5")
MIN_REDUCED_BATCH = D("100")
# What must fit above the margin floor, by the tiers of this coin. Less is not opened at all.
MIN_ENTRY_USDT = D("1000")
# The lowest value a task accepts as its minimum net rate. It switches off that check, and the
# grade of a task of the automatic loop: the owner wants the coin whatever it pays.
NO_YIELD_FLOOR = D("-1000")
_CAPACITY_LABELS = {
    "tier_cap": "账户可借币额度或仓位档位",
    "mm_floor": "保证金率底线",
    "imr_cap": "保证金占用上限",
    "available": "可用保证金",
    "single_batch_liquidation": "单批冲击保护",
}


def _margin_room(ccy, policy, room, least):
    floor = f"{policy.post_open * 100:.0f}%"
    return (f"按 {ccy} 现在的仓位和档位，到 MM {floor} 只放得下约 {room:.0f} U，"
            f"不到 {least:.0f} U 不发，MM 回升后自动继续")


def _resting(t):
    """Limit orders that hold loan quota and may sell for many minutes."""
    return getattr(t, "resting", ())


def _in_flight(t):
    """Orders whose result is due within moments. Only these can hold up a sample."""
    return t.in_flight if _resting(t) else t.pending


def _follows(t):
    """It takes quota with limit orders, and its hedged fills count as ordinary positions.

    A sample may be renewed between them. The reservation covers all of them until
    `settle_sales` or `release_inflight`, because samples of other tasks may lack some.
    """
    return getattr(t, "limit_mode", False) or bool(_resting(t))


def _graded(t):
    """Tasks of the automatic loop. What the owner starts by hand is borrowed at any grade."""
    return t.request.refuse_low_grades and t.request.min_net_apr_pct > NO_YIELD_FLOOR


def _filled(t):
    return t.acc.gross_maker_filled_base, t.acc.gross_taker_filled_base


def _start_from(t, held_spot, held_perp, read_at):
    """The account as it is now is the new base of this task. Interest counts from here on."""
    t.baseline_spot = held_spot - t.acc._maker_signed_base
    t.baseline_perp = held_perp - t.acc._taker_signed_base
    t.baseline_ts_ms, t.reconciled_interest_base = read_at, ZERO
    t.account_rest = None


def _exposed(t):
    """Whether something sold still lacks a hedge that is large enough to be ordered."""
    residual = abs(t.acc.confirmed_net_exposure_base)
    if t.perp_meta is None or residual <= ZERO:
        return False
    _, executable = base_qty_to_exchange_size(
        residual, t.perp_meta, strict_min_check=False,
        ref_price=t.ref_price if t.ref_price > ZERO else None,
    )
    return executable > ZERO


class _BatchRefused(Exception):
    """No smaller batch fits either. ``explain`` builds the slow full report."""

    def __init__(self, reason, explain, describe, margin_room=""):
        super().__init__(reason)
        self.reason, self.explain, self.describe = reason, explain, describe
        self.margin_room = margin_room  # the whole explanation if only the floor is in the way


class LeverageFitDenied(AdmissionDenied):
    """No leverage carries the whole remaining target. Nothing was changed."""


class OwnerDenied(NeedsOwner, AdmissionDenied):
    """Refused for a reason that only the owner can change."""


class PreparationBlocked(ReconciliationPendingError, AdmissionDenied):
    """Deny leverage changes now, but let the entry loop wait for reconciliation."""


def _fmt_plain_decimal(val: Decimal) -> str:
    """Format Decimal without scientific notation while keeping zero as '0'."""
    if val == ZERO:
        return "0"
    return format(val.normalize(), "f")


def _batch_limits(step_usd, minimum_usd, cap_usd, usd):
    if cap_usd is None:
        return BatchLimits()
    if cap_usd <= ZERO or usd <= ZERO:
        raise AdmissionDenied("交易所单笔交易限额或汇率无效")
    step = (step_usd or ZERO) / usd
    cap = cap_usd / usd
    if step > ZERO:
        cap = min(cap, truncate_to_step(cap, step))
        if cap <= ZERO:
            raise AdmissionDenied("交易所单笔限额低于双腿最小下单步长，未发送订单")
    return BatchLimits(cap, step, minimum_usd / usd)


async def preview_batch_limits(gateway, ccy):
    return _batch_limits(*await public_snipe_limits(gateway, ccy))


class MarketSnipeRisk:
    def __init__(
        self,
        *,
        gate,
        reservations,
        risk_config_provider,
        blocked_provider=None,
        close_provider=None,
        pending_targets_provider=None,
    ):
        self.gate = gate
        self.ledger = gate.v2_risk_ledger
        self.reservations = reservations
        self.risk_config_provider = risk_config_provider
        self.blocked_provider = blocked_provider
        self.close_provider = close_provider
        self.adjusting_symbols: set[str] = set()
        self.usual_borrow = UsualBorrow()
        self.past_market = PastMarket()
        self.pending_targets_provider = pending_targets_provider
        self._frames = {}
        self._invalidated: set[str] = set()
        self._approvals = {}
        self._fitted_tasks: set[str] = set()
        self._admission_lock = asyncio.Lock()
        self._sample_lock = asyncio.Lock()
        self._sampling_owner = None
        self._account_generation = 0
        self._adjusting_leverage = False
        # At most one speculative read at a time, for whichever idle task is due.
        self._read_ahead_job: asyncio.Task | None = None
        self._read_ahead_owner = None
        self._read_ahead_versions = None
        self._read_ahead_not_before: dict[str, int] = {}
        self._fresh = {}
        self._tasks = {}
        # Limit follow-up: the filled amount when the current reservation began, and
        # since when another part of the system has been waiting for a reconciliation.
        self._claimed_from: dict[str, Decimal] = {}
        # What was sold and hedged when the current sample was read.
        self._sampled_fills: dict[str, tuple[Decimal, Decimal]] = {}
        self._blocked_since: dict[str, float] = {}
        # When a close in trouble was last seen. Samples from before that do not count.
        self._trouble_ts = 0

    def _cfg(self):
        return self.risk_config_provider()

    def check_start(self, t):
        if t.ccy in self._closes().symbols:
            raise AdmissionDenied(f"{t.ccy} 正在平仓，不能同时抢同一币种")

    def lowest_entry_price(self, perp_price: Decimal) -> Decimal:
        """The spot price at the global limit for an adverse basis."""
        return perp_price / (1 + self._cfg().basis_alert_adverse_pct / D("100"))

    def margin_floor(self) -> Decimal:
        return self.ledger.snapshot()["policy"].post_open

    def resting_refusal(self, t) -> str:
        """Why resting orders must be cancelled now, although each was admitted before."""
        cfg = self._cfg()
        if cfg.pause_new_tasks or cfg.reduce_only_mode:
            return "全局已暂停开仓或处于仅减仓模式"
        closes = self._closes()
        if t.ccy in closes.symbols:
            return "该币种正在平仓"
        if not closes.blocked and not (self.blocked_provider and self.blocked_provider(t.task_id)):
            self._blocked_since.pop(t.task_id, None)
            return ""
        # Usually settled within a second or two. The quota would be gone for good.
        since = self._blocked_since.setdefault(t.task_id, time.monotonic())
        return "其他订单或敞口迟迟未核对完成" if time.monotonic() - since > BLOCKED_GRACE_SEC else ""

    def _closes(self) -> CloseActivity:
        closes = self.close_provider() if self.close_provider else CloseActivity()
        if closes.blocked:
            self._trouble_ts = now_ms()
        return closes

    def _check_close(self, t) -> CloseActivity:
        """Refuse entries while this coin is being closed or another close is in trouble.

        Ordinary progress of other closes does not matter. They only reduce debt and
        positions, so a sample from before their last fills errs on the safe side. What
        their open orders may hold back is taken off the margin at every admission.
        """
        closes = self._closes()
        if t.ccy in closes.symbols:
            raise PreparationBlocked(f"{t.ccy} 正在平仓，等待完成后自动继续")
        if closes.blocked:
            raise PreparationBlocked("有币种平仓的订单或敞口还没核对清楚，处理完后自动继续")
        return closes

    def _pending_target_base_by_ccy(
        self, frame, *, excluding_task_id: str | None = None
    ) -> dict[str, Decimal]:
        out: dict[str, Decimal] = {}
        if callable(self.pending_targets_provider):
            try:
                provided = self.pending_targets_provider(frame) or {}
                for k, v in provided.items():
                    sym = str(k).strip().upper()
                    val = max(ZERO, D(str(v)))
                    if val > ZERO:
                        out[sym] = max(out.get(sym, ZERO), val)
            except Exception:
                pass
        px_by_sym = {c.symbol.upper(): c.px for c in frame.coins}
        for other in self._tasks.values():
            if other.task_id == excluding_task_id:
                continue
            if getattr(other, "status", "") in {"completed", "stopped"}:
                continue
            rem_u = max(ZERO, other.request.target_notional_usdt - other.spot_notional)
            px = px_by_sym.get(other.ccy.upper(), ZERO)
            if rem_u > ZERO and px > ZERO:
                rem_base = rem_u / px
                out[other.ccy.upper()] = max(out.get(other.ccy.upper(), ZERO), rem_base)
        return out

    def batch_limits(self, t) -> BatchLimits:
        cached = self._frames.get(t.task_id)
        return self._frame_limits(*cached[:2]) if cached else BatchLimits()

    def order_size_cap_usdt(self, t) -> Decimal | None:
        return self.batch_limits(t).cap

    @staticmethod
    def _frame_limits(f, usd):
        return _batch_limits(f.step_usd, getattr(f, "minimum_usd", ZERO), f.order_size_cap_usd, usd)

    @classmethod
    def _frame_order_cap(cls, f, usd):
        return cls._frame_limits(f, usd).cap

    def _invalidate_frames(self, owner):
        self._account_generation += 1
        # A missing frame alone is not evidence of a concurrent settlement.
        self._invalidated.update(key for key in self._frames if key != owner)
        self._frames.clear()

    def acquire_task(self, t):
        self._invalidated.discard(t.task_id)
        if self.ledger is None:
            raise OwnerDenied("未接入 V2 风控账本，禁止市价循环抢币")
        # Acquire before recovery or hedger startup, not merely before entries:
        # two recovering processes must not hedge the same persisted fills.
        self.ledger.lock_executor(t.task_id)
        self._tasks[t.task_id] = t
        self._approvals.pop(t.task_id, None)
        self._frames.pop(t.task_id, None)
        self._fresh.pop(t.task_id, None)
        self._fitted_tasks.discard(t.task_id)
        self._claimed_from.pop(t.task_id, None)
        self._blocked_since.pop(t.task_id, None)

    def validate_entry(self, t, spot, perp, *, book_age_ms=1500):
        if self._sampling_owner not in (None, t.task_id):
            raise StaleMarketDataError("其他循环任务正在启动采样，等待采样完成后自动继续")
        cfg = self._cfg()
        if cfg.pause_new_tasks or cfg.reduce_only_mode:
            raise AdmissionDenied("风控状态已变化，停止新增抢币")
        if self.blocked_provider and self.blocked_provider(t.task_id):
            raise ReconciliationPendingError("存在待核对订单或敞口，等待核对通过后自动继续")
        basis = (spot.best_bid.price - perp.best_ask.price) / spot.best_bid.price
        if basis < -cfg.basis_alert_adverse_pct / D("100"):
            raise AdmissionDenied("最新跨腿基差超过不利基差限制")
        if any(not 0 <= now_ms() - b.ts_ms <= book_age_ms for b in (spot, perp)):
            raise StaleMarketDataError("下单前双腿盘口已过期，等待新鲜行情")
        cached = self._frames.get(t.task_id)
        if cached is None:
            if t.task_id in self._invalidated and self.ledger.has_owner(t.task_id):
                raise AccountFrameInvalidated("其他任务结清后账户快照已失效，未发送订单")
            raise AdmissionDenied("下单前 V2 账户快照缺失，未发送订单")
        now = now_ms()
        self._check_close(t)
        if self._unpack_frame(cached)[3] <= self._trouble_ts:
            raise PreparationBlocked("平仓刚处理完异常，重新读取账户后自动继续，未发送订单")
        self._check_funding(cached[0], now)
        frame_age = now - cached[0].ts_ms
        if frame_age < 0:
            raise AdmissionDenied("下单前 V2 账户快照时间异常，未发送订单")
        if frame_age > 20000:
            raise StaleMarketDataError("下单前 V2 账户快照已过期，等待刷新后自动继续")
        if not self.ledger.has_owner(t.task_id):
            raise AdmissionDenied("本批在途风控预占尚未生效或已释放，未发送订单")

        # A different executor can release a reservation after approval without
        # touching our in-process cache. Check again at the actual send boundary.
        if self._predates_release(cached):
            self._frames.pop(t.task_id, None)
            raise AccountFrameInvalidated("最新结清时间晚于账户快照，未发送订单")

    def validate_execution_basis(self, t, spot_average, perp_ask):
        # Startup may reserve capacity while books are thin. Recheck the actual
        # executable spot VWAP before every order, including after rate waits.
        basis = (spot_average - perp_ask) / spot_average
        if basis < -self._cfg().basis_alert_adverse_pct / D("100"):
            raise AdmissionDenied("实际可执行跨腿基差超过不利基差限制")

    @staticmethod
    def _unpack_frame(entry):
        f = entry[0]
        usd = entry[1]
        baseline = entry[2] if len(entry) > 2 else ZERO
        collected = entry[3] if len(entry) > 3 else f.ts_ms
        sampled_rev = entry[4] if len(entry) > 4 else None
        return f, usd, baseline, collected, sampled_rev

    def _ledger_watermark(self) -> tuple[int, int]:
        if self.ledger is None:
            return 0, 0
        wm_fn = getattr(self.ledger, "fast_watermark", None)
        if callable(wm_fn):
            return wm_fn()
        snap = self.ledger.snapshot()
        return int(snap.get("revision", 0)), int(snap.get("released", 0))

    def _predates_release(self, entry) -> bool:
        frame, _, _, _, sampled_rev = self._unpack_frame(entry)
        return sample_predates_release(
            frame.ts_ms, frame.balance_ts, sampled_rev, *self._ledger_watermark()
        )

    @staticmethod
    def _check_funding(frame, now: int) -> None:
        deadline = getattr(frame, "funding_valid_until_ms", None)
        if deadline is not None and now >= deadline:
            raise FundingRefreshPending("账户资金费率已过期，重新采样后再准入")

    def _is_hot_frame_valid(
        self, t, *, allow_stale_collected_idle: bool = False, entry=None
    ) -> tuple[bool, Any]:
        if entry is None:
            entry = self._frames.get(t.task_id)
        if entry is None:
            return False, None
        f, usd, baseline, collected, sampled_rev = self._unpack_frame(entry)
        now = now_ms()
        if not 0 <= now - f.ts_ms <= 20000 or collected <= self._trouble_ts:
            return False, None
        deadline = getattr(f, "funding_valid_until_ms", None)
        if deadline is not None and now >= deadline:
            return False, None
        if self._predates_release(entry):
            return False, None
        in_burst = t.spot_notional > baseline or bool(t.pending or t.acc.in_flight_hedge_qty_base)
        if not allow_stale_collected_idle and not in_burst and not 0 <= now - collected <= IDLE_REFRESH_MS:
            return False, None
        return True, (f, usd, baseline, collected, sampled_rev)

    def has_unsettled_burst_fills(self, t) -> bool:
        entry = self._frames.get(t.task_id)
        if entry is None:
            return False
        _, _, baseline, _, _ = self._unpack_frame(entry)
        if _follows(t):
            # Samples renewed since its first fill already contain earlier fills,
            # but the samples of other tasks may not.
            baseline = min(baseline, self._claimed_from.get(t.task_id, baseline))
        return t.spot_notional > baseline

    @staticmethod
    def _is_bursting(t, baseline) -> bool:
        """Orders are following each other right now, so do not stop to renew the sample."""
        if _follows(t):
            return bool(_in_flight(t) or t.acc.in_flight_hedge_qty_base)
        return t.spot_notional > baseline or bool(t.pending or t.acc.in_flight_hedge_qty_base)

    async def prepare_retry(self, t, remaining_ms: int):
        """Refresh an idle frame before it crosses its TTL during a known wait.

        No validity window is extended. Only a clean periodic refresh can
        overlap another currency's inventory probes.
        """
        self._use_read_ahead(t)
        ok, unpacked = self._is_hot_frame_valid(t, allow_stale_collected_idle=True)
        if not ok or t.task_id not in self._fitted_tasks:
            return
        f, _, baseline, collected, _ = unpacked
        if self._is_bursting(t, baseline):
            return
        horizon = now_ms() + max(0, remaining_ms) + FRAME_PRE_SEND_HEADROOM_MS
        if horizon > min(collected + IDLE_REFRESH_MS, f.ts_ms + 20000):
            # Don't queue multiple speculative refreshes behind a slow GET.
            # prepare() and authorize() still enforce both original limits.
            if (self._sample_lock.locked()
                    and now_ms() + max(0, remaining_ms) < min(
                        collected + IDLE_REFRESH_MS, f.ts_ms + 20000 - FRAME_PRE_SEND_HEADROOM_MS
                    )):
                return
            f, _, _ = await self._frame(t, force=True, periodic=True)
            t.entry_fee_rate = max(ZERO, next(c for c in f.coins if c.symbol == t.ccy).fee)

    async def prepare(self, t):
        # Read next to the first account sample.
        self.usual_borrow.get(t.gw, t.ccy)
        if _graded(t):
            self.past_market.get(t.gw, t.perp_symbol)
        # A pending close or reconciliation also blocks startup leverage fitting.
        # Keep hedges running and retry from a fresh admission after it clears.
        if self.blocked_provider and self.blocked_provider(t.task_id):
            cfg = self._cfg()
            if cfg.pause_new_tasks or cfg.reduce_only_mode:
                raise OwnerDenied("全局已暂停开仓或处于仅减仓模式")
            raise PreparationBlocked("等待其他任务平仓或核对完成后自动继续")
        self._check_close(t)
        if t.refit_leverage and not (
            t.pending or t.acc.in_flight_hedge_qty_base or self.has_unsettled_burst_fills(t)
        ):
            # Match it to the raised target. Leverage does not change under open orders.
            t.refit_leverage = False
            self._fitted_tasks.discard(t.task_id)
            self.discard_sample(t)
        # Fast path: task already completed initial leverage fitting and holds a warm frame.
        # Wait for a refresh only if idle past IDLE_REFRESH_MS, without open orders or
        # burst fills. Normally the background read has replaced the frame before that.
        self._use_read_ahead(t)
        ok, unpacked = self._is_hot_frame_valid(t, allow_stale_collected_idle=True)
        if ok and t.task_id in self._fitted_tasks:
            f, usd, baseline, collected, _ = unpacked
            in_burst = self._is_bursting(t, baseline)
            now = now_ms()
            if not in_burst and (
                now - collected > IDLE_REFRESH_MS
                or now - f.ts_ms > 20000 - FRAME_PRE_SEND_HEADROOM_MS
            ):
                f, usd, _ = await self._frame(t, force=True, periodic=True)
                target = next(c for c in f.coins if c.symbol == t.ccy)
                t.entry_fee_rate = max(ZERO, target.fee)
            elif not in_burst:
                # Sold and hedged: only a new sample can free the reservation.
                sold = (_follows(t) and not _resting(t) and not _exposed(t)
                        and self._sampled_fills.get(t.task_id) != _filled(t))
                self._read_ahead_if_due(t, collected, f.ts_ms, at_once=sold)
            return

        # Collect the relatively slow account/tier data and the official fee
        # before capturing the books used for this batch's admission.
        t.set_phase("读取 V2 账户、借币利率和官方仓位规则")
        f, usd, _ = await self._frame(t)
        records = [self.usual_borrow.ready(t.gw, t.ccy)]
        if _graded(t):
            records.append(self.past_market.ready(t.gw, t.perp_symbol))
        await asyncio.gather(*records)
        if t.task_id not in self._fitted_tasks:
            if getattr(t.request, "auto_fit_leverage", True):
                f = await self._fit_leverage(t, f, usd)
            self._fitted_tasks.add(t.task_id)
        if self.reservations is not None:
            ok_lock, reason = await self.reservations.hold_coin_lock(t.task_id, t.ccy)
            if not ok_lock:
                raise AdmissionDenied(reason)
        target = next(c for c in f.coins if c.symbol == t.ccy)
        t.entry_fee_rate = max(ZERO, target.fee)

    async def _fit_leverage(self, t, frame, usd, *, spot_price: Decimal | None = None):
        """Bidirectional tier-aware leverage fitting with read-back confirm and account re-sampling."""
        amount_usdt = max(ZERO, t.request.target_notional_usdt - t.spot_notional)
        c = next(c for c in frame.coins if c.symbol == t.ccy)
        ref_px = max(c.px, (spot_price * usd) if spot_price and spot_price > ZERO else ZERO)
        # Nothing beyond the last published tier or the loan limit of the account can be
        # caught, so fit what they still hold.
        most = min(c.perp_tiers[-1].end - abs(c.perp), c.margin_tiers[-1].end - c.debt)
        if frame.loan_quota is not None:
            lent = frame.loan_quota - frame.loan_used
            if lent * c.px / usd * CAPACITY_USE < min(LEAST_LOAN_USDT, amount_usdt):
                return frame  # The limit is reached. Nothing will be sent, so change nothing.
            most = min(most, lent)
        amount_usdt = min(amount_usdt, most * c.px / usd * CAPACITY_USE)
        if amount_usdt <= ZERO or ref_px <= ZERO:
            return frame

        policy = self.ledger.snapshot()["policy"]
        pending_map = self._pending_target_base_by_ccy(frame, excluding_task_id=t.task_id)
        closes = self._check_close(t)
        other_marginal = self.ledger.other_reserved_marginal(owner=t.task_id)
        other_imr = other_marginal["imr_usd"]
        other_mmr = other_marginal["mmr_usd"]
        other_cash = other_marginal["cash_usd"] + closes.resting_usdt * usd
        other_fees = other_marginal["fees_usd"]
        if other_marginal["legacy_notional_usd"] > ZERO:
            ev_tmp = Evaluator(frame, t.ccy, ArbDirection.NEGATIVE, policy)
            base_p = ev_tmp.project(ZERO)
            leg_p = ev_tmp.project(other_marginal["legacy_notional_usd"])
            other_imr += max(ZERO, leg_p.initial - base_p.initial)
            other_mmr += max(ZERO, leg_p.maintenance - base_p.maintenance)
            other_fees += max(ZERO, leg_p.fees)

        # If the margin floor does not carry the whole target, fit what it does carry.
        # The batches are cut to the same room.
        least = self._least_entry(t)
        after_others = Evaluator(with_inflight_reservations(
            frame, imr_usd=other_imr, mmr_usd=other_mmr, cash_usd=other_cash,
            fees_usd=other_fees), t.ccy, ArbDirection.NEGATIVE, policy)

        def above_floor(size):
            mm = after_others.project(size * usd).mm
            return mm is None or mm >= policy.post_open

        if not above_floor(amount_usdt):
            room, _ = self._largest(above_floor, ZERO, amount_usdt)
            if room < least:
                raise MarginRoomWait(_margin_room(t.ccy, policy, room, least))
            amount_usdt = max(least, room * CAPACITY_USE)
        # The same binary searches as the full report: off the loop, so starting one
        # task or fitting its leverage never freezes another task or a hedge.
        plan = await asyncio.to_thread(
            plan_portfolio_leverage,
            frame=frame,
            policy=policy,
            target_symbol=t.ccy,
            target_direction=ArbDirection.NEGATIVE,
            planned_remaining_base=amount_usdt * usd / ref_px,
            planned_remaining_usd=amount_usdt * usd,
            pending_target_base_by_ccy=pending_map,
            pending_order_symbols=closes.symbols,
            other_inflight_imr_usd=other_imr,
            other_inflight_mmr_usd=other_mmr,
            other_inflight_cash_usd=other_cash,
            other_inflight_fees_usd=other_fees,
        )
        if not plan.step_up_actions and not plan.step_down_actions:
            return frame

        has_target_step_down = any(act.is_target for act in plan.step_down_actions)
        setter_bi = getattr(t.gw, "set_cross_leverage", None)
        setter_down = getattr(t.gw, "reduce_cross_leverage", None)
        if not callable(setter_bi) and not (has_target_step_down and callable(setter_down)):
            return frame

        def check_closes():
            # The plan leaves the coins alone that were being closed, but only those.
            if not self._check_close(t).symbols <= closes.symbols:
                raise PreparationBlocked("又有币种开始平仓，重新评估杠杆")

        async with self._admission_lock:
            cfg = self._cfg()
            if t.control != "run" or cfg.pause_new_tasks or cfg.reduce_only_mode:
                raise OwnerDenied("已暂停开仓，未自动调整杠杆")
            if self.blocked_provider and self.blocked_provider(t.task_id):
                raise PreparationBlocked("等待其他任务平仓或核对完成，未自动调整杠杆")
            check_closes()
            if has_target_step_down:
                if plan.target_exceeds_published_tiers:
                    raise LeverageFitDenied("完整目标超过交易所公开最高梯度档位，未自动调整杠杆")
                if not plan.admissible_after_plan:
                    mm_pct = (
                        f"{plan.projected_mm_after_plan * D('100'):.1f}%"
                        if plan.projected_mm_after_plan is not None
                        else "N/A"
                    )
                    raise LeverageFitDenied(
                        f"自动匹配杠杆前的保证金/MM(500%)复核未通过（预计 MM={mm_pct}，"
                        f"优化后 availEq 允许={plan.avail_margin_max_open_after_plan_usd:.2f} USD）"
                    )
            t.set_phase(f"智能匹配全仓杠杆 ({t.ccy})")

            def check_change():
                live = self._cfg()
                if t.control != "run" or live.pause_new_tasks or live.reduce_only_mode:
                    raise OwnerDenied("已暂停开仓，停止调整杠杆")
                if self.blocked_provider and self.blocked_provider(t.task_id):
                    raise PreparationBlocked("等待订单核对完成后重新评估杠杆")
                check_closes()

            self._adjusting_leverage = True
            self.adjusting_symbols = {a.symbol for a in (*plan.step_up_actions, *plan.step_down_actions)}
            try:
                result = await apply_portfolio_leverage_plan(
                    t.gw,
                    plan,
                    allow_increase=callable(setter_bi),
                    allow_decrease=True,
                    require_target_step_down=True,
                    before_change=check_change,
                )
            except PreparationBlocked:
                # Previous writes in this plan might have been confirmed already.
                self._invalidate_frames(t.task_id)
                raise
            finally:
                self._adjusting_leverage = False
                self.adjusting_symbols.clear()
                self._account_generation += 1
            if result["applied"]:
                existing_changes = list(
                    (t.rates.get("leverage_adjustment") or {}).get("changes") or []
                )
                existing_changes.extend(result["applied"])
                t.rates["leverage_adjustment"] = dict(
                    changes=existing_changes,
                    net_estimated_imr_delta_usd=result["net_estimated_imr_delta_usd"],
                    total_releasable_imr_usd=result["total_releasable_imr_usd"],
                    used_tight_fallback=result["used_tight_fallback"],
                    checked_ts_ms=now_ms(),
                )
                self._frames.pop(t.task_id, None)
            else:
                return frame
        # Never approve orders from the simulated frame. Re-read the real
        # account, actual leverage and exchange caps after confirmed settings.
        actual_frame, _, _ = await self._frame(t)
        return actual_frame

    async def wait_entry(self, t):
        while self._sampling_owner not in (None, t.task_id):
            if t.control != "run" or t.hedge_failed:
                return
            await asyncio.sleep(0.02)

    def _quiet_versions(self):
        """Unfilled inventory rejections leave these account versions unchanged."""
        if self._adjusting_leverage:
            return None
        for task in self._tasks.values():
            # Hedged fills of limit orders are ordinary positions. A new fill
            # during the read changes the versions compared below.
            if (_in_flight(task) or task.acc.in_flight_hedge_qty_base or task.hedge_failed
                    or not _follows(task) and self.has_unsettled_burst_fills(task)):
                return None
        return self._account_versions()

    def _account_versions(self):
        return self._account_generation, {
            key: (task, task.activity_version, task.control_version)
            for key, task in self._tasks.items()
        }

    async def _settled_versions(self):
        # A concurrent 51008 reply normally settles within a few tens of ms.
        # Never accept the sample with an unresolved order at either boundary.
        for _ in range(10):
            if not any(_in_flight(t) for t in self._tasks.values()):
                break
            await asyncio.sleep(0.01)
        return self._quiet_versions()

    def discard_sample(self, t):
        self._frames.pop(t.task_id, None)
        self._fresh.pop(t.task_id, None)

    def _read_ahead_if_due(self, t, collected, data_ts, at_once=False):
        now = now_ms()
        aging = (now - data_ts >= BACKGROUND_DATA_AGE_MS
                 and now - collected >= BACKGROUND_MIN_SPACING_MS)
        if (now - collected < BACKGROUND_REFRESH_MS and not aging and not at_once
                and not sample_before_peak(now, collected)):
            return
        if (self._sample_lock.locked() or now < self._read_ahead_not_before.get(t.task_id, 0)
                or (self._read_ahead_job is not None and not self._read_ahead_job.done())):
            return
        self._read_ahead_owner = t.task_id
        self._read_ahead_job = asyncio.create_task(
            self._read_ahead(t), name="market-sample-" + t.task_id
        )

    async def _read_ahead(self, t):
        """Read the account while the current sample, unextended, keeps admitting batches.

        The result only waits in `_fresh`; `_use_read_ahead` decides between two
        batches whether it may replace the current sample.
        """
        request_timings.set(None)  # These requests belong to no batch.
        kept = False
        try:
            async with asyncio.timeout(BACKGROUND_READ_TIMEOUT_SEC), self._sample_lock:
                versions = await self._settled_versions()
                if versions is None:
                    return
                self._read_ahead_versions = versions
                released = self._ledger_watermark()[1]
                entry, funding = await self._sample_account(t)
                # An order still unresolved here may have filled during the read.
                if (versions == await self._settled_versions()
                        and released == self._ledger_watermark()[1]):
                    self._fresh[t.task_id] = entry, funding, versions, released
                    kept = True
        except Exception as exc:
            # Entries go on with the current sample. Should it expire, the
            # required read reports the problem and makes the task wait.
            logger.info("Market snipe {} background account read failed: {!r}", t.task_id, exc)
        finally:
            self._read_ahead_versions = None
            if not kept:
                self._read_ahead_not_before[t.task_id] = now_ms() + BACKGROUND_RETRY_MS

    def _use_read_ahead(self, t) -> bool:
        """Between batches only: one batch is checked and sent on a single sample."""
        fresh = self._fresh.pop(t.task_id, None)
        if fresh is None:
            return False
        entry, funding, versions, released = fresh
        if (versions != self._account_versions() or released != self._ledger_watermark()[1]
                or not self._is_hot_frame_valid(t, entry=entry)[0]):
            return False
        self._store_sample(t, entry, funding)
        return True

    def _stop_useless_read_ahead(self, t):
        """A required read must not queue behind a speculative one it cannot use."""
        job = self._read_ahead_job
        if job is None or job.done():
            return
        if self._read_ahead_owner == t.task_id and self._read_ahead_versions in (
            None, self._account_versions()
        ):
            return
        job.cancel()

    async def _frame(self, t, *, force: bool = False, periodic: bool = False):
        # Only this read path is replayable. prepare/authorize may also write
        # leverage or reservations, whose timeouts must still stop new entries.
        try:
            return await self._read_frame(t, force=force, periodic=periodic)
        except asyncio.CancelledError:
            # The enclosing asyncio.timeout converts its own cancellation to
            # TimeoutError after this coroutine unwinds. Preserve shutdowns.
            t.account_read_cancelled = True
            raise
        except StaleMarketDataError as exc:
            # The account moved or aged while being read. Nothing was approved
            # from this sample, so discard it and collect a new one.
            raise AccountSamplePending(f"{exc}，本批尚未发送") from exc
        except (TimeoutError, NetworkTransientError, RateLimitError) as exc:
            raise AccountSamplePending(
                f"V2 账户资料采集暂不可用（{type(exc).__name__}），本批尚未发送"
            ) from exc

    async def _read_frame(self, t, *, force: bool, periodic: bool):
        if not force:
            ok, unpacked = self._is_hot_frame_valid(t)
            if ok:
                f, usd, baseline, _, _ = unpacked
                return f, usd, baseline
        # Briefly fence new entries while collecting an account-wide frame.
        # Independent hedgers keep running so already filled legs can settle.
        lock_started_ns = time.monotonic_ns()
        self._stop_useless_read_ahead(t)
        async with self._sample_lock:
            if hasattr(t, "timings"):
                t.timings["sample_lock_ms"] = t.timings.get("sample_lock_ms", 0) + (
                    time.monotonic_ns() - lock_started_ns
                ) // 1_000_000
            if self._use_read_ahead(t):
                f, usd, baseline, _, _ = self._unpack_frame(self._frames[t.task_id])
                return f, usd, baseline
            # Keep samples serialized, but do not fence healthy siblings for a
            # slow GET, neither a periodic one nor the one after a settlement
            # (the coin that just borrowed must not wait for its sibling's).
            # Only publish if all legs are still settled, task identities and
            # fills are unchanged and no capital was freed. A conflict restarts
            # under the exclusive startup fence below.
            renewal = not force or (
                periodic and self._is_hot_frame_valid(t, allow_stale_collected_idle=True)[0]
            )
            if (renewal and t.task_id in self._fitted_tasks
                    and self._tasks.get(t.task_id) is t):
                versions = await self._settled_versions()
                if versions is not None:
                    released = self._ledger_watermark()[1]
                    self._frames.pop(t.task_id, None)
                    frame = await self._collect_frame(t)
                    if (versions == await self._settled_versions()
                            and released == self._ledger_watermark()[1]
                            and self._is_hot_frame_valid(t)[0]):
                        return frame
                    self._frames.pop(t.task_id, None)
                    if hasattr(t, "timings"):
                        t.timings["sample_conflicts"] = t.timings.get("sample_conflicts", 0) + 1
            self._sampling_owner = t.task_id
            try:
                deadline = now_ms() + 15000
                while any(
                    other.task_id != t.task_id
                    and (_in_flight(other) or other.acc.in_flight_hedge_qty_base)
                    for other in self._tasks.values()
                ):
                    if now_ms() > deadline:
                        raise StaleMarketDataError("其他任务原订单或对冲尚未终结，启动采样等待超时")
                    await asyncio.sleep(0.02)
                for _ in range(2):
                    released = self._ledger_watermark()[1]
                    previous = self._frames.get(t.task_id)
                    if previous is not None and (force or self._predates_release(previous)):
                        self._frames.pop(t.task_id, None)
                    frame = await self._collect_frame(t)
                    if self.ledger is None or released == self._ledger_watermark()[1]:
                        return frame
                    self._frames.pop(t.task_id, None)
                raise StaleMarketDataError("采样期间其他任务释放预占")
            finally:
                self._sampling_owner = None

    async def _collect_frame(self, t):
        ok, unpacked = self._is_hot_frame_valid(t)
        if ok:
            f, usd, baseline, _, _ = unpacked
            return f, usd, baseline
        sample_started_ns = time.monotonic_ns()
        # Refresh only after accepted orders settle. A hedge in progress is never
        # cancelled merely to obtain a prettier account snapshot.
        deadline = now_ms() + 15000
        while _in_flight(t) or t.acc.in_flight_hedge_qty_base:
            if t.hedge_failed or now_ms() > deadline:
                raise AdmissionDenied("在途订单未终结，无法更新 V2 风控快照")
            await asyncio.sleep(0.02)
        try:
            entry, funding = await self._sample_account(t)
        finally:
            if hasattr(t, 'timings'):
                t.timings['account_sample_ms'] = (
                    time.monotonic_ns() - sample_started_ns
                ) // 1_000_000
        self._store_sample(t, entry, funding)
        f, usd, committed, _, _ = entry
        return f, usd, committed

    async def _sample_account(self, t):
        """Read and check one account sample without publishing it."""
        sample_started_ns = time.monotonic_ns()
        for attempt in range(2):
            closes, started = self._check_close(t), now_ms()
            version = t.activity_version
            committed = t.spot_notional
            pre_rev, _ = self._ledger_watermark()
            own = tuple((o.request.client_order_id, o.state.exchange_order_id) for o in _resting(t))
            try:
                (f, usd), funding = await asyncio.gather(
                    read_frame(
                        t.gw,
                        t.ccy,
                        ArbDirection.NEGATIVE,
                        t.entry_slippage_bps,
                        market_snipe=True,
                        **({"renewal_orders": own} if own else {}),
                        **({"being_closed": closes.symbols} if closes.symbols else {}),
                    ),
                    t.gw.get_funding_snapshot(t.perp_symbol),
                )
                break
            except ValueError as exc:
                if attempt == 0 and "采样期间现货余额、负债或持仓已变化" in str(exc):
                    await asyncio.sleep(0.2)
                    continue
                raise
        if version != t.activity_version:
            raise StaleMarketDataError("采样期间本任务成交已变化")
        self._check_close(t)
        if self._trouble_ts >= started:
            raise StaleMarketDataError("采样期间有币种平仓出现异常")
        self._check_funding(f, now_ms())
        if not 0 <= now_ms() - f.ts_ms <= 20000:
            elapsed_ms = (time.monotonic_ns() - sample_started_ns) // 1_000_000
            raise StaleMarketDataError(
                f"V2 账户资料快照已过期或时间异常（交易所数据年龄{now_ms() - f.ts_ms}ms，"
                f"本次采样耗时{elapsed_ms}ms）"
            )
        return (f, usd, committed, now_ms(), pre_rev), funding

    def _store_sample(self, t, entry, funding):
        self._invalidated.discard(t.task_id)
        self._frames[t.task_id] = entry
        self._sampled_fills[t.task_id] = _filled(t)
        f, usd = entry[:2]
        if f.loan_quota is not None and not _resting(t):  # Resting orders hold a part of it.
            price = next(c.px for c in f.coins if c.symbol == t.ccy) / usd
            t.loan_limit = LoanLimit(f.loan_quota, f.loan_used, price, _filled(t)[0])
        if hasattr(t, "patrol_history"):
            self._remember_rest(t, entry)
        t.rates.update(
            funding_rate_pct=str(funding.funding_rate * 100),
            funding_interval_hours=str(funding.interval_hours),
        )

    def _remember_rest(self, t, entry):
        """Keep both legs without this task's own fills for the patrol, see `patrol_hedges`."""
        coin = next((c for c in getattr(entry[0], "coins", ()) if c.symbol == t.ccy), None)
        last = max(t.patrol_history[-1][0] if t.patrol_history else 0, getattr(t, "levelled_ns", 0))
        read_ns = time.monotonic_ns() - (now_ms() - entry[3]) * 1_000_000  # It may have waited.
        # Not from a reading right after a sale or a levelling, which may be missing in it.
        if coin is not None and read_ns - last > 5_000_000_000:
            t.account_rest = (
                coin.spot - t.acc._maker_signed_base, coin.perp - t.acc._taker_signed_base)

    async def release_unfilled_inflight(self, t) -> None:
        """Roll back an unfilled batch reservation without invalidating warm account frames."""
        async with self._admission_lock:
            if self.reservations is not None:
                await self.reservations.set_inflight_notional(t.task_id, t.ccy, ZERO)
            if self.ledger is not None and self.ledger.has_owner(t.task_id):
                await asyncio.to_thread(
                    self.ledger.release, t.task_id, now_ms(), positions_changed=False
                )
            self._claimed_from.pop(t.task_id, None)
            t.rates["inflight_reserved_usdt"] = "0"

    async def release_inflight(self, t, *, positions_changed: bool = True) -> None:
        """Release settled in-flight batch reservation while preserving coin & executor locks."""
        if t.pending or t.acc.in_flight_hedge_qty_base or t.hedge_failed:
            return
        if _exposed(t):
            return
        async with self._admission_lock:
            if positions_changed:
                self._invalidate_frames(t.task_id)
            if self.reservations is not None:
                await self.reservations.set_inflight_notional(t.task_id, t.ccy, ZERO)
            if self.ledger is not None and self.ledger.has_owner(t.task_id):
                await asyncio.to_thread(
                    self.ledger.release,
                    t.task_id,
                    now_ms(),
                    positions_changed=positions_changed,
                )
            self._claimed_from.pop(t.task_id, None)
            t.rates["inflight_reserved_usdt"] = "0"

    async def settle_sales(self, t) -> bool:
        """Free the reservation of sold and hedged orders without a pause for a new sample.

        `release_inflight` makes every sample invalid, also this task's own, because any of
        them may lack the positions. Here the own sample was read after the last hedge, so
        it contains them all, and it stays. The ledger gets the time of its balance: other
        samples count again only if they are newer. False: not possible yet, go on as before.
        """
        entry = self._frames.get(t.task_id)
        if entry is None or t.pending or t.acc.in_flight_hedge_qty_base or t.hedge_failed:
            return False
        if not self.has_unsettled_burst_fills(t):
            return True
        f, usd, baseline, collected, revision = self._unpack_frame(entry)
        if not f.balance_ts or _exposed(t) or self._sampled_fills.get(t.task_id) != _filled(t):
            return False
        async with self._admission_lock:
            if (self._frames.get(t.task_id) is not entry
                    or self._ledger_watermark()[0] != revision or self._predates_release(entry)):
                return False  # Something else was settled since. The next sample decides.
            self._invalidate_frames(t.task_id)
            await asyncio.to_thread(
                self.ledger.release, t.task_id, f.balance_ts, positions_changed=True)
            settled = self._ledger_watermark()[0]
            if settled == revision + 1:
                self._frames[t.task_id] = f, usd, baseline, collected, settled
            if self.reservations is not None:
                await self.reservations.set_inflight_notional(t.task_id, t.ccy, ZERO)
            self._claimed_from.pop(t.task_id, None)
            t.rates["inflight_reserved_usdt"] = "0"
        return True

    async def _admit_with_frame(self, t, *args, **kwargs):
        try:
            return await self._admit_locked(t, *args, **kwargs)
        except _BatchRefused as refused:
            holders = "、".join(
                o.ccy for o in self._tasks.values() if o is not t and (
                    _resting(o) or _follows(o) and self.has_unsettled_burst_fills(o)))
            if holders:
                # Its reservation covers unfilled orders and shrinks once they are done.
                raise ReconciliationPendingError(
                    f"账户剩余额度正被 {holders} 的限价挂单占用，成交或撤单后自动继续"
                ) from None
            if refused.margin_room:
                raise MarginRoomWait(refused.margin_room) from None
            # Binary searches and stress tests take about 0.5 s with eight held
            # coins. They only word the refusal, so they run off the event loop
            # and outside the lock: hedges and other tasks carry on meanwhile.
            try:
                detail = refused.describe(await asyncio.to_thread(refused.explain))
            except ValueError as exc:  # No report for a size beyond the last published tier.
                detail = str(exc)
            if refused.reason in _CAPACITY_LABELS:
                remaining = self._open_target(t)
                detail = (
                    f"{_CAPACITY_LABELS[refused.reason]}已用满，"
                    f"剩余 {remaining:.2f} USDT 暂时无法继续抢；{detail}"
                )
            # The loan limit of this coin stays used up. Margin can become free again.
            raise (OwnerDenied if refused.reason == "tier_cap" else AdmissionDenied)(detail) from None

    def _check_yield(self, t, funding, borrow):
        """Wait while the loan costs too much, now or as a rule (`UsualBorrow`).

        Every sample renews the rates, so the task goes on by itself.
        """
        floor = t.request.min_net_apr_pct
        usual = self.usual_borrow.get(t.gw, t.ccy)
        t.rates["usual_borrow_apr_pct"] = None if usual is None else str(usual)
        if funding - borrow < floor:
            raise UnfavorableYieldWait(
                f"当前净年化 {funding - borrow:.1f}% 低于门槛 {floor:f}%"
                f"（资金费 {funding:.1f}%，借币利息 {borrow:.1f}%），"
                "暂不借币，恢复后自动继续"
            )
        if floor <= NO_YIELD_FLOOR:
            return
        if usual is None:
            raise UnfavorableYieldWait("还没读到过去 24 小时的借币利率，暂不借币，读到后自动继续")
        if funding - usual < floor:
            raise UnfavorableYieldWait(
                f"借币利息现在 {borrow:.1f}%，但过去 24 小时多在 {usual:.1f}%，可能很快涨回去。"
                f"按 {usual:.1f}% 算，净年化 {funding - usual:.1f}% 低于门槛 {floor:f}%"
                f"（资金费 {funding:.1f}%），暂不借币，恢复后自动继续"
            )

    def _check_grade(self, t, target, net_basis):
        """Wait while the scan page would grade this catch B or C. Runs after `_check_yield`.

        Quota that limit orders already hold stays: they keep the minimum basis, and
        `LimitChaser` takes them back once the net rate is too low.
        """
        if not _graded(t):
            t.rates.pop("entry_grade", None)
            return
        past = self.past_market.get(t.gw, t.perp_symbol)
        if past is None:
            raise LowGradeWait("还没读到过去 3 天的资金费和成交量，不能评级，暂不借币，读到后自动继续")
        funding, borrow = -target.funding_apr, target.borrow_apr
        premium = getattr(t, "premium_bps", None)
        fees = target.leg_fees or (target.fee, target.fee)
        rated = grade_catch(
            funding, borrow, -net_basis if premium is None else premium, past,
            self.usual_borrow.get(t.gw, t.ccy), (fees[0] * 10000, fees[1] * 10000),
        )
        t.rates["entry_grade"] = rated and rated.grade
        if rated is None:
            raise LowGradeWait("评级要用的数据不全（借币利率或过去 24 小时资金费），暂不借币，补齐后自动继续")
        t.rates["entry_grade_profit_bps"] = f"{rated.profit_bps:.0f}"
        if rated.grade in REFUSED_GRADES:
            raise LowGradeWait(
                f"当前评级 {rated.grade}（估算每 1 万 U 做完一笔 {rated.profit_bps:+.0f} U），"
                f"B、C 级不抢，回到 A 级自动继续。{'；'.join(rated.notes[2:])}"
            )

    async def _admit_locked(
        self, t, f, usd, baseline_spot, batch_usdt, net_basis, spot_price, *, allow_tier_fit: bool
    ):
        target = next(c for c in f.coins if c.symbol == t.ccy)
        # The whole resting quantity can fill at any moment, before its hedges. So can
        # the rest of a first market order that is accepted but not reported filled yet.
        resting_usdt = getattr(t, "resting_notional", ZERO) + getattr(t, "opening_notional", ZERO)
        cumulative_burst_usdt = max(ZERO, t.spot_notional - baseline_spot) + resting_usdt + batch_usdt
        cumulative_burst_usd = cumulative_burst_usdt * usd
        unhedged_usd = abs(t.acc.confirmed_net_exposure_base) * spot_price * usd
        live_unhedged_plus_batch_usd = unhedged_usd + (resting_usdt + batch_usdt) * usd
        t.entry_fee_rate = max(ZERO, target.fee)
        t.rates.update(
            funding_apr_pct=str(target.funding_apr),
            borrow_apr_pct=str(target.borrow_apr),
            borrow_hourly_pct=str(target.borrow_apr / D("8760")),
            net_apr_pct=str(-target.funding_apr - target.borrow_apr),
            estimated_daily_net_usdt=_fmt_plain_decimal(
                t.hedged_notional * (-target.funding_apr - target.borrow_apr) / D("36500")
            ),
            basis_bps=str(net_basis),
            snapshot_ts_ms=f.ts_ms,
        )
        self._check_yield(t, -target.funding_apr, target.borrow_apr)
        self._check_grade(t, target, net_basis)

        async with self._admission_lock:
            closes = self._check_close(t)
            t.set_phase("检查本批 MM(>=500%)、梯度与在途保证金预算")
            ctx_fn = getattr(self.ledger, "burst_read_context", None)
            if callable(ctx_fn):
                ctx = ctx_fn(t.task_id, t.ccy)
                policy = ctx["policy"]
                revision = ctx["revision"]
                conflict = ctx["conflict"]
                other_marginal = ctx["other_marginal"]
            else:
                state = self.ledger.snapshot()
                policy = state["policy"]
                revision = state["revision"]
                conflict = self.ledger.symbol_conflict(t.ccy, owner=t.task_id)
                other_marginal = self.ledger.other_reserved_marginal(owner=t.task_id)
            if conflict:
                raise AdmissionDenied(conflict)

            ev = Evaluator(f, t.ccy, ArbDirection.NEGATIVE, policy)
            other_imr = other_marginal["imr_usd"]
            other_mmr = other_marginal["mmr_usd"]
            other_cash = other_marginal["cash_usd"] + closes.resting_usdt * usd
            other_fees = other_marginal["fees_usd"]
            if other_marginal["legacy_notional_usd"] > ZERO:
                bp = ev.project(ZERO)
                lp = ev.project(other_marginal["legacy_notional_usd"])
                other_imr += max(ZERO, lp.initial - bp.initial)
                other_mmr += max(ZERO, lp.maintenance - bp.maintenance)
                other_fees += max(ZERO, lp.fees)

            now = now_ms()

            def admit(budget_usdt):
                """The same check for any size of this batch, after this burst's fills."""
                return ev.fast_admit_burst(
                    cumulative_burst_usd - (batch_usdt - budget_usdt) * usd,
                    live_unhedged_plus_batch_usd - (batch_usdt - budget_usdt) * usd,
                    now,
                    other_inflight_imr_usd=other_imr,
                    other_inflight_mmr_usd=other_mmr,
                    other_inflight_cash_usd=other_cash,
                    other_inflight_fees_usd=other_fees,
                )

            def refuse_for_margin(least):
                room, _ = self._largest(lambda size: admit(size)["ok"], ZERO, least)
                raise _BatchRefused(
                    "mm_floor", None, None, _margin_room(t.ccy, policy, room, least))

            fast, least = admit(batch_usdt), self._least_entry(t)
            if (fast["ok"] and batch_usdt < least
                    and admit(least).get("reason_code") == "mm_floor"):
                # Only a first small order would fit, and nothing worth holding after it.
                refuse_for_margin(least)

            if not fast["ok"]:
                cum_base_est = cumulative_burst_usd / target.px if target.px > ZERO else ZERO
                within_published = (
                    abs(target.perp) + cum_base_est <= target.perp_tiers[-1].end
                    and target.debt + cum_base_est <= target.margin_tiers[-1].end
                )
                if (
                    allow_tier_fit
                    and fast.get("reason_code") == "tier_cap"
                    and within_published
                    # The account's own borrow limit is the same at any leverage.
                    and (
                        fast["tier_cap_usd"] < fast["published_tier_cap_usd"]
                        or cumulative_burst_usd <= fast["published_tier_cap_usd"]
                    )
                    and getattr(t.request, "auto_fit_leverage", True)
                ):
                    return None

                def explain():
                    return ev.report(
                        cumulative_burst_usd,
                        now,
                        other_reserved_usd=other_marginal["notional_usd"],
                        other_inflight_imr_usd=other_imr,
                        other_inflight_mmr_usd=other_mmr,
                        other_inflight_cash_usd=other_cash,
                        other_inflight_fees_usd=other_fees,
                        actual_batch_usd=live_unhedged_plus_batch_usd,
                    )

                def describe(report):
                    max_usdt = (report["max_open"] / usd).quantize(D("0.01"))
                    detail = "；".join(report["reasons"]) or (
                        f"{report['bottleneck']}：本批累计 {cumulative_burst_usdt:.2f} USDT 超出可用额度 {max_usdt:.2f} USDT"
                    )
                    if report["bottleneck"] == "exchange" and report.get("exchange_tier_limits"):
                        detail += "；" + "；".join(d["message"] for d in report["exchange_tier_limits"])
                    return detail

                if fast["reason_code"] != "policy_slow_path":
                    # The fast check is the whole decision here; no report is needed to size down.
                    reason = self._reduce_batch(
                        batch_usdt, cumulative_burst_usdt - batch_usdt, admit, least)
                    if reason in {"mm_floor", "mm_below_floor"}:
                        refuse_for_margin(least)
                    raise _BatchRefused(reason, explain, describe)
                # Optional limits exist only in the report, which may still admit the
                # batch. Nothing may be awaited between the ledger read and the claim.
                report = explain()
                if report["reasons"] or report["max_open"] < cumulative_burst_usd:
                    raise AdmissionDenied(describe(report))
                if report["projected_mm"] is not None and report["projected_mm"] < policy.post_open:
                    raise AdmissionDenied(
                        f"本批成交后预计 MM {report['projected_mm'] * D('100'):.1f}% "
                        f"< 最低开仓线 {policy.post_open * D('100'):.0f}%"
                    )
                base_p = ev.project(ZERO)
                cum_p = ev.project(cumulative_burst_usd)
                claim_imr = max(ZERO, cum_p.initial - base_p.initial)
                claim_mmr = max(ZERO, cum_p.maintenance - base_p.maintenance)
                claim_fees = max(ZERO, cum_p.fees)
                projected_mm = report["projected_mm"]
                max_open_usdt = (report["max_open"] / usd).quantize(D("0.01"))
            else:
                claim_imr = fast["cumulative_imr_usd"]
                claim_mmr = fast["cumulative_mmr_usd"]
                claim_fees = fast["cumulative_fees_usd"]
                projected_mm = fast["projected_mm"]
                max_open_usdt = batch_usdt
                report = {}

            claim_usd = cumulative_burst_usd
            claimed_from = self._claimed_from.setdefault(t.task_id, baseline_spot)
            if _follows(t) and baseline_spot > claimed_from:
                # This task's sample was renewed and contains its earlier fills. Samples
                # of other tasks may not, so keep reserving them until the release.
                claim_usd += (baseline_spot - claimed_from) * usd
                share = claim_usd / cumulative_burst_usd
                claim_imr, claim_mmr, claim_fees = (
                    v * share for v in (claim_imr, claim_mmr, claim_fees)
                )
            cached_entry = self._frames.get(t.task_id)
            sampled_rev = self._unpack_frame(cached_entry)[4] if cached_entry is not None else None
            try:
                self.ledger.claim(
                    t.task_id,
                    claim_usd,
                    revision,
                    f.ts_ms,
                    now_ms(),
                    symbol=t.ccy,
                    expected_other_reserved=other_marginal["notional_usd"],
                    imr_usd=claim_imr,
                    mmr_usd=claim_mmr,
                    cash_usd=ZERO,
                    fees_usd=claim_fees,
                    sampled_revision=sampled_rev,
                    account_stamp=f.balance_ts,
                )
            except ReleasedFrame as exc:
                self._frames.pop(t.task_id, None)
                raise AccountFrameInvalidated("采样后有预占结清，重新读取账户再准入") from exc
            if self.reservations is not None:
                await self.reservations.set_inflight_notional(t.task_id, t.ccy, cumulative_burst_usdt)

            cfg = self._cfg()
            if cfg.pause_new_tasks or cfg.reduce_only_mode:
                await self.reservations.set_inflight_notional(t.task_id, t.ccy, ZERO)
                self.ledger.release(
                    t.task_id,
                    now_ms(),
                    positions_changed=self.has_unsettled_burst_fills(t),
                )
                raise AdmissionDenied("风控状态已变化，停止新增抢币")

            report.update(
                symbol=t.ccy,
                direction=ArbDirection.NEGATIVE,
                currency="USD",
                usd_per_usdt=usd,
                valid=True,
                max_open_usdt=max_open_usdt,
                projected_mm=projected_mm,
                admitted_open_usd=cumulative_burst_usd,
                admitted_open_usdt=cumulative_burst_usdt,
                reserved_usdt=cumulative_burst_usdt,
                revision=revision,
                borrow_leverage=target.spot_lever,
                perp_leverage=target.perp_lever,
                net_carry_apr_pct=D(t.rates["net_apr_pct"]),
            )
            t.rates.update(
                account_check_mode="inflight_batch",
                inflight_reserved_usdt=str(cumulative_burst_usdt),
                inflight_checked_ts_ms=now_ms(),
            )
            return report

    @staticmethod
    def _open_target(t):
        done = getattr(t, "progress_notional", t.spot_notional)
        return max(ZERO, t.request.target_notional_usdt - done)

    @staticmethod
    def _check_order_limit(frame, usd, budget, *, refreshed):
        limit = frame.order_size_cap_usd
        if limit is None:
            limit = frame.exchange_cap
        if usd <= ZERO or limit <= ZERO:
            raise AdmissionDenied("交易所单笔交易限额或汇率无效，未发送订单")
        if budget * usd > limit:
            if refreshed and frame.order_size_cap_usd is not None:
                raise AccountFrameInvalidated("单笔限额已更新，按新上限重新拆批，未发送订单")
            raise AdmissionDenied(
                f"本批 {budget} USDT 超过交易所单笔交易限额 {limit / usd} USDT，未发送订单"
            )

    def _least_entry(self, t):
        """What the margin floor must leave room for. Each call stands for one more position.

        A first small order counts together with what follows it, so a task that has caught
        less than MIN_ENTRY_USDT only needs the rest of it.
        """
        caught = getattr(t, "progress_notional", t.spot_notional)
        least = MIN_ENTRY_USDT - caught if caught < MIN_ENTRY_USDT else MIN_ENTRY_USDT
        return min(least, self._open_target(t))

    @staticmethod
    def _largest(fits, admitted, denied):
        """To 1 USDT: the largest size that passes, and the smallest that does not."""
        while denied - admitted > 1:
            middle = (admitted + denied) / 2
            if fits(middle):
                admitted = middle
            else:
                denied = middle
        return admitted, denied

    @classmethod
    def _reduce_batch(cls, batch_usdt, filled_usdt, admit, least):
        """Size the batch to the room left under exactly the same admission check.

        Returns, with the reason, only when no useful smaller batch passes. Under the
        margin floor useful means ``least``.
        """
        smallest = min(MIN_REDUCED_BATCH, batch_usdt)
        reason = admit(smallest).get("reason_code")
        if reason is None and batch_usdt > smallest:
            admitted, denied = cls._largest(
                lambda size: admit(size)["ok"], smallest, batch_usdt)
            # What stops the next larger size. The whole batch may fail for another reason.
            reason = admit(denied).get("reason_code")
            budget = ((filled_usdt + admitted) * CAPACITY_USE - filled_usdt).to_integral_value(
                rounding=ROUND_DOWN
            )
            if reason == "mm_floor":
                budget = max(budget, least) if admitted >= least else ZERO
            if budget >= smallest:
                raise BatchCapacityReduced(
                    f"{_CAPACITY_LABELS.get(reason, reason)}：本批累计 {filled_usdt + batch_usdt:.2f} USDT "
                    f"超出可用额度 {filled_usdt + admitted:.2f} USDT",
                    budget,
                )
        return reason

    async def authorize(
        self, t, batch_usdt, unhedged_usdt, spot_price, perp_price, largest_order_usdt=None
    ):
        """``batch_usdt`` may be split into several orders, the largest one as given."""
        del unhedged_usdt
        order_usdt = largest_order_usdt or batch_usdt
        if self.ledger is None:
            raise OwnerDenied("未接入 V2 风控账本，禁止市价循环抢币")
        cfg = self._cfg()
        if cfg.pause_new_tasks or cfg.reduce_only_mode:
            raise OwnerDenied("全局已暂停开仓或处于仅减仓模式")
        if self.blocked_provider and self.blocked_provider(t.task_id):
            raise ReconciliationPendingError("其他任务尚有订单或敞口待核对，等待核对通过后自动继续")
        self._check_close(t)

        amount = self._open_target(t)
        if batch_usdt > amount or amount <= ZERO:
            raise AdmissionDenied("本批超过剩余目标金额")
        net_basis = (spot_price - perp_price) / spot_price * D("10000")
        if net_basis < -cfg.basis_alert_adverse_pct * D("100"):
            raise AdmissionDenied("跨腿基差超过全局不利基差限制")

        previous = self._frames.get(t.task_id)
        f, usd, baseline_spot = await self._frame(t)
        self._check_order_limit(
            f, usd, order_usdt, refreshed=previous is not self._frames.get(t.task_id)
        )

        admitted = await self._admit_with_frame(
            t,
            f,
            usd,
            baseline_spot,
            batch_usdt,
            net_basis,
            spot_price,
            allow_tier_fit=True,
        )
        if admitted is not None:
            return admitted
        if _resting(t):
            raise AdmissionDenied("继续加码需要调整杠杆，等限价挂单成交后再处理")

        # Hit tier ceiling during burst/mid-run: settle parallel in-flight hedges first,
        # step down leverage via REST, re-sample actual frame, and admit once more.
        deadline = now_ms() + 15000
        while t.pending or t.acc.in_flight_hedge_qty_base:
            if t.hedge_failed or now_ms() > deadline:
                raise AdmissionDenied("触发盘中降杠杆时在途对冲未在时限内结清")
            await asyncio.sleep(0.02)
        try:
            f = await self._fit_leverage(t, f, usd, spot_price=spot_price)
        except LeverageFitDenied as exc:
            # Keep the current leverage and size this batch to what it allows.
            logger.info("Market snipe {} keeps its leverage: {}", t.task_id, exc)
        f, usd, baseline_spot = await self._frame(t, force=True)
        self._check_order_limit(f, usd, order_usdt, refreshed=True)
        return await self._admit_with_frame(
            t,
            f,
            usd,
            baseline_spot,
            batch_usdt,
            net_basis,
            spot_price,
            allow_tier_fit=False,
        )

    async def preview(self, t, gateway):
        """Read-only evaluation: no claim, executor lock, setting change or order."""
        version = t.activity_version
        amount = max(ZERO, t.request.target_notional_usdt - t.spot_notional)
        f, usd = await read_frame(
            gateway, t.ccy, ArbDirection.NEGATIVE, t.entry_slippage_bps, market_snipe=True
        )
        c = next(c for c in f.coins if c.symbol == t.ccy)
        cfg = self._cfg()
        state = self.ledger.snapshot()
        policy = state["policy"]

        closes = self._closes()
        report = await assess(
            gateway,
            self.ledger,
            Simulation(symbol=t.ccy, direction=ArbDirection.NEGATIVE, amount_usdt=amount),
            t.entry_slippage_bps,
            preview_owner=t.task_id,
            frame_snapshot=(f, usd),
            market_snipe=True,
        )
        remaining_base = (amount * usd / c.px) if c.px > ZERO else ZERO
        other_marginal = self.ledger.other_reserved_marginal(owner=t.task_id)
        lev_plan = await asyncio.to_thread(
            plan_portfolio_leverage,
            frame=f,
            pending_order_symbols=closes.symbols,
            policy=policy,
            target_symbol=t.ccy,
            target_direction=ArbDirection.NEGATIVE,
            planned_remaining_base=remaining_base,
            planned_remaining_usd=amount * usd,
            pending_target_base_by_ccy=self._pending_target_base_by_ccy(
                f, excluding_task_id=t.task_id
            ),
            other_inflight_imr_usd=other_marginal["imr_usd"],
            other_inflight_mmr_usd=other_marginal["mmr_usd"],
            other_inflight_cash_usd=other_marginal["cash_usd"],
            other_inflight_fees_usd=other_marginal["fees_usd"],
        )

        reasons = list(report["reasons"])
        if t.ccy in closes.symbols:
            reasons.append(f"{t.ccy} 正在平仓")
        elif closes.blocked:
            reasons.append("有币种平仓的订单或敞口还没核对清楚")
        if cfg.pause_new_tasks or cfg.reduce_only_mode:
            reasons.append("全局已暂停开仓或处于仅减仓模式")
        if callable(getattr(self.gate, "_emergency_closing_provider", None)) and self.gate._emergency_closing_provider():
            reasons.append("系统正在执行紧急平仓/减仓流程")
        if self.blocked_provider and self.blocked_provider(t.task_id):
            reasons.append("存在待处理订单或敞口")
        if version != t.activity_version or not 0 <= now_ms() - f.ts_ms <= 20000:
            raise AdmissionDenied("评估期间成交或账户快照发生变化，请刷新")

        maximum = report["max_open_usdt"]
        if any(
            cfg_flag
            for cfg_flag in (
                cfg.pause_new_tasks,
                cfg.reduce_only_mode,
                t.ccy in closes.symbols or closes.blocked,
                bool(self.blocked_provider and self.blocked_provider(t.task_id)),
            )
        ):
            maximum = ZERO

        limits = self._frame_limits(f, usd)
        plan = (limits.plan_limits(amount) if t.request.limit_follow
                else limits.plan(amount, t.next_batch))
        report.update(
            task_id=t.task_id,
            execution_mode="market_snipe",
            order_cap_usdt=plan["order_cap_usdt"],
            next_batch_usdt=plan["next_batch_usdt"],
            batch_plan=plan,
            requested_usdt=amount,
            target_usdt=t.request.target_notional_usdt,
            max_open_usdt=maximum,
            allowed=not reasons and ZERO < amount <= maximum,
            max_slippage_bps=t.entry_slippage_bps,
            policy=policy.model_dump(mode="json"),
            reservations=state["reservations"],
            auto_enabled=cfg.auto_live_execution_enabled,
            leverage_plan=dict(
                summary=lev_plan.summary,
                buffer_multiplier=str(lev_plan.buffer_multiplier),
                used_tight_fallback=lev_plan.used_tight_fallback,
                total_releasable_imr_usd=lev_plan.total_releasable_imr_usd,
                net_imr_delta_usd=lev_plan.net_imr_delta_usd,
                avail_margin_max_open_after_plan_usd=(
                    lev_plan.avail_margin_max_open_after_plan_usd / usd
                ).quantize(D("0.01")),
                projected_mm_after_plan=lev_plan.projected_mm_after_plan,
                admissible_after_plan=lev_plan.admissible_after_plan,
                legs=[
                    dict(
                        symbol=lp.symbol,
                        leg=lp.leg,
                        is_target=lp.is_target,
                        current_qty_base=lp.current_qty_base,
                        pending_target_base=lp.pending_target_base,
                        buffered_qty_base=lp.buffered_qty_base,
                        current_tier_index=lp.current_tier_index,
                        projected_tier_index=lp.projected_tier_index,
                        tier_end_base=lp.tier_end_base,
                        tier_end_usd=lp.tier_end_usd,
                        next_tier_headroom_base=lp.next_tier_headroom_base,
                        next_tier_headroom_usd=lp.next_tier_headroom_usd,
                        current_lever_headroom_base=lp.current_lever_headroom_base,
                        current_lever_headroom_usd=lp.current_lever_headroom_usd,
                        current_leverage=lp.current_leverage,
                        tier_max_leverage=lp.tier_max_leverage,
                        optimal_leverage=lp.optimal_leverage,
                        action=lp.action,
                        protected_by_pending_task=lp.protected_by_pending_task,
                        interest_buffer_applied=lp.interest_buffer_applied,
                        reason=lp.reason,
                    )
                    for lp in lev_plan.legs
                ],
            ),
        )
        return report

    @staticmethod
    async def _held(t):
        return await asyncio.gather(
            t.gw.get_net_position_base(t.spot_symbol, InstrumentType.MARGIN),
            t.gw.get_net_position_base(t.perp_symbol, InstrumentType.PERP),
        )

    async def count_outside_hedge(self, t) -> bool:
        """Whether somebody else has levelled the hedge this task lacks. Then count it as its own.

        They can have bought the perpetuals or bought the coins back, by hand on the page or at
        the exchange. Buying the missing hedge as well would double it. False: nobody has, so it
        is really missing. Raises `PositionsUnclear` if the account fits neither, for example
        when only a part was levelled.
        """
        version = t.activity_version
        held_spot, held_perp = await self._held(t)
        read_at = now_ms()
        # What changed without an order of this task.
        spot = held_spot - t.baseline_spot - t.acc._maker_signed_base
        perp = held_perp - t.baseline_perp - t.acc._taker_signed_base
        missing, interest = -t.acc.confirmed_net_exposure_base, ZERO

        def small(qty):
            return self._negligible(t, qty, missing)

        if not small(abs(spot)):
            interest = await cross_interest_since(
                t.gw, t.ccy, t.baseline_ts_ms or t.created_ts_ms, read_at)
            if interest is None:
                raise PositionsUnclear("借币利息账单还没读全，暂时分不清仓位变化，稍后再核对")
        if version != t.activity_version:
            raise StaleMarketDataError("核对持仓期间又有成交，稍后再核对")
        if small(abs(spot + interest)) and small(abs(perp)):
            return False
        short = missing - spot - perp  # What is still missing after all that others did.
        level = (small(-short) and small(short - interest)  # Interest has no hedge of its own.
                 or small(abs(held_spot + held_perp)))
        # Who sold perpetuals has closed the position instead of hedging it. A task that is to
        # go on must not sell again on its own then, but one that was stopped can be settled.
        closed = not small(-perp)
        if not level or closed and t.keep_running:
            raise PositionsUnclear(
                f"实盘仓位和任务成交不一致（现货差 {_fmt_plain_decimal(spot + interest)}，"
                f"永续差 {_fmt_plain_decimal(perp)} {t.ccy}），"
                + ("看起来仓位已经手动平掉。请停止这个任务，停止后会自动核对" if level else
                   f"没有补对冲，以免买重。请在「订单维护」把 {t.ccy} 拉平，拉平后会自动识别"))
        bought = min(missing, max(ZERO, perp))
        self._count_outside(t, missing - bought, bought)
        _start_from(t, held_spot, held_perp, read_at)
        return True

    def count_levelled(self, t, leg, bought: Decimal) -> bool:
        """The page has just bought this much to level the coin. Count it as the task's hedge.

        That needs no look at the account, which may show the purchase a moment later. False: it
        was more than this task and the gap from before it explain, so the account has to tell.
        """
        if t.baseline_spot is None or t.baseline_perp is None:
            return False
        missing = max(ZERO, -t.acc.confirmed_net_exposure_base)
        mine = min(missing, bought)
        rest = bought - mine  # Interest, or a gap that the account already had.
        before = t.baseline_spot + t.baseline_perp
        unexplained = max(before, rest + min(ZERO, before))
        if mine <= ZERO or not self._negligible(t, unexplained, missing):
            return False
        if leg == LegType.SPOT:
            self._count_outside(t, mine, ZERO)
            t.baseline_spot += rest
        else:
            self._count_outside(t, ZERO, mine)
            t.baseline_perp += rest
        return True

    @staticmethod
    def _count_outside(t, spot, perp):
        t.acc.count_outside_hedge(spot, perp)
        t.levelled_spot += spot
        t.levelled_perp += perp
        t.activity_version += 1

    @staticmethod
    def _negligible(t, qty, missing):
        """A fee, the latest interest, or less than one order. Nobody levels by so little."""
        return qty <= missing / 100 or base_qty_to_exchange_size(
            qty, t.perp_meta, strict_min_check=False, ref_price=t.ref_price or None)[1] <= ZERO

    async def check_settled(self, t):
        """`check_positions` for a task without open orders, whose coin others may have traded.

        Somebody may have levelled the interest or closed the position while the task was paused.
        The fills then no longer explain the account, and until 2027-01-02 that held up every
        other coin for good, at the latest after the next restart. Nothing is open if the gap
        between the two legs is not larger than the fills and the interest explain. The task
        then goes on from the account as it is.
        """
        try:
            return await self.check_positions(t)
        except AdmissionDenied:
            if _exposed(t):  # `count_outside_hedge` has to tell first who bought the hedge.
                raise
            await asyncio.sleep(LOOK_AGAIN_SEC)
        try:
            return await self.check_positions(t)
        except AdmissionDenied as exc:
            held_spot, held_perp = await self._held(t)
            read_at = now_ms()
            interest = await cross_interest_since(
                t.gw, t.ccy, t.baseline_ts_ms or t.created_ts_ms, read_at) or ZERO
            gap = held_spot + held_perp
            explained = (t.baseline_spot + t.baseline_perp + t.acc._maker_signed_base
                         + t.acc._taker_signed_base - interest)
            excess = max(min(ZERO, explained) - gap, gap - max(ZERO, explained))
            if not (self._negligible(t, excess, ZERO) or ZERO < excess * t.ref_price <= TRIFLE_USDT):
                raise AdmissionDenied(
                    f"{t.ccy} 的仓位和成交记录对不上，永续比现货{'少' if gap < ZERO else '多'} "
                    f"{_fmt_plain_decimal(abs(gap))} {t.ccy}。"
                    f"请在「订单维护」把 {t.ccy} 拉平，拉平后会自动识别") from exc
            logger.warning(
                "Market snipe {} goes on from the account as it is, because nothing is open: {} "
                "coins and {} perpetuals instead of {} and {} ({})", t.task_id, held_spot, held_perp,
                t.baseline_spot + t.acc._maker_signed_base,
                t.baseline_perp + t.acc._taker_signed_base, exc)
            _start_from(t, held_spot, held_perp, read_at)

    async def check_positions(self, t):
        """The account must hold exactly what this task's own fills explain."""
        actual_spot, actual_perp = await self._held(t)
        expected_spot = t.baseline_spot + t.acc._maker_signed_base
        expected_perp = t.baseline_perp + t.acc._taker_signed_base
        tol = t.spot_meta.lot_size
        if expected_spot - actual_spot > tol:
            # Cross-account hourly interest is capitalized into cashBal/liab;
            # balance.interest may already be zero. Accept only an exact match
            # to official positive interest debits since the captured baseline.
            since = t.baseline_ts_ms or t.created_ts_ms
            interest = await cross_interest_since(t.gw, t.ccy, since, now_ms())
            if interest and abs(expected_spot - actual_spot - interest) <= tol:
                expected_spot -= interest
                t.reconciled_interest_base = interest
        if abs(actual_spot - expected_spot) > tol or abs(actual_perp - expected_perp) > tol:
            raise AdmissionDenied("实盘仓位增量与成交账本不一致")

    async def check_lost_entry(self, t, lost: Decimal):
        """Does the account allow that entries of this size, unknown to the exchange, never were?

        A task without fills does not need the position it began with. Somebody else may have
        traded the coin meanwhile. An entry that was executed after all would have left the
        account short of its hedge. If nothing is missing, the task starts from the account as
        it is now.
        """
        if t.acc.gross_maker_filled_base or t.acc.gross_taker_filled_base:
            return await self.check_settled(t)
        with suppress(AdmissionDenied):
            return await self.check_positions(t)
        held_spot, held_perp = await self._held(t)
        read_at = now_ms()
        interest = await cross_interest_since(
            t.gw, t.ccy, t.baseline_ts_ms or t.created_ts_ms, read_at)
        if interest is None:
            raise PositionsUnclear("借币利息账单还没读全，暂时分不清仓位变化，稍后再核对")
        short = t.baseline_spot + t.baseline_perp - interest - held_spot - held_perp
        if not self._negligible(t, short, lost):
            raise PositionsUnclear(
                f"有订单没收到交易所回复，期间 {t.ccy} 的仓位也变了，"
                f"永续比现货少 {_fmt_plain_decimal(short)} {t.ccy}。"
                f"请在「订单维护」把 {t.ccy} 拉平，拉平后会自动识别")
        logger.info(
            "Market snipe {} starts from the account as it is: {} coins, {} perpetuals "
            "(before: {}, {})", t.task_id, held_spot, held_perp, t.baseline_spot, t.baseline_perp)
        _start_from(t, held_spot, held_perp, read_at)

    async def finish(self, t):
        self._invalidated.discard(t.task_id)
        self._fresh.pop(t.task_id, None)
        self._read_ahead_not_before.pop(t.task_id, None)
        job = self._read_ahead_job
        if job is not None and not job.done() and self._read_ahead_owner == t.task_id:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
        if t.baseline_spot is None:
            await self.release_inflight(t)
            self._approvals.pop(t.task_id, None)
            self._frames.pop(t.task_id, None)
            if self.ledger:
                self.ledger.unlock_executor(t.task_id)
            return
        if t.pending or t.acc.in_flight_hedge_qty_base:
            raise AdmissionDenied("仍有未确认订单或在途对冲")
        # Do not release reservations on an ambiguous or failed hedge. Explicit
        # user resume first reconciles that same original order ID.
        if t.hedge_failed:
            raise AdmissionDenied("对冲失败，等待人工处理或继续任务")
        if any(not o.rejected and not o.audited for o in t.orders.values()):
            raise AdmissionDenied("真实成交明细尚未完整落盘")
        await self.check_settled(t)
        residual = abs(t.acc.confirmed_net_exposure_base)
        _, executable = base_qty_to_exchange_size(
            residual,
            t.perp_meta,
            strict_min_check=False,
            ref_price=t.ref_price if t.ref_price > ZERO else None,
        )
        if executable > ZERO:
            raise AdmissionDenied("仍有可执行的未对冲敞口")
        # Releasing a completed task's reservation must invalidate every older
        # cached account frame that could otherwise miss its new positions.
        async with self._admission_lock:
            self._invalidate_frames(t.task_id)
            if self.reservations is not None:
                await self.reservations.release(t.task_id, t.ccy)
            if self.ledger:
                await asyncio.to_thread(self.ledger.release, t.task_id, now_ms())
                self.ledger.unlock_executor(t.task_id)
            self._approvals.pop(t.task_id, None)
            self._tasks.pop(t.task_id, None)
            self._fitted_tasks.discard(t.task_id)
            self._claimed_from.pop(t.task_id, None)
            self._blocked_since.pop(t.task_id, None)
