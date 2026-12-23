"""Stage-1 lightweight preset premium close monitor.

Monitors public REST orderbooks for paired positions without creating execution
tasks, close audits, private WebSocket subscriptions, or symbol locks. Once the
executable premium meets the user's target, hands off to Stage-2 via
``TaskSupervisor.close_portfolio_position_now``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal
import time
import uuid

from loguru import logger

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig, QuotingConfig
from funding_arb.core.enums import (
    AccountMode,
    ArbDirection,
    Environment,
    InstrumentType,
    OrderSide,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.precision import truncate_to_step
from funding_arb.core.types import InstrumentMeta, extract_base_ccy, now_ms
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.server.schemas import (
    PortfolioCloseNowRequest,
    PremiumCloseWatchCreateRequest,
    PremiumCloseWatchResponse,
    dec_to_str,
)
from funding_arb.server.supervisor import (
    SymbolConflictError,
    TaskConflictError,
    TaskNotFoundError,
    TaskSupervisor,
    compute_portfolio_close_sizing,
)
from funding_arb.storage.state_store import PremiumCloseWatchRecord, SqliteStateStore
from funding_arb.strategy.quoter import (
    MakerQuoter,
    close_perp_value,
    close_premium_block_reason,
    premium_book_ready,
)

_QUANT_PCT = Decimal("0.000001")
_CONFLICT_RETRY_SEC = 5.0
_ERROR_RETRY_SEC = 3.0


@dataclass(slots=True)
class _WatchRuntimeState:
    last_known_capacity_base: Decimal | None = None
    last_checked_ts_ms: int | None = None
    current_premium_pct: Decimal | None = None
    spot_price: Decimal | None = None
    perp_bid: Decimal | None = None
    perp_ask: Decimal | None = None
    reason: str = "等待首次盘口检测"
    last_error: str | None = None
    next_retry_mono: float = 0.0

    def display_signature(self) -> tuple:
        return (
            self.current_premium_pct,
            self.spot_price,
            self.perp_bid,
            self.perp_ask,
            self.reason,
            self.last_error,
        )


def _pair_key(spot_symbol: str, perp_symbol: str, direction: ArbDirection) -> tuple[str, str, ArbDirection]:
    return (spot_symbol.strip().upper(), perp_symbol.strip().upper(), direction)


class PremiumCloseWatcher:
    """Two-stage preset premium monitor: Stage-1 REST watcher -> Stage-2 close task."""

    def __init__(
        self,
        *,
        state_store: SqliteStateStore,
        supervisor: TaskSupervisor,
        venue: VenueId,
        server_env: Environment,
        default_account_mode: AccountMode | None,
        credentials_provider: Callable[[], ExchangeCredentials],
        notifier: BaseNotifier | None = None,
        emergency_closing_provider: Callable[[], bool] | None = None,
        on_change: Callable[[], Awaitable[None] | None] | None = None,
        poll_interval_sec: float = 2.0,
    ) -> None:
        self.state_store = state_store
        self.supervisor = supervisor
        self.venue = venue
        self.server_env = server_env
        self.default_account_mode = default_account_mode
        self._credentials_provider = credentials_provider
        self._notifier = notifier
        self._emergency_closing_provider = emergency_closing_provider
        self._on_change = on_change
        self.poll_interval_sec = max(0.05, float(poll_interval_sec))

        self._quoter = MakerQuoter(QuotingConfig())
        self._create_lock = asyncio.Lock()
        self._gateway_lock = asyncio.Lock()
        self._watch_locks: dict[str, asyncio.Lock] = {}
        self._watches: dict[str, PremiumCloseWatchRecord] = {}
        self._runtime: dict[str, _WatchRuntimeState] = {}
        self._meta_cache: dict[tuple[str, InstrumentType], InstrumentMeta] = {}
        self._gateway: BaseExchangeGateway | None = None
        self._wake_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None
        self._stopped = False

    def _get_watch_lock(self, watch_id: str) -> asyncio.Lock:
        lock = self._watch_locks.get(watch_id)
        if lock is None:
            lock = asyncio.Lock()
            self._watch_locks[watch_id] = lock
        return lock

    async def _emit_change(self) -> None:
        if self._on_change is None:
            return
        with suppress(Exception):
            res = self._on_change()
            if asyncio.iscoroutine(res):
                await res

    async def _notify_triggered(self, rec: PremiumCloseWatchRecord, task_id: str, capacity: Decimal) -> None:
        if self._notifier is None:
            return
        with suppress(Exception):
            op = "≥" if rec.direction == ArbDirection.NEGATIVE else "≤"
            await self._notifier.send_alert(
                "预设溢价已到位 · 已进入平仓",
                (
                    f"{rec.spot_symbol} / {rec.perp_symbol} 达到目标溢价 {op} {rec.close_premium_pct}%，"
                    f"已按当前配对数量 {capacity} 启动平仓任务 {task_id}。"
                ),
                AlertSeverity.INFO,
            )

    async def start(self) -> None:
        self._stopped = False
        records = await self.state_store.list_premium_close_watches(
            venue=self.venue, env=self.server_env, statuses=("watching",)
        )
        for rec in records:
            self._watches[rec.watch_id] = rec
            self._runtime[rec.watch_id] = _WatchRuntimeState(reason="服务已恢复，等待盘口检测")
        if self._loop_task is None or self._loop_task.done():
            self._loop_task = asyncio.create_task(
                self._monitor_loop(), name=f"premium-watch-{self.venue.value}"
            )
        if self._watches:
            self._wake_event.set()

    async def stop(self) -> None:
        self._stopped = True
        self._wake_event.set()
        if self._loop_task is not None and not self._loop_task.done():
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
        self._loop_task = None
        await self._close_gateway()

    async def _get_gateway(self) -> BaseExchangeGateway:
        async with self._gateway_lock:
            if self._gateway is None:
                ex_cfg = ExchangeConfig(
                    venue=self.venue,
                    account_mode=self.default_account_mode or AccountMode.UNIFIED_MULTI_CCY,
                )
                gw = self.supervisor._create_gateway(
                    ex_cfg, self._credentials_provider(), AsyncEventBus()
                )
                await gw.connect()
                self._gateway = gw
            return self._gateway

    async def _close_gateway(self) -> None:
        async with self._gateway_lock:
            gw = self._gateway
            self._gateway = None
        if gw is not None:
            with suppress(Exception):
                await gw.close()

    async def _close_gateway_if_idle(self) -> None:
        if not self._watches:
            await self._close_gateway()

    async def _get_spot_meta(
        self, gw: BaseExchangeGateway, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        key = (symbol, inst_type)
        meta = self._meta_cache.get(key)
        if meta is None:
            meta = await gw.get_instrument_meta(symbol, inst_type)
            self._meta_cache[key] = meta
        return meta

    def find_active_watch(
        self, spot_symbol: str, perp_symbol: str, direction: ArbDirection
    ) -> PremiumCloseWatchRecord | None:
        target = _pair_key(spot_symbol, perp_symbol, direction)
        for rec in self._watches.values():
            if rec.status == "watching" and _pair_key(rec.spot_symbol, rec.perp_symbol, rec.direction) == target:
                return rec
        return None

    def _serialize(self, rec: PremiumCloseWatchRecord) -> PremiumCloseWatchResponse:
        rt = self._runtime.get(rec.watch_id)
        return PremiumCloseWatchResponse(
            watch_id=rec.watch_id,
            venue=rec.venue.value,
            env=rec.env.value,
            spot_symbol=rec.spot_symbol,
            perp_symbol=rec.perp_symbol,
            symbol_base=extract_base_ccy(rec.spot_symbol),
            direction=rec.direction.value,
            close_premium_pct=dec_to_str(rec.close_premium_pct) or str(rec.close_premium_pct),
            auto_cleanup=rec.auto_cleanup,
            notional_usdt=dec_to_str(rec.notional_usdt),
            status=rec.status,
            triggered_task_id=rec.triggered_task_id,
            stop_reason=rec.stop_reason,
            created_ts_ms=rec.created_ts_ms,
            updated_ts_ms=rec.updated_ts_ms,
            triggered_ts_ms=rec.triggered_ts_ms,
            last_checked_ts_ms=rt.last_checked_ts_ms if rt else None,
            current_premium_pct=dec_to_str(rt.current_premium_pct) if rt else None,
            spot_price=dec_to_str(rt.spot_price) if rt else None,
            perp_bid=dec_to_str(rt.perp_bid) if rt else None,
            perp_ask=dec_to_str(rt.perp_ask) if rt else None,
            reason=rt.reason if rt else "",
            last_error=rt.last_error if rt else None,
        )

    async def list_watches(self, *, include_inactive: bool = False) -> list[PremiumCloseWatchResponse]:
        if include_inactive:
            records = await self.state_store.list_premium_close_watches(
                venue=self.venue, env=self.server_env
            )
            return [self._serialize(r) for r in records]
        active = sorted(
            self._watches.values(),
            key=lambda r: (r.updated_ts_ms, r.created_ts_ms),
            reverse=True,
        )
        return [self._serialize(r) for r in active]

    async def create_watch(
        self, payload: PremiumCloseWatchCreateRequest, *, auto_cleanup: bool = False
    ) -> PremiumCloseWatchResponse:
        spot_sym = payload.spot_symbol.strip().upper()
        perp_sym = payload.perp_symbol.strip().upper()
        capacity = await self.supervisor.get_live_close_capacity(
            spot_sym, perp_sym, payload.direction
        )
        if capacity <= Decimal("0"):
            raise ValueError("当前没有可配对平仓的双腿仓位；单腿余仓请使用减仓拉平清理。")

        async with self._create_lock:
            if self.find_active_watch(spot_sym, perp_sym, payload.direction) is not None:
                raise TaskConflictError("该币种已有预设溢价监测，请修改目标或先取消")
            if self.supervisor.has_active_close_task(spot_sym, perp_sym):
                raise TaskConflictError("该币种已有平仓任务在执行中")
            base = extract_base_ccy(spot_sym).lower()
            dir_short = "pos" if payload.direction == ArbDirection.POSITIVE else "neg"
            watch_id = f"pcw-{base}-{dir_short}-{uuid.uuid4().hex[:6]}"
            ts = now_ms()
            rec = PremiumCloseWatchRecord(
                watch_id=watch_id,
                venue=self.venue,
                env=self.server_env,
                spot_symbol=spot_sym,
                perp_symbol=perp_sym,
                direction=payload.direction,
                close_premium_pct=payload.close_premium_pct,
                auto_cleanup=bool(auto_cleanup and self.venue == VenueId.OKX),
                notional_usdt=payload.notional_usdt,
                status="watching",
                created_ts_ms=ts,
                updated_ts_ms=ts,
            )
            await self.state_store.save_premium_close_watch(rec)
            self._watches[watch_id] = rec
            self._runtime[watch_id] = _WatchRuntimeState(
                last_known_capacity_base=capacity,
                reason="正在检测双腿实时盘口...",
            )

        await self._evaluate_watch(watch_id)
        self._wake_event.set()
        await self._emit_change()
        latest = self._watches.get(watch_id) or await self.state_store.load_premium_close_watch(watch_id)
        if latest is None:
            raise TaskNotFoundError(f"Watch {watch_id!r} not found.")
        return self._serialize(latest)

    async def update_watch(self, watch_id: str, target: Decimal) -> PremiumCloseWatchResponse:
        lock = self._get_watch_lock(watch_id)
        async with lock:
            rec = self._watches.get(watch_id)
            if rec is None:
                persisted = await self.state_store.load_premium_close_watch(watch_id)
                if persisted is None:
                    raise TaskNotFoundError(f"预设溢价监测 {watch_id!r} 不存在")
                raise TaskConflictError("预设溢价监测已结束，请刷新持仓")
            updated = await self.state_store.update_premium_close_watch(
                watch_id, close_premium_pct=target
            )
            if updated is None:
                raise TaskConflictError("预设溢价监测已结束，请刷新持仓")
            self._watches[watch_id] = updated
            rt = self._runtime.setdefault(watch_id, _WatchRuntimeState())
            rt.next_retry_mono = 0.0
            rt.last_error = None
            await self._evaluate_watch_locked(watch_id)

        self._wake_event.set()
        await self._emit_change()
        latest = self._watches.get(watch_id) or await self.state_store.load_premium_close_watch(watch_id)
        if latest is None:
            raise TaskNotFoundError(f"预设溢价监测 {watch_id!r} 不存在")
        return self._serialize(latest)

    async def cancel_watch(
        self, watch_id: str, *, reason: str = "manual_cancel"
    ) -> PremiumCloseWatchResponse:
        lock = self._get_watch_lock(watch_id)
        async with lock:
            rec = self._watches.get(watch_id)
            if rec is None:
                persisted = await self.state_store.load_premium_close_watch(watch_id)
                if persisted is None:
                    raise TaskNotFoundError(f"预设溢价监测 {watch_id!r} 不存在")
                if persisted.status == "triggered":
                    raise TaskConflictError("预设溢价监测已触发平仓，请在任务监控中停止平仓任务")
                return self._serialize(persisted)
            updated = await self.state_store.update_premium_close_watch(
                watch_id, status="cancelled", stop_reason=reason
            )
            self._watches.pop(watch_id, None)
            self._runtime.pop(watch_id, None)
            if updated is None:
                raise TaskNotFoundError(f"预设溢价监测 {watch_id!r} 不存在")

        await self._close_gateway_if_idle()
        await self._emit_change()
        return self._serialize(updated)

    async def replace_watch_with_close(
        self, watch_id: str, payload: PortfolioCloseNowRequest, *, auto_cleanup: bool
    ):
        lock = self._get_watch_lock(watch_id)
        async with lock:
            rec = self._watches.get(watch_id)
            if (
                rec is None
                or rec.status != "watching"
                or _pair_key(rec.spot_symbol, rec.perp_symbol, rec.direction)
                != _pair_key(payload.spot_symbol, payload.perp_symbol, payload.direction)
            ):
                raise TaskConflictError("预设溢价监测状态已变化，请刷新持仓后重试")
            snap = await self.supervisor.close_portfolio_position_now(
                payload, auto_cleanup=auto_cleanup
            )
            await self.state_store.update_premium_close_watch(
                watch_id, status="cancelled", stop_reason="replaced_by_one_click_close"
            )
            self._watches.pop(watch_id, None)
            self._runtime.pop(watch_id, None)

        await self._close_gateway_if_idle()
        await self._emit_change()
        return snap

    async def _monitor_loop(self) -> None:
        while not self._stopped:
            try:
                if not self._watches:
                    await self._close_gateway()
                    self._wake_event.clear()
                    await self._wake_event.wait()
                    continue
                await self._evaluate_all_once()
                self._wake_event.clear()
                with suppress(TimeoutError):
                    async with asyncio.timeout(self.poll_interval_sec):
                        await self._wake_event.wait()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"PremiumCloseWatcher loop error: {exc}")
                await asyncio.sleep(self.poll_interval_sec)

    async def _evaluate_all_once(self) -> None:
        for watch_id in list(self._watches.keys()):
            if self._stopped:
                break
            await self._evaluate_watch(watch_id)

    async def _evaluate_watch(self, watch_id: str) -> None:
        lock = self._get_watch_lock(watch_id)
        async with lock:
            await self._evaluate_watch_locked(watch_id)

    async def _evaluate_watch_locked(self, watch_id: str) -> None:
        rec = self._watches.get(watch_id)
        if rec is None or rec.status != "watching":
            return
        rt = self._runtime.setdefault(watch_id, _WatchRuntimeState())
        if time.monotonic() < rt.next_retry_mono:
            return
        prev_sig = rt.display_signature()
        changed = False
        try:
            gw = await self._get_gateway()
            spot_inst = (
                InstrumentType.SPOT
                if rec.direction == ArbDirection.POSITIVE
                else InstrumentType.MARGIN
            )
            spot_meta = await self._get_spot_meta(gw, rec.spot_symbol, spot_inst)
            spot_book, perp_book = await asyncio.gather(
                gw.get_orderbook(rec.spot_symbol, spot_inst, depth=5),
                gw.get_orderbook(rec.perp_symbol, InstrumentType.PERP, depth=20),
            )
            now_ts = now_ms()
            rt.last_checked_ts_ms = now_ts
            if not premium_book_ready(spot_book, now_ts) or not premium_book_ready(perp_book, now_ts):
                rt.current_premium_pct = None
                rt.spot_price = None
                rt.perp_bid = perp_book.best_bid.price if perp_book.best_bid else None
                rt.perp_ask = perp_book.best_ask.price if perp_book.best_ask else None
                rt.reason = "等待双腿有效实时盘口"
                rt.last_error = None
                changed = rt.display_signature() != prev_sig
                return

            spot_side = (
                OrderSide.BUY if rec.direction == ArbDirection.NEGATIVE else OrderSide.SELL
            )
            maker_price = self._quoter.compute_maker_price(spot_book, spot_side, spot_meta)
            _, single_slice, _ = compute_portfolio_close_sizing(rec.notional_usdt)
            slice_qty = truncate_to_step(single_slice / maker_price, spot_meta.lot_size)
            if slice_qty <= Decimal("0"):
                slice_qty = spot_meta.min_size
            eval_qty = slice_qty
            if rt.last_known_capacity_base is not None and rt.last_known_capacity_base > Decimal("0"):
                clamped = min(slice_qty, rt.last_known_capacity_base)
                eval_qty = clamped if clamped > Decimal("0") else rt.last_known_capacity_base

            rt.spot_price = maker_price
            rt.perp_bid = perp_book.best_bid.price if perp_book.best_bid else None
            rt.perp_ask = perp_book.best_ask.price if perp_book.best_ask else None

            perp_value = close_perp_value(perp_book, spot_side, eval_qty)
            spot_value = maker_price * eval_qty
            if perp_value is not None and spot_value > Decimal("0"):
                rt.current_premium_pct = (
                    ((perp_value - spot_value) * Decimal("100")) / spot_value
                ).quantize(_QUANT_PCT)
            else:
                rt.current_premium_pct = None

            block = close_premium_block_reason(
                spot_price=maker_price,
                spot_side=spot_side,
                perp_book=perp_book,
                qty_base=eval_qty,
                target_pct=rec.close_premium_pct,
            )
            if block is not None:
                rt.reason = block
                rt.last_error = None
                changed = rt.display_signature() != prev_sig
                return

            if self._emergency_closing_provider and self._emergency_closing_provider():
                rt.reason = "紧急平仓执行中，暂缓触发"
                changed = rt.display_signature() != prev_sig
                return

            capacity = await self.supervisor.get_live_close_capacity(
                rec.spot_symbol, rec.perp_symbol, rec.direction
            )
            if capacity <= Decimal("0"):
                await self.state_store.update_premium_close_watch(
                    watch_id,
                    status="cancelled",
                    stop_reason="账户已无对应可配对仓位，已自动结束监测",
                )
                self._watches.pop(watch_id, None)
                self._runtime.pop(watch_id, None)
                await self._close_gateway_if_idle()
                changed = True
                return

            rt.last_known_capacity_base = capacity
            recheck_qty = min(slice_qty, capacity)
            if recheck_qty <= Decimal("0"):
                recheck_qty = capacity
            recheck_block = close_premium_block_reason(
                spot_price=maker_price,
                spot_side=spot_side,
                perp_book=perp_book,
                qty_base=recheck_qty,
                target_pct=rec.close_premium_pct,
            )
            if recheck_block is not None:
                rt.reason = recheck_block
                rt.last_error = None
                changed = rt.display_signature() != prev_sig
                return

            live_notional = capacity * maker_price
            close_req = PortfolioCloseNowRequest(
                spot_symbol=rec.spot_symbol,
                perp_symbol=rec.perp_symbol,
                direction=rec.direction,
                target_base_qty=capacity,
                notional_usdt=live_notional if live_notional > Decimal("0") else None,
                close_premium_pct=rec.close_premium_pct,
            )
            snap = await self.supervisor.close_portfolio_position_now(
                close_req, auto_cleanup=rec.auto_cleanup
            )
            await self.state_store.update_premium_close_watch(
                watch_id,
                status="triggered",
                triggered_task_id=snap.task_id,
                triggered_ts_ms=now_ms(),
                stop_reason="",
            )
            self._watches.pop(watch_id, None)
            self._runtime.pop(watch_id, None)
            await self._close_gateway_if_idle()
            changed = True
            await self._notify_triggered(rec, snap.task_id, capacity)
        except ValueError as exc:
            await self.state_store.update_premium_close_watch(
                watch_id, status="cancelled", stop_reason=str(exc)
            )
            self._watches.pop(watch_id, None)
            self._runtime.pop(watch_id, None)
            await self._close_gateway_if_idle()
            changed = True
        except (TaskConflictError, SymbolConflictError) as exc:
            rt.last_error = str(exc)
            rt.reason = f"溢价已达标，等待冲突解除：{exc}"
            rt.next_retry_mono = time.monotonic() + _CONFLICT_RETRY_SEC
            changed = rt.display_signature() != prev_sig
        except Exception as exc:
            logger.warning(f"PremiumCloseWatcher evaluation failed for {watch_id}: {exc}")
            rt.last_error = str(exc)
            rt.reason = f"触发平仓失败，稍后重试：{exc}"
            rt.next_retry_mono = time.monotonic() + _ERROR_RETRY_SEC
            changed = rt.display_signature() != prev_sig
        finally:
            if changed:
                await self._emit_change()
