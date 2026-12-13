"""V2 startup admission with the entire remaining target reserved for this run.

The capture loop checks its local allowance and live books, without polling the
account again. A resume/restart requires a new startup admission; exchange order
failures, hedge failures and global stop controls remain authoritative.
"""

import asyncio
from dataclasses import replace
from decimal import Decimal

from funding_arb.core.enums import ArbDirection, InstrumentType, VenueId
from funding_arb.core.exceptions import ReconciliationPendingError, StaleMarketDataError
from funding_arb.core.precision import base_qty_to_exchange_size
from funding_arb.core.types import AccountHealth, PerpPositionSnapshot, SpotBalanceSnapshot, now_ms
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.v2 import Evaluator

D = Decimal
ZERO = D("0")


def startup_plan(frame, usd, ccy, amount, slippage_bps, exposure_usdt=ZERO):
    """The dashboard and executor use the same complete-target risk envelope."""
    target = next(c for c in frame.coins if c.symbol == ccy)
    slip = 1 - slippage_bps / D("10000")
    unhedged = amount / (slip * slip) * (1 + max(ZERO, target.fee)) + exposure_usdt
    return replace(
        frame,
        # This is a cumulative quote budget, not one quantity-rounded order.
        # Actual batches still have mandatory physical depth checks. Allow one
        # lot of rounding room in this synthetic aggregate depth envelope.
        book_cap=max(frame.book_cap, amount * usd + frame.step_usd + D("0.01")),
        exchange_cap=frame.swap_max_size_usd
        if frame.swap_max_size_usd is not None
        else frame.exchange_cap,
    ), unhedged


class MarketSnipeRisk:
    def __init__(self, *, gate, reservations, risk_config_provider, blocked_provider=None):
        self.gate = gate
        self.ledger = gate.v2_risk_ledger
        self.reservations = reservations
        self.risk_config_provider = risk_config_provider
        self.blocked_provider = blocked_provider
        self._frames = {}
        self._approvals = {}
        self._admission_lock = asyncio.Lock()
        self._sample_lock = asyncio.Lock()
        self._sampling_owner = None
        self._tasks = {}

    def _cfg(self):
        return self.risk_config_provider()

    def acquire_task(self, t):
        if self.ledger is None:
            raise AdmissionDenied("未接入 V2 风控账本，禁止市价循环抢币")
        # Acquire before recovery or hedger startup, not merely before entries:
        # two recovering processes must not hedge the same persisted fills.
        self.ledger.lock_executor(t.task_id)
        self._tasks[t.task_id] = t
        self._approvals.pop(t.task_id, None)
        self._frames.pop(t.task_id, None)

    def _allowance(self, t, batch_usdt=ZERO):
        approval = self._approvals.get(t.task_id)
        if approval is None:
            raise AdmissionDenied("尚未完成启动额度预占")
        consumed = t.spot_notional - approval["baseline"]
        if consumed < ZERO or consumed + batch_usdt > approval["amount"] + D("0.00000001"):
            raise AdmissionDenied("本批超过启动时批准的剩余目标金额")
        if batch_usdt * approval["usd"] > approval["order_limit"]:
            raise AdmissionDenied("本批超过交易所单笔交易限额；不缩量")
        state = self.ledger.snapshot()
        own = next((r for r in state["reservations"] if r["owner"] == t.task_id), None)
        if own is None or D(own["reserved_usd"]) < approval["amount"] * approval["usd"]:
            raise AdmissionDenied("启动时预占额度已失效，停止新增抢币")
        return approval["report"]

    def validate_entry(self, t, spot, perp):
        if self._sampling_owner not in (None, t.task_id):
            raise StaleMarketDataError("其他循环任务正在启动采样，等待采样完成后自动继续")
        cfg = self._cfg()
        if cfg.pause_new_tasks or cfg.reduce_only_mode or self.ledger.snapshot()["reducing"]:
            raise AdmissionDenied("风控状态已变化，停止新增抢币")
        if self.blocked_provider and self.blocked_provider(t.task_id):
            raise ReconciliationPendingError("存在待核对订单或敞口，等待核对通过后自动继续")
        basis = (spot.best_bid.price - perp.best_ask.price) / spot.best_bid.price
        if basis < -cfg.basis_alert_adverse_pct / D("100"):
            raise AdmissionDenied("最新跨腿基差超过不利基差限制")
        if any(not 0 <= now_ms() - b.ts_ms <= 1500 for b in (spot, perp)):
            raise StaleMarketDataError("下单前双腿盘口已过期，等待新鲜行情")
        cached = self._frames.get(t.task_id)
        if t.task_id in self._approvals:
            self._allowance(t)
        elif cached is None or not 0 <= now_ms() - cached[0].ts_ms <= 20000:
            raise AdmissionDenied("下单前 V2 账户快照已过期，未发送订单")

    def validate_execution_basis(self, t, spot_average, perp_ask):
        # Startup may reserve capacity while books are thin. Recheck the actual
        # executable spot VWAP before every order, including after rate waits.
        basis = (spot_average - perp_ask) / spot_average
        if basis < -self._cfg().basis_alert_adverse_pct / D("100"):
            raise AdmissionDenied("实际可执行跨腿基差超过不利基差限制")

    async def prepare(self, t):
        if t.task_id in self._approvals:
            self._allowance(t)
            return
        # Collect the relatively slow account/tier data and the official fee
        # before capturing the books used for this batch's admission.
        t.set_phase("读取 V2 账户、借币利率和官方仓位规则")
        f, usd, _ = await self._frame(t)
        if getattr(t.request, "auto_fit_leverage", True):
            f = await self._fit_leverage(t, f, usd)
        target = next(c for c in f.coins if c.symbol == t.ccy)
        t.entry_fee_rate = max(ZERO, target.fee)

    async def _fit_leverage(self, t, frame, usd):
        """User-authorized tier fitting; never bypass shared risk or raise leverage."""
        amount = max(ZERO, t.request.target_notional_usdt - t.spot_notional)
        planned, shock = startup_plan(
            frame, usd, t.ccy, amount, t.request.max_slippage_bps,
            abs(t.acc.confirmed_net_exposure_base) * next(c for c in frame.coins if c.symbol == t.ccy).px / usd,
        )
        policy = self.ledger.snapshot()["policy"]
        plans = Evaluator(planned, t.ccy, ArbDirection.NEGATIVE, policy).leverage_tier_diagnostics(
            max(amount, shock) * usd,
        )
        setter = getattr(t.gw, "reduce_cross_leverage", None)
        if not plans or setter is None or any(p["recommended_leverage"] is None for p in plans):
            return frame
        async with self._admission_lock:
            cfg = self._cfg()
            if (t.control != "run" or cfg.pause_new_tasks or cfg.reduce_only_mode
                    or self.ledger.snapshot()["reducing"]):
                raise AdmissionDenied("已暂停开仓，未自动调整杠杆")
            if self.blocked_provider and self.blocked_provider(t.task_id):
                raise AdmissionDenied("存在待核对订单，未自动调整杠杆")
            c = next(c for c in frame.coins if c.symbol == t.ccy)
            changes = {"spot_lever" if p["leg"] == "borrow" else "perp_lever": p["recommended_leverage"]
                       for p in plans}
            changed = replace(c, **changes)
            delta = changed.margins(c.debt, c.perp, c.px, c.mark)[1] - c.margins(c.debt, c.perp, c.px, c.mark)[1]
            simulated = replace(
                frame, coins=tuple(changed if coin.symbol == t.ccy else coin for coin in frame.coins),
                imr=frame.imr + delta, available=frame.available - delta,
            )
            if "perp_lever" in changes:
                simulated = replace(simulated, swap_max_size_usd=max(frame.swap_max_size_usd or ZERO, shock * usd))
            simulated, _ = startup_plan(simulated, usd, t.ccy, amount, t.request.max_slippage_bps)
            t.set_phase("模拟目标仓位的杠杆档位与保证金")
            report = await assess(
                t.gw, self.ledger, Simulation(symbol=t.ccy, direction=ArbDirection.NEGATIVE, amount_usdt=amount),
                t.request.max_slippage_bps, preview_owner=t.task_id, frame_snapshot=(simulated, usd),
                market_snipe=True, slice_base=shock * usd / c.px,
                min_apr=cfg.min_conservative_net_apr_pct,
                max_borrow_apr=cfg.max_borrow_apr_pct if cfg.max_borrow_apr_enabled else None,
            )
            if report["reasons"] or report["max_open_usdt"] < amount:
                raise AdmissionDenied(
                    "自动匹配杠杆前的保证金/仓位复核未通过：" + (
                        "；".join(report["reasons"]) or f"最多可批 {report['max_open_usdt']} USDT"
                    )
                )
            applied = []
            for plan in plans:
                if (t.control != "run" or self._cfg().pause_new_tasks or self._cfg().reduce_only_mode
                        or self.ledger.snapshot()["reducing"]):
                    raise AdmissionDenied("任务已暂停，未继续调整杠杆")
                t.set_phase(f"自动匹配 {t.ccy} {plan['leg']} 杠杆档位")
                actual = await setter(
                    base_ccy=t.ccy, perp_symbol=t.perp_symbol, leg=plan["leg"],
                    leverage=plan["recommended_leverage"], expected_current=plan["current_leverage"],
                )
                applied.append(dict(leg=plan["leg"], previous=str(plan["current_leverage"]), confirmed=str(actual)))
                t.rates["leverage_adjustment"] = dict(
                    changes=applied, additional_existing_initial_usd=str(delta), checked_ts_ms=now_ms(),
                )
            self._frames.pop(t.task_id, None)
        # Never approve orders from the simulated frame. Re-read the real
        # account, actual leverage and exchange caps after confirmed settings.
        actual_frame, _, _ = await self._frame(t)
        return actual_frame

    async def wait_entry(self, t):
        while self._sampling_owner not in (None, t.task_id):
            if t.control != "run" or t.hedge_failed:
                return
            await asyncio.sleep(0.02)

    async def _frame(self, t):
        # Briefly fence new entries while collecting an account-wide frame.
        # Independent hedgers keep running so already filled legs can settle.
        async with self._sample_lock:
            self._sampling_owner = t.task_id
            try:
                deadline = now_ms() + 15000
                while any(
                    other.task_id != t.task_id
                    and (other.pending or other.acc.in_flight_hedge_qty_base)
                    for other in self._tasks.values()
                ):
                    if now_ms() > deadline:
                        raise AdmissionDenied("其他任务原订单或对冲尚未终结，启动采样等待超时")
                    await asyncio.sleep(0.02)
                for _ in range(2):
                    released = self.ledger.snapshot()["released"] if self.ledger is not None else 0
                    previous = self._frames.get(t.task_id)
                    if previous is not None and previous[0].ts_ms <= released:
                        self._frames.pop(t.task_id, None)
                    frame = await self._collect_frame(t)
                    if self.ledger is None or released == self.ledger.snapshot()["released"]:
                        return frame
                    self._frames.pop(t.task_id, None)
                raise AdmissionDenied("采样期间其他任务释放预占，请重新评估")
            finally:
                self._sampling_owner = None

    async def _collect_frame(self, t):
        previous = self._frames.get(t.task_id)
        if previous is not None:
            collected = previous[3] if len(previous) > 3 else previous[0].ts_ms
            if 0 <= now_ms() - collected <= 10000 and 0 <= now_ms() - previous[0].ts_ms <= 20000:
                return previous[:3]
        # Refresh only after accepted orders settle. A hedge in progress is never
        # cancelled merely to obtain a prettier account snapshot.
        deadline = now_ms() + 15000
        while t.pending or t.acc.in_flight_hedge_qty_base:
            if t.hedge_failed or now_ms() > deadline:
                raise AdmissionDenied("在途订单未终结，无法更新 V2 风控快照")
            await asyncio.sleep(0.02)
        version = t.activity_version
        committed = t.spot_notional
        (f, usd), funding = await asyncio.gather(
            read_frame(
                t.gw, t.ccy, ArbDirection.NEGATIVE, t.request.max_slippage_bps, market_snipe=True
            ),
            t.gw.get_funding_snapshot(t.perp_symbol),
        )
        if version != t.activity_version:
            raise AdmissionDenied("采样期间本任务成交已变化，暂停等待重新评估")
        if not 0 <= now_ms() - f.ts_ms <= 20000:
            raise AdmissionDenied("V2 账户资料采集耗时过长，快照已过期，未发送订单")
        self._frames[t.task_id] = (f, usd, committed, now_ms())
        t.rates.update(
            funding_rate_pct=str(funding.funding_rate * 100),
            funding_interval_hours=str(funding.interval_hours),
        )
        return f, usd, committed

    async def authorize(self, t, batch_usdt, unhedged_usdt, spot_price, perp_price):
        if self.ledger is None:
            raise AdmissionDenied("未接入 V2 风控账本，禁止市价循环抢币")
        cfg = self._cfg()
        if cfg.pause_new_tasks or cfg.reduce_only_mode:
            raise AdmissionDenied("全局已暂停开仓或处于仅减仓模式")
        if self.blocked_provider and self.blocked_provider(t.task_id):
            raise ReconciliationPendingError("其他任务尚有订单或敞口待核对，等待核对通过后自动继续")
        if t.task_id in self._approvals:
            return self._allowance(t, batch_usdt)
        f, usd, _ = await self._frame(t)
        amount = max(ZERO, t.request.target_notional_usdt - t.spot_notional)
        if batch_usdt > amount or amount <= ZERO:
            raise AdmissionDenied("本批超过剩余目标金额")
        order_limit = f.order_size_cap_usd if f.order_size_cap_usd is not None else f.exchange_cap
        if batch_usdt * usd > order_limit:
            raise AdmissionDenied("本批超过交易所单笔交易限额；不缩量")
        t.entry_fee_rate = max(ZERO, next(c for c in f.coins if c.symbol == t.ccy).fee)
        # Admit all remaining paired principal once. Single-order and physical
        # depth limits apply to each actual batch, not the sum of future batches.
        # With the independent exposure cap disabled, all remaining spot could
        # fill ahead of the hedger: assess that full single-leg shock upfront.
        frame, startup_unhedged = startup_plan(
            f,
            usd,
            t.ccy,
            amount,
            t.request.max_slippage_bps,
            abs(t.acc.confirmed_net_exposure_base) * spot_price,
        )
        startup_unhedged = max(startup_unhedged, unhedged_usdt)
        net_basis = (spot_price - perp_price) / spot_price * D("10000")
        if net_basis < -cfg.basis_alert_adverse_pct * D("100"):
            raise AdmissionDenied("跨腿基差超过全局不利基差限制")
        ev = Evaluator(frame, t.ccy, ArbDirection.NEGATIVE, self.ledger.snapshot()["policy"])
        target = ev.target
        t.entry_fee_rate = max(ZERO, target.fee)
        t.rates.update(
            funding_apr_pct=str(target.funding_apr),
            borrow_apr_pct=str(target.borrow_apr),
            borrow_hourly_pct=str(target.borrow_apr / D("8760")),
            net_apr_pct=str(-target.funding_apr - target.borrow_apr),
            estimated_daily_net_usdt=str(
                t.hedged_notional * (-target.funding_apr - target.borrow_apr) / D("36500")
            ),
            basis_bps=str(net_basis),
            snapshot_ts_ms=f.ts_ms,
        )
        async with self._admission_lock:
            t.set_phase("检查本批次保证金和仓位预算")
            balances = {
                c.symbol: SpotBalanceSnapshot(
                    VenueId.OKX, c.symbol, c.spot, c.spot, c.debt, equity_usd=c.spot * c.px
                )
                for c in f.coins
            }
            positions = [
                PerpPositionSnapshot(
                    VenueId.OKX,
                    c.symbol + "-USDT-SWAP",
                    c.symbol,
                    "USDT",
                    c.perp,
                    mark_price=c.mark / usd,
                    leverage=c.perp_lever,
                )
                for c in f.coins
                if c.perp
            ]
            health = AccountHealth(
                VenueId.OKX,
                f.equity,
                f.available,
                f.mmr,
                f.mm,
                ts_ms=f.ts_ms,
                adjusted_equity_usd=f.equity,
                initial_margin_usd=f.imr,
            )
            verdict = await self.gate.evaluate_open_risk(
                ccy=t.ccy,
                spot_symbol=t.spot_symbol,
                perp_symbol=t.perp_symbol,
                direction=ArbDirection.NEGATIVE,
                planned_notional_usdt=amount,
                single_slice_usdt=startup_unhedged,
                ref_price=spot_price,
                gateway=t.gw,
                health=health,
                balances=balances,
                swap_positions=positions,
                excluding_task_id=t.task_id,
                confirmed_perp_leverage=target.perp_lever,
                confirmed_margin_leverage=target.spot_lever,
                prefer_official_simulation=False,
            )
            if not verdict.allowed or verdict.max_allowed_notional_usdt < amount:
                raise AdmissionDenied(verdict.reason)
            request = Simulation(symbol=t.ccy, direction=ArbDirection.NEGATIVE, amount_usdt=amount)
            t.set_phase("启动时计算全部剩余目标的 V2 风险")
            report = await assess(
                t.gw,
                self.ledger,
                request,
                t.request.max_slippage_bps,
                owner=t.task_id,
                frame_snapshot=(frame, usd),
                market_snipe=True,
                slice_base=startup_unhedged / spot_price,
                min_apr=cfg.min_conservative_net_apr_pct,
                max_borrow_apr=cfg.max_borrow_apr_pct if cfg.max_borrow_apr_enabled else None,
            )
            t.rates["net_apr_pct"] = str(report["net_carry_apr_pct"])
            # Dynamic allowance is local to this invocation. The shared config's
            # 500-USDT cap is unchanged for every existing execution path.
            scoped_cfg = cfg.model_copy(update={"single_exec_max_usdt": amount})
            values = ev.paired_values()
            t.set_phase("启动时预占全部剩余目标额度")
            allowed, reserved, reason = await self.reservations.try_reserve(
                task_id=t.task_id,
                ccy=t.ccy,
                requested_usdt=amount,
                account_equity_usd=f.equity / usd,
                existing_coin_notional_usdt=values.get(t.ccy, ZERO) / usd,
                existing_total_notional_usdt=sum(values.values(), ZERO) / usd,
                risk_cfg=scoped_cfg,
                active_open_count=0,
            )
            if not allowed or reserved < amount:
                raise AdmissionDenied(
                    reason if not allowed else "下一完整批次超出全局仓位预算，不缩量"
                )
            # Re-read mutable switches after asynchronous risk work, immediately
            # before handing the entry back to the trading producer.
            cfg = self._cfg()
            if cfg.pause_new_tasks or cfg.reduce_only_mode or self.ledger.snapshot()["reducing"]:
                raise AdmissionDenied("风控状态已变化，停止新增抢币")
            self._approvals[t.task_id] = dict(
                amount=amount,
                baseline=t.spot_notional,
                usd=usd,
                order_limit=order_limit,
                report=report,
            )
            t.rates.update(
                account_check_mode="startup_only",
                startup_reserved_usdt=str(amount),
                startup_checked_ts_ms=now_ms(),
            )
            return report

    async def preview(self, t, gateway):
        """Read-only evaluation: no claim, executor lock, setting change or order."""
        version = t.activity_version
        amount = max(ZERO, t.request.target_notional_usdt - t.spot_notional)
        f, usd = await read_frame(
            gateway, t.ccy, ArbDirection.NEGATIVE, t.request.max_slippage_bps, market_snipe=True
        )
        c = next(c for c in f.coins if c.symbol == t.ccy)
        frame, startup_unhedged = startup_plan(
            f,
            usd,
            t.ccy,
            amount,
            t.request.max_slippage_bps,
            abs(t.acc.confirmed_net_exposure_base) * c.px / usd,
        )
        cfg = self._cfg()
        report = await assess(
            gateway,
            self.ledger,
            Simulation(symbol=t.ccy, direction=ArbDirection.NEGATIVE, amount_usdt=amount),
            t.request.max_slippage_bps,
            preview_owner=t.task_id,
            frame_snapshot=(frame, usd),
            market_snipe=True,
            slice_base=startup_unhedged * usd / c.px,
            min_apr=cfg.min_conservative_net_apr_pct,
            max_borrow_apr=cfg.max_borrow_apr_pct if cfg.max_borrow_apr_enabled else None,
        )
        # The same global gate is also part of execution admission.
        verdict = await self.gate.evaluate_open_risk(
            ccy=t.ccy,
            spot_symbol=t.spot_symbol,
            perp_symbol=t.perp_symbol,
            direction=ArbDirection.NEGATIVE,
            planned_notional_usdt=amount,
            single_slice_usdt=startup_unhedged,
            ref_price=c.px / usd,
            gateway=gateway,
            health=AccountHealth(
                VenueId.OKX,
                f.equity,
                f.available,
                f.mmr,
                f.mm,
                ts_ms=f.ts_ms,
                adjusted_equity_usd=f.equity,
                initial_margin_usd=f.imr,
            ),
            balances={
                c.symbol: SpotBalanceSnapshot(
                    VenueId.OKX, c.symbol, c.spot, c.spot, c.debt, equity_usd=c.spot * c.px
                )
                for c in f.coins
            },
            swap_positions=[
                PerpPositionSnapshot(
                    VenueId.OKX,
                    c.symbol + "-USDT-SWAP",
                    c.symbol,
                    "USDT",
                    c.perp,
                    mark_price=c.mark / usd,
                    leverage=c.perp_lever,
                )
                for c in f.coins
                if c.perp
            ],
            excluding_task_id=t.task_id,
            confirmed_perp_leverage=c.perp_lever,
            confirmed_margin_leverage=c.spot_lever,
            prefer_official_simulation=False,
        )
        reasons = report["reasons"]
        if not verdict.allowed or verdict.max_allowed_notional_usdt < amount:
            reasons.append(verdict.reason)
        if cfg.pause_new_tasks or cfg.reduce_only_mode or self.ledger.snapshot()["reducing"]:
            reasons.append("全局已暂停开仓或处于仅减仓模式")
        if self.blocked_provider and self.blocked_provider(t.task_id):
            reasons.append("存在待处理订单或敞口")
        if version != t.activity_version or not 0 <= now_ms() - f.ts_ms <= 20000:
            raise AdmissionDenied("评估期间成交或账户快照发生变化，请刷新")
        maximum = min(report["max_open_usdt"], verdict.max_allowed_notional_usdt)
        if not verdict.allowed:
            maximum = ZERO
        report.update(
            task_id=t.task_id,
            execution_mode="market_snipe",
            requested_usdt=amount,
            target_usdt=t.request.target_notional_usdt,
            max_open_usdt=maximum,
            allowed=not reasons and ZERO < amount <= maximum,
            startup_single_leg_usdt=startup_unhedged,
            max_slippage_bps=t.request.max_slippage_bps,
            policy=self.ledger.snapshot()["policy"].model_dump(mode="json"),
            reservations=self.ledger.snapshot()["reservations"],
            auto_enabled=cfg.auto_live_execution_enabled,
            global_total_pct=cfg.total_strategy_max_equity_pct,
        )
        return report

    async def finish(self, t):
        if t.baseline_spot is None:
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
        actual_spot, actual_perp = await asyncio.gather(
            t.gw.get_net_position_base(t.spot_symbol, InstrumentType.MARGIN),
            t.gw.get_net_position_base(t.perp_symbol, InstrumentType.PERP),
        )
        expected_spot = t.baseline_spot + t.acc._maker_signed_base
        expected_perp = t.baseline_perp + t.acc._taker_signed_base
        tol = t.spot_meta.lot_size
        if expected_spot - actual_spot > tol:
            # Cross-account hourly interest is capitalized into cashBal/liab;
            # balance.interest may already be zero. Accept only an exact match
            # to official positive interest debits since the captured baseline.
            getter = getattr(t.gw, "get_interest_accrued", None)
            if getter:
                rows = await getter(t.ccy, limit=100)
                since = t.baseline_ts_ms or t.created_ts_ms
                verified = {}
                for row in rows:
                    if (
                        str(row.get("ccy", "")).upper() == t.ccy
                        and row.get("type") == "2"
                        and row.get("mgnMode") == "cross"
                        and not row.get("instId")
                        and since <= int(row.get("ts", "0")) <= now_ms()
                    ):
                        amount = D(row.get("interest", "0"))
                        if amount > ZERO:
                            verified[(str(row["ts"]), str(row.get("liab")), str(amount))] = amount
                interest = sum(verified.values(), ZERO)
                if abs(expected_spot - actual_spot - interest) <= tol:
                    expected_spot -= interest
                    t.reconciled_interest_base = interest
        if abs(actual_spot - expected_spot) > tol or abs(actual_perp - expected_perp) > tol:
            raise AdmissionDenied("实盘仓位增量与成交账本不一致")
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
            self._frames.clear()
            await self.reservations.release(t.task_id, t.ccy)
            if self.ledger:
                await asyncio.to_thread(self.ledger.release, t.task_id, now_ms())
                self.ledger.unlock_executor(t.task_id)
            self._approvals.pop(t.task_id, None)
            self._tasks.pop(t.task_id, None)
