"""End-to-end regression tests for OKX live execution chain, resume recovery, leverage safety, and error classification."""

import asyncio
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import AppConfig, ExchangeConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    GatewayError,
    InsufficientBorrowError,
    InsufficientFundsError,
    InsufficientMarginError,
    LeverageSetupError,
    PermissionDeniedError,
    PreTradeCheckError,
    RiskAdmissionError,
)
from funding_arb.core.types import (
    FillEvent,
    OrderState,
    PersistedOrderRecord,
    now_ms,
)
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.global_risk import (
    CapitalReservationManager,
    GlobalCapitalRiskGate,
    GlobalRiskConfig,
)
from funding_arb.risk.ledger import RiskLedger
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore


class _MockOkxLiveServer:
    """Stateful mock OKX V5 server driving real OkxExchangeGateway over httpx.MockTransport."""

    def __init__(
        self,
        *,
        bus: AsyncEventBus,
        direction: ArbDirection = ArbDirection.NEGATIVE,
        initial_perp_lever: str = "3",
        initial_margin_lever: str = "3",
        perp_tiers: list[dict[str, str]] | None = None,
        margin_tiers: list[dict[str, str]] | None = None,
        swap_inst_max_lever: str = "20",
        margin_inst_max_lever: str = "10",
        acct_lv: str = "3",
        pos_mode: str = "net_mode",
        auto_loan: bool = True,
        max_loan_base: str = "20",
        borrow_daily_rate: str = "0.0001",
        funding_rate: str = "-0.002",
        spot_bal_eq: str = "0",
        spot_liab: str = "0",
        perp_pos_contracts: str = "0",
        avail_eq_usd: str = "40000",
        total_eq_usd: str = "50000",
        reject_set_leverage: bool = False,
        unconfirmed_set_leverage: bool = False,
        missing_margin_tiers: bool = False,
        missing_perp_tiers: bool = False,
        on_maker_order: Any = None,
    ) -> None:
        self.bus = bus
        self.direction = direction
        self.perp_lever = initial_perp_lever
        self.margin_lever = initial_margin_lever
        self.perp_tiers = (
            []
            if missing_perp_tiers
            else (
                perp_tiers
                or [
                    {"tier": "1", "minSz": "0", "maxSz": "100", "mmr": "0.004", "imr": "0.02", "maxLever": "20"},
                    {"tier": "2", "minSz": "100", "maxSz": "500", "mmr": "0.01", "imr": "0.10", "maxLever": "5"},
                ]
            )
        )
        self.margin_tiers = (
            []
            if missing_margin_tiers
            else (
                margin_tiers
                or [
                    {"tier": "1", "minSz": "0", "maxSz": "1", "mmr": "0.03", "imr": "0.10", "maxLever": "10"},
                    {"tier": "2", "minSz": "1", "maxSz": "10", "mmr": "0.05", "imr": "0.20", "maxLever": "5"},
                ]
            )
        )
        self.swap_inst_max_lever = swap_inst_max_lever
        self.margin_inst_max_lever = margin_inst_max_lever
        self.acct_lv = acct_lv
        self.pos_mode = pos_mode
        self.auto_loan = auto_loan
        self.max_loan_base = max_loan_base
        self.borrow_daily_rate = borrow_daily_rate
        self.funding_rate = funding_rate
        self.spot_bal_eq = Decimal(spot_bal_eq)
        self.spot_liab = Decimal(spot_liab)
        self.perp_pos_contracts = Decimal(perp_pos_contracts)
        self.avail_eq_usd = str(avail_eq_usd)
        self.total_eq_usd = str(total_eq_usd)
        self.reject_set_leverage = reject_set_leverage
        self.unconfirmed_set_leverage = unconfirmed_set_leverage
        self.on_maker_order = on_maker_order

        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.set_leverage_posts: list[dict[str, Any]] = []
        self.placed_orders: list[dict[str, Any]] = []
        self.orders_by_cid: dict[str, dict[str, Any]] = {}
        self.fills_by_ord_id: dict[str, list[dict[str, Any]]] = {}
        self._ord_seq = 0
        self._fill_seq = 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        params = dict(request.url.params)
        body: dict[str, Any] = {}
        if request.content:
            with_body = json.loads(request.content.decode("utf-8"))
            if isinstance(with_body, dict):
                body = with_body
        self.calls.append((request.method, path, body if request.method == "POST" else params))
        ts = str(now_ms())

        if path == "/api/v5/public/instruments":
            inst_type = params.get("instType", "")
            if inst_type == "SPOT":
                return httpx.Response(
                    200,
                    json={
                        "code": "0",
                        "data": [
                            {
                                "instType": "SPOT",
                                "instId": "BTC-USDT",
                                "baseCcy": "BTC",
                                "quoteCcy": "USDT",
                                "tickSz": "0.1",
                                "lotSz": "0.001",
                                "minSz": "0.001",
                                "minAmt": "5",
                                "maxLmtSz": "100",
                                "maxMktSz": "1000000",
                                "state": "live",
                            }
                        ],
                    },
                )
            if inst_type == "MARGIN":
                return httpx.Response(
                    200,
                    json={
                        "code": "0",
                        "data": [
                            {
                                "instType": "MARGIN",
                                "instId": "BTC-USDT",
                                "baseCcy": "BTC",
                                "quoteCcy": "USDT",
                                "tickSz": "0.1",
                                "lotSz": "0.001",
                                "minSz": "0.001",
                                "minAmt": "5",
                                "lever": self.margin_inst_max_lever,
                                "state": "live",
                            }
                        ],
                    },
                )
            if inst_type == "SWAP":
                return httpx.Response(
                    200,
                    json={
                        "code": "0",
                        "data": [
                            {
                                "instType": "SWAP",
                                "instId": "BTC-USDT-SWAP",
                                "ctValCcy": "BTC",
                                "settleCcy": "USDT",
                                "ctType": "linear",
                                "ctVal": "0.01",
                                "tickSz": "0.1",
                                "lotSz": "1",
                                "minSz": "1",
                                "maxLmtSz": "10000",
                                "maxMktSz": "10000",
                                "lever": self.swap_inst_max_lever,
                                "state": "live",
                            }
                        ],
                    },
                )

        if path == "/api/v5/market/books":
            inst_id = params.get("instId", "")
            if inst_id == "BTC-USDT":
                return httpx.Response(
                    200,
                    json={
                        "code": "0",
                        "data": [
                            {
                                "bids": [["1000.0", "10", "0", "1"]],
                                "asks": [["1000.1", "10", "0", "1"]],
                                "ts": ts,
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "bids": [["1000.5", "1000", "0", "1"]],
                            "asks": [["1000.6", "1000", "0", "1"]],
                            "ts": ts,
                        }
                    ],
                },
            )

        if path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "acctLv": self.acct_lv,
                            "posMode": self.pos_mode,
                            "autoLoan": self.auto_loan,
                            "uid": "u-live-1",
                        }
                    ],
                },
            )

        if path == "/api/v5/account/risk-state":
            return httpx.Response(200, json={"code": "0", "data": [{}]})

        if path == "/api/v5/account/balance":
            details: list[dict[str, Any]] = [
                {
                    "ccy": "USDT",
                    "cashBal": self.total_eq_usd,
                    "eq": self.total_eq_usd,
                    "availBal": self.avail_eq_usd,
                    "availEq": self.avail_eq_usd,
                    "liab": "0",
                    "interest": "0",
                    "ordFrozen": "0",
                }
            ]
            if self.spot_bal_eq != Decimal("0") or self.spot_liab != Decimal("0"):
                details.append(
                    {
                        "ccy": "BTC",
                        "cashBal": str(self.spot_bal_eq + self.spot_liab),
                        "eq": str(self.spot_bal_eq),
                        "availBal": str(max(Decimal("0"), self.spot_bal_eq)),
                        "liab": str(self.spot_liab),
                        "interest": "0",
                        "ordFrozen": "0",
                    }
                )
            has_pos = self.perp_pos_contracts != Decimal("0") or self.spot_liab > Decimal("0")
            imr = Decimal("200") if has_pos else Decimal("0")
            mmr = Decimal("100") if has_pos else Decimal("0")
            mgn_ratio = "500" if has_pos else ""
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": self.total_eq_usd,
                            "adjEq": self.total_eq_usd,
                            "availEq": self.avail_eq_usd,
                            "imr": str(imr),
                            "mmr": str(mmr),
                            "mgnRatio": mgn_ratio,
                            "ordFroz": "0",
                            "isoEq": "0",
                            "uTime": ts,
                            "details": details,
                        }
                    ],
                },
            )

        if path == "/api/v5/account/positions":
            rows = []
            if self.perp_pos_contracts != Decimal("0"):
                rows.append(
                    {
                        "instId": "BTC-USDT-SWAP",
                        "instType": "SWAP",
                        "mgnMode": "cross",
                        "posSide": "net",
                        "pos": str(self.perp_pos_contracts),
                        "avgPx": "1000",
                        "markPx": "1000",
                        "upl": "0",
                        "lever": self.perp_lever,
                        "imr": "50",
                        "mmr": "10",
                        "uTime": ts,
                    }
                )
            return httpx.Response(200, json={"code": "0", "data": rows})

        if path == "/api/v5/public/position-tiers":
            if params.get("instType") == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": self.perp_tiers})
            if params.get("instType") == "MARGIN":
                return httpx.Response(200, json={"code": "0", "data": self.margin_tiers})

        if path == "/api/v5/account/leverage-info":
            if "instId" in params:
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"instId": params["instId"], "lever": self.perp_lever, "mgnMode": "cross"}]},
                )
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"ccy": params.get("ccy", "BTC"), "lever": self.margin_lever, "mgnMode": "cross"}]},
            )

        if path == "/api/v5/account/set-leverage":
            self.set_leverage_posts.append(body)
            if self.reject_set_leverage:
                return httpx.Response(
                    200,
                    json={"code": "51000", "msg": "Exceeds max leverage tier", "data": []},
                )
            if not self.unconfirmed_set_leverage:
                if "instId" in body:
                    self.perp_lever = str(body["lever"])
                elif "ccy" in body:
                    self.margin_lever = str(body["lever"])
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"lever": str(body.get("lever")), "mgnMode": "cross"}]},
            )

        if path == "/api/v5/account/interest-limits":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "records": [
                                {
                                    "ccy": "BTC",
                                    "rate": self.borrow_daily_rate,
                                    "availLoan": self.max_loan_base,
                                    "loanQuota": self.max_loan_base,
                                    "surplusLmt": self.max_loan_base,
                                    "usedLmt": "0",
                                }
                            ]
                        }
                    ],
                },
            )

        if path == "/api/v5/market/index-tickers":
            inst_id = params.get("instId", "")
            px = "1" if inst_id == "USDT-USD" else "1000"
            return httpx.Response(200, json={"code": "0", "data": [{"instId": inst_id, "idxPx": px, "ts": ts}]})

        if path == "/api/v5/public/mark-price":
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "markPx": "1000", "ts": ts}]})

        if path == "/api/v5/public/discount-rate-interest-free-quota":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "ccy": params.get("ccy", "BTC"),
                            "details": [{"tier": "1", "minAmt": "0", "maxAmt": "", "discountRate": "0.95"}],
                        }
                    ],
                },
            )

        if path == "/api/v5/account/trade-fee":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"taker": "-0.0005", "takerU": "-0.0005", "maker": "-0.0002"}]},
            )

        if path == "/api/v5/public/funding-rate":
            now_i = int(ts)
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instId": "BTC-USDT-SWAP",
                            "fundingRate": self.funding_rate,
                            "nextFundingRate": self.funding_rate,
                            "fundingTime": str(now_i + 3600_000),
                            "nextFundingTime": str(now_i + 32400_000),
                            "prevFundingTime": str(now_i - 28800_000),
                            "ts": ts,
                        }
                    ],
                },
            )

        if path == "/api/v5/trade/orders-pending":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        o
                        for o in self.orders_by_cid.values()
                        if o["state"] in {"live", "partially_filled"}
                    ],
                },
            )

        if path == "/api/v5/trade/orders-algo-pending":
            return httpx.Response(200, json={"code": "0", "data": []})

        if path == "/api/v5/account/max-size":
            if params.get("instId") == "BTC-USDT-SWAP":
                return httpx.Response(
                    200, json={"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "maxBuy": "10000", "maxSell": "10000"}]}
                )
            return httpx.Response(
                200, json={"code": "0", "data": [{"instId": "BTC-USDT", "maxBuy": "100", "maxSell": "100000"}]}
            )

        if path == "/api/v5/account/max-loan":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [{"instId": "BTC-USDT", "side": "sell", "maxLoan": self.max_loan_base}],
                },
            )

        if path == "/api/v5/trade/order" and request.method == "POST":
            self._ord_seq += 1
            ord_id = f"okx-ord-{self._ord_seq}"
            cid = str(body.get("clOrdId") or f"cid-{self._ord_seq}")
            inst_id = str(body.get("instId") or "")
            side = str(body.get("side") or "buy")
            ord_type = str(body.get("ordType") or "limit")
            sz_str = str(body.get("sz") or "0")
            px_str = str(body.get("px") or "1000")
            is_taker = ord_type in {"market", "ioc"}
            row = {
                "instId": inst_id,
                "clOrdId": cid,
                "ordId": ord_id,
                "side": side,
                "ordType": ord_type,
                "px": px_str,
                "sz": sz_str,
                "accFillSz": sz_str if is_taker else "0",
                "avgPx": px_str if is_taker else "0",
                "state": "filled" if is_taker else "live",
                "fee": "-0.01" if is_taker else "0",
                "feeCcy": "USDT",
                "cTime": ts,
                "uTime": ts,
            }
            self.orders_by_cid[cid] = row
            self.placed_orders.append(body)
            if is_taker:
                qty_base = Decimal(sz_str) * (Decimal("0.01") if inst_id.endswith("-SWAP") else Decimal("1"))
                if inst_id.endswith("-SWAP"):
                    contracts = Decimal(sz_str)
                    self.perp_pos_contracts += contracts if side == "buy" else -contracts
                else:
                    self.spot_bal_eq += qty_base if side == "buy" else -qty_base
                    if side == "buy" and self.spot_liab > Decimal("0"):
                        self.spot_liab = max(Decimal("0"), self.spot_liab - qty_base)
                self._fill_seq += 1
                self.fills_by_ord_id[ord_id] = [
                    {
                        "tradeId": f"t-{self._fill_seq}",
                        "ordId": ord_id,
                        "clOrdId": cid,
                        "instId": inst_id,
                        "side": side,
                        "fillPx": px_str,
                        "fillSz": sz_str,
                        "fee": "-0.01",
                        "feeCcy": "USDT",
                        "execType": "T",
                        "ts": ts,
                    }
                ]
            else:
                if callable(self.on_maker_order):
                    self.on_maker_order(self, row)
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"clOrdId": cid, "ordId": ord_id, "sCode": "0"}]},
            )

        if path == "/api/v5/trade/cancel-order" and request.method == "POST":
            cid = str(body.get("clOrdId") or "")
            row = self.orders_by_cid.get(cid)
            if row and row["state"] in {"live", "partially_filled"}:
                row["state"] = "canceled"
                row["uTime"] = ts
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"clOrdId": cid, "ordId": row["ordId"] if row else "", "sCode": "0"}]},
            )

        if path == "/api/v5/trade/order" and request.method == "GET":
            cid = params.get("clOrdId", "")
            row = self.orders_by_cid.get(cid)
            return httpx.Response(200, json={"code": "0", "data": [row] if row else []})

        if path == "/api/v5/trade/fills":
            ord_id = params.get("ordId", "")
            return httpx.Response(200, json={"code": "0", "data": self.fills_by_ord_id.get(ord_id, [])})

        raise AssertionError(f"Unhandled mock OKX call: {request.method} {path} params={params} body={body}")

    def emit_maker_fill(self, cid: str, qty_base: Decimal, price: Decimal) -> None:
        row = self.orders_by_cid[cid]
        ord_id = row["ordId"]
        row["accFillSz"] = str(Decimal(row["accFillSz"]) + qty_base)
        row["avgPx"] = str(price)
        if Decimal(row["accFillSz"]) >= Decimal(row["sz"]):
            row["state"] = "filled"
        else:
            row["state"] = "partially_filled"
        side = OrderSide(row["side"])
        if side == OrderSide.BUY:
            self.spot_bal_eq += qty_base
        else:
            self.spot_bal_eq -= qty_base
            self.spot_liab += qty_base
        self._fill_seq += 1
        trade_id = f"fill-{self._fill_seq}"
        ts = now_ms()
        self.fills_by_ord_id.setdefault(ord_id, []).append(
            {
                "tradeId": trade_id,
                "ordId": ord_id,
                "clOrdId": cid,
                "instId": row["instId"],
                "side": row["side"],
                "fillPx": str(price),
                "fillSz": str(qty_base),
                "fee": "-0.01",
                "feeCcy": "USDT",
                "execType": "M",
                "ts": str(ts),
            }
        )
        inst_type = InstrumentType.MARGIN if self.direction == ArbDirection.NEGATIVE else InstrumentType.SPOT
        loop = asyncio.get_running_loop()

        async def _push() -> None:
            await self.bus.publish(
                FillEvent(
                    fill_id=trade_id,
                    client_order_id=cid,
                    exchange_order_id=ord_id,
                    venue=VenueId.OKX,
                    symbol="BTC-USDT",
                    inst_type=inst_type,
                    leg_type=LegType.SPOT,
                    leg_role=LegRole.MAKER,
                    side=side,
                    fill_price=price,
                    fill_qty_base=qty_base,
                    fee=Decimal("0.01"),
                    fee_ccy="USDT",
                    is_maker=True,
                    ts_ms=ts,
                )
            )
            await self.bus.publish(
                OrderState(
                    client_order_id=cid,
                    exchange_order_id=ord_id,
                    venue=VenueId.OKX,
                    symbol="BTC-USDT",
                    inst_type=inst_type,
                    side=side,
                    order_type=OrderType.POST_ONLY,
                    price=Decimal(row["px"]),
                    qty_base=Decimal(row["sz"]),
                    filled_qty_base=Decimal(row["accFillSz"]),
                    avg_fill_price=price,
                    fee_paid=Decimal("0.01"),
                    fee_ccy="USDT",
                    status=(
                        OrderStatus.FILLED if row["state"] == "filled" else OrderStatus.PARTIALLY_FILLED
                    ),
                    created_ts_ms=int(row["cTime"]),
                    updated_ts_ms=ts,
                )
            )

        loop.create_task(_push())


def _stub_ws_for_gateway(gw: OkxExchangeGateway) -> None:
    async def _sub_books(*args: Any, **kwargs: Any) -> None:
        ev = asyncio.Event()
        ev.set()
        gw.ws._public_ws = object()
        gw.ws._public_ack_events[("books", "mock")] = ev

    async def _sub_orders(*args: Any, **kwargs: Any) -> None:
        ev = asyncio.Event()
        ev.set()
        gw.ws._private_authed = True
        gw.ws._private_ack_events[("orders", "mock")] = ev

    async def _stop(*args: Any, **kwargs: Any) -> None:
        return None

    gw.ws.subscribe_books = _sub_books  # type: ignore[method-assign]
    gw.ws.subscribe_orders = _sub_orders  # type: ignore[method-assign]
    gw.ws.stop = _stop  # type: ignore[method-assign]


def _make_live_okx_config(
    *,
    db_path: Path,
    task_id: str,
    direction: ArbDirection,
    auto_apply_open_leverage: bool = True,
    target_notional_usdt: str = "200",
    single_slice_usdt: str = "200",
    leverage: int = 10,
    margin_leverage: int = 10,
) -> AppConfig:
    return AppConfig.model_validate(
        {
            "system": {
                "env": "live",
                "state_db_path": str(db_path),
                "reconcile_interval_sec": 5.0,
            },
            "exchange": {
                "venue": "okx",
                "account_mode": "unified_multi_ccy",
                "margin_mode": "cross",
                "leverage": leverage,
                "margin_leverage": margin_leverage,
                "auto_apply_open_leverage": auto_apply_open_leverage,
                "pos_mode": "net",
            },
            "task": {
                "task_id": task_id,
                "symbol_base": "BTC",
                "symbol_quote": "USDT",
                "spot_symbol": "BTC-USDT",
                "perp_symbol": "BTC-USDT-SWAP",
                "direction": direction.value,
                "action": "open",
                "target_notional_usdt": target_notional_usdt,
                "maker_leg": "spot",
            },
            "quoting": {
                "pricing_mode": "inside_spread",
                "post_only": True,
                "single_slice_usdt": single_slice_usdt,
                "min_acceptable_basis_bps": "-20",
            },
            "hedging": {
                "hedge_threshold_usdt": "50",
                "max_unhedged_sec": 5.0,
                "taker_order_type": "market",
                "max_slippage_bps": "20",
            },
            "risk": {
                "hard_max_unhedged_usdt": "1000",
                "min_margin_ratio": None,
                "min_net_funding_apr_pct": "5.0",
            },
        }
    )


@pytest.mark.parametrize(
    ("direction", "auto_lev"),
    [
        (ArbDirection.POSITIVE, True),
        (ArbDirection.POSITIVE, False),
        (ArbDirection.NEGATIVE, True),
        (ArbDirection.NEGATIVE, False),
    ],
)
def test_okx_live_full_open_execution_chain(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    direction: ArbDirection,
    auto_lev: bool,
) -> None:
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "okx-risk.sqlite3"))
    RiskLedger(tmp_path / "okx-risk.sqlite3")

    async def _run() -> None:
        bus = AsyncEventBus()

        def _on_maker(srv: _MockOkxLiveServer, row: dict[str, Any]) -> None:
            srv.emit_maker_fill(row["clOrdId"], Decimal(row["sz"]), Decimal(row["px"]))

        srv = _MockOkxLiveServer(
            bus=bus,
            direction=direction,
            funding_rate="0.002" if direction == ArbDirection.POSITIVE else "-0.002",
            initial_perp_lever="3",
            initial_margin_lever="3",
            on_maker_order=_on_maker,
        )
        cfg = _make_live_okx_config(
            db_path=tmp_path / "state.sqlite3",
            task_id=f"live-{direction.value}-{auto_lev}",
            direction=direction,
            auto_apply_open_leverage=auto_lev,
        )
        creds = ExchangeCredentials("k", "s", "p", simulated=False)
        gw = OkxExchangeGateway(
            cfg.exchange,
            creds,
            bus,
            http_transport=httpx.MockTransport(srv.handler),
        )
        _stub_ws_for_gateway(gw)
        store = SqliteStateStore(cfg.system.state_db_path)
        engine = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store,
            tick_interval_sec=0.02,
            tail_sweep_wait_timeout_sec=1.0,
        )
        await asyncio.wait_for(engine.start(), timeout=5.0)
        if direction == ArbDirection.NEGATIVE:
            assert engine.fsm.state == TaskState.HALTED
            assert "最小下单" in engine.last_state_reason
            assert not cfg.task.is_target_filled(engine.accumulator.gross_maker_filled_base,
                                                 engine.accumulator.maker_filled_notional_usdt)
        else:
            assert engine.fsm.state == TaskState.COMPLETED
        assert abs(engine.accumulator.confirmed_net_exposure_base) < Decimal("0.01")

        if auto_lev:
            if direction == ArbDirection.POSITIVE:
                assert len(srv.set_leverage_posts) == 1
                assert srv.set_leverage_posts[0] == {
                    "instId": "BTC-USDT-SWAP",
                    "lever": "10",
                    "mgnMode": "cross",
                }
                assert engine.confirmed_perp_leverage == Decimal("10")
                assert engine.confirmed_margin_leverage is None
            else:
                assert len(srv.set_leverage_posts) == 2
                assert engine.confirmed_perp_leverage == Decimal("10")
                assert engine.confirmed_margin_leverage == Decimal("10")
        else:
            assert srv.set_leverage_posts == []
            assert engine.confirmed_perp_leverage == Decimal("3")
            if direction == ArbDirection.NEGATIVE:
                assert engine.confirmed_margin_leverage == Decimal("3")
            else:
                assert engine.confirmed_margin_leverage is None

        # Verify ordering: account/config & interest-limits before set-leverage, set-leverage before trade/order
        paths = [c[1] for c in srv.calls]
        first_order_idx = paths.index("/api/v5/trade/order")
        assert paths.index("/api/v5/account/config") < first_order_idx
        if direction == ArbDirection.NEGATIVE:
            assert paths.index("/api/v5/account/interest-limits") < first_order_idx
        if auto_lev:
            set_idx = paths.index("/api/v5/account/set-leverage")
            assert paths.index("/api/v5/account/config") < set_idx < first_order_idx
            if direction == ArbDirection.NEGATIVE:
                assert paths.index("/api/v5/account/interest-limits") < set_idx

        await store.close()

    asyncio.run(_run())


@pytest.mark.parametrize("auto_lev", [True, False])
def test_okx_live_negative_resume_partial_and_unhedged_recovery(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    auto_lev: bool,
) -> None:
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "okx-risk-resume.sqlite3"))

    async def _run() -> None:
        db_path = tmp_path / "state.sqlite3"
        cfg = _make_live_okx_config(
            db_path=db_path,
            task_id=f"live-resume-{auto_lev}",
            direction=ArbDirection.NEGATIVE,
            auto_apply_open_leverage=auto_lev,
            target_notional_usdt="200",
            single_slice_usdt="200",
        )
        store = SqliteStateStore(db_path)
        await store.initialize()
        await store.save_task_config(
            cfg.task.task_id,
            cfg.model_dump_json(),
            state=TaskState.RUNNING,
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
        )
        await store.save_task_baseline(
            cfg.task.task_id,
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
            baseline_spot_base=Decimal("0"),
            baseline_perp_base=Decimal("0"),
        )
        # Seed a prior 0.1 BTC Maker fill + 0.1 BTC Taker hedge (100 USDT filled of 200 USDT target)
        mkr_cid = "mkr_seed_1"
        tkr_cid = "tkr_seed_1"
        await store.save_order_record(
            PersistedOrderRecord(
                task_id=cfg.task.task_id,
                order=OrderState(
                    client_order_id=mkr_cid,
                    exchange_order_id="ex-mkr-1",
                    venue=VenueId.OKX,
                    symbol="BTC-USDT",
                    inst_type=InstrumentType.MARGIN,
                    side=OrderSide.SELL,
                    order_type=OrderType.POST_ONLY,
                    price=Decimal("1000"),
                    qty_base=Decimal("0.1"),
                    filled_qty_base=Decimal("0.1"),
                    avg_fill_price=Decimal("1000"),
                    status=OrderStatus.FILLED,
                    created_ts_ms=1000,
                    updated_ts_ms=1000,
                ),
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                purpose=OrderPurpose.MAKER,
            )
        )
        await store.save_fill(
            cfg.task.task_id,
            FillEvent(
                fill_id="seed-f1",
                client_order_id=mkr_cid,
                exchange_order_id="ex-mkr-1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                side=OrderSide.SELL,
                fill_price=Decimal("1000"),
                fill_qty_base=Decimal("0.1"),
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=True,
                ts_ms=1000,
            ),
        )
        await store.save_fill(
            cfg.task.task_id,
            FillEvent(
                fill_id="seed-f2",
                client_order_id=tkr_cid,
                exchange_order_id="ex-tkr-1",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                side=OrderSide.BUY,
                fill_price=Decimal("1000"),
                fill_qty_base=Decimal("0.1"),
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=False,
                ts_ms=1001,
            ),
        )

        bus = AsyncEventBus()

        def _on_maker(srv: _MockOkxLiveServer, row: dict[str, Any]) -> None:
            srv.emit_maker_fill(row["clOrdId"], Decimal(row["sz"]), Decimal(row["px"]))

        srv = _MockOkxLiveServer(
            bus=bus,
            direction=ArbDirection.NEGATIVE,
            spot_bal_eq=Decimal("-0.1"),
            spot_liab=Decimal("0.1"),
            perp_pos_contracts=Decimal("10"),  # 10 * 0.01 = 0.1 BTC
            on_maker_order=_on_maker,
        )
        creds = ExchangeCredentials("k", "s", "p", simulated=False)
        gw = OkxExchangeGateway(
            cfg.exchange,
            creds,
            bus,
            http_transport=httpx.MockTransport(srv.handler),
        )
        _stub_ws_for_gateway(gw)
        engine = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store,
            tick_interval_sec=0.02,
            tail_sweep_wait_timeout_sec=1.0,
        )
        await asyncio.wait_for(engine.start(), timeout=5.0)
        assert engine.fsm.state == TaskState.HALTED
        assert "最小下单" in engine.last_state_reason
        assert not cfg.task.is_target_filled(engine.accumulator.gross_maker_filled_base,
                                             engine.accumulator.maker_filled_notional_usdt)
        # The last unhedgeable fraction stays unfilled.
        assert Decimal("0.19") <= engine.accumulator.gross_maker_filled_base <= Decimal("0.2")
        assert abs(engine.accumulator.confirmed_net_exposure_base) < Decimal("0.01")
        assert srv.set_leverage_posts == []
        assert engine.confirmed_perp_leverage == Decimal("3")
        assert engine.confirmed_margin_leverage == Decimal("3")
        await store.close()

    asyncio.run(_run())


def test_okx_live_resume_precheck_failure_unwinds_existing_exposure_and_target_reached_skips_borrow_block(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "okx-risk-rec.sqlite3"))

    async def _run_unwind_on_lev_fail() -> None:
        db_path = tmp_path / "rec1.sqlite3"
        cfg = _make_live_okx_config(
            db_path=db_path,
            task_id="rec-lev-fail",
            direction=ArbDirection.NEGATIVE,
            auto_apply_open_leverage=True,
            target_notional_usdt="200",
        )
        store = SqliteStateStore(db_path)
        await store.initialize()
        await store.save_task_config(
            cfg.task.task_id, cfg.model_dump_json(), state=TaskState.RUNNING,
            venue=VenueId.OKX, spot_symbol="BTC-USDT", perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE, action=ArbAction.OPEN, maker_leg=LegType.SPOT,
        )
        await store.save_task_baseline(
            cfg.task.task_id, venue=VenueId.OKX, spot_symbol="BTC-USDT", perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE, action=ArbAction.OPEN, maker_leg=LegType.SPOT,
            baseline_spot_base=Decimal("0"), baseline_perp_base=Decimal("0"),
        )
        # Seed unhedged short spot -0.1 BTC (no perp hedge yet)
        await store.save_fill(
            cfg.task.task_id,
            FillEvent(
                fill_id="unhedged-f1",
                client_order_id="mkr-unhedged",
                exchange_order_id="ex-uh-1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                side=OrderSide.SELL,
                fill_price=Decimal("1000"),
                fill_qty_base=Decimal("0.1"),
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=True,
                ts_ms=1000,
            ),
        )
        bus = AsyncEventBus()
        srv = _MockOkxLiveServer(
            bus=bus,
            direction=ArbDirection.NEGATIVE,
            spot_bal_eq=Decimal("-0.1"),
            spot_liab=Decimal("0.1"),
            missing_margin_tiers=True,  # Causes LeverageSetupError on resume!
        )
        gw = OkxExchangeGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv.handler),
        )
        _stub_ws_for_gateway(gw)
        engine = ArbitrageExecutionEngine(
            cfg, gw, bus, state_store=store, tick_interval_sec=0.02, emergency_wait_timeout_sec=0.2
        )
        await asyncio.wait_for(engine.start(), timeout=5.0)
        assert engine.fsm.state == TaskState.HALTED
        assert engine.last_error_category == "leverage_setup_failed"
        assert "recovery_blocked_by_pre_trade" in engine.last_state_reason
        # Must NOT have placed any arbmaker; MUST have unwound the 0.1 BTC short spot
        tags = [o.get("tag") for o in srv.placed_orders]
        assert "arbmaker" not in tags
        assert "arbunwind" in tags
        assert engine.accumulator.confirmed_net_exposure_base == Decimal("0")
        await store.close()

    async def _run_target_reached_zero_borrow() -> None:
        db_path = tmp_path / "rec2.sqlite3"
        cfg = _make_live_okx_config(
            db_path=db_path,
            task_id="rec-target-reached",
            direction=ArbDirection.NEGATIVE,
            auto_apply_open_leverage=True,
            target_notional_usdt="100",
        )
        store = SqliteStateStore(db_path)
        await store.initialize()
        await store.save_task_config(
            cfg.task.task_id, cfg.model_dump_json(), state=TaskState.RUNNING,
            venue=VenueId.OKX, spot_symbol="BTC-USDT", perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE, action=ArbAction.OPEN, maker_leg=LegType.SPOT,
        )
        await store.save_task_baseline(
            cfg.task.task_id, venue=VenueId.OKX, spot_symbol="BTC-USDT", perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE, action=ArbAction.OPEN, maker_leg=LegType.SPOT,
            baseline_spot_base=Decimal("0"), baseline_perp_base=Decimal("0"),
        )
        # Maker target (100 USDT) already reached, Taker hedge still needed!
        await store.save_fill(
            cfg.task.task_id,
            FillEvent(
                fill_id="full-mkr-f1",
                client_order_id="mkr-full",
                exchange_order_id="ex-full-1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                side=OrderSide.SELL,
                fill_price=Decimal("1000"),
                fill_qty_base=Decimal("0.1"),
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=True,
                ts_ms=1000,
            ),
        )
        bus = AsyncEventBus()
        srv = _MockOkxLiveServer(
            bus=bus,
            direction=ArbDirection.NEGATIVE,
            spot_bal_eq=Decimal("-0.1"),
            spot_liab=Decimal("0.1"),
            max_loan_base="0",  # Zero borrow left should NOT block tail-sweep hedge!
        )
        gw = OkxExchangeGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv.handler),
        )
        _stub_ws_for_gateway(gw)
        engine = ArbitrageExecutionEngine(
            cfg, gw, bus, state_store=store, tick_interval_sec=0.02, tail_sweep_wait_timeout_sec=1.0
        )
        await asyncio.wait_for(engine.start(), timeout=5.0)
        assert engine.fsm.state == TaskState.COMPLETED
        assert abs(engine.accumulator.confirmed_net_exposure_base) < Decimal("0.01")
        assert srv.set_leverage_posts == []  # No new Maker opens -> skipped leverage mutation
        assert [o.get("tag") for o in srv.placed_orders] == ["arbtaker"]
        await store.close()

    asyncio.run(_run_unwind_on_lev_fail())
    asyncio.run(_run_target_reached_zero_borrow())


def test_okx_auto_leverage_tiers_planned_size_and_fail_closed_gate() -> None:
    async def _run() -> None:
        bus = AsyncEventBus()
        # Case A: Current perp in tier 1 (95 contracts <= 100), planned +0.2 BTC (+20 contracts) -> 115 contracts (tier 2 maxLever=5)
        # Current margin debt in tier 1 (0.8 <= 1.0), planned +0.5 BTC -> 1.3 BTC (tier 2 maxLever=5)
        srv_a = _MockOkxLiveServer(
            bus=bus,
            perp_pos_contracts="95",
            spot_liab="0.8",
            initial_perp_lever="3",
            initial_margin_lever="3",
        )
        gw_a = OkxExchangeGateway(
            ExchangeConfig(),
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv_a.handler),
        )
        await gw_a.connect()
        res_a = await gw_a.ensure_open_cross_leverage(
            base_ccy="BTC",
            perp_symbol="BTC-USDT-SWAP",
            target_perp_leverage=10,
            target_margin_leverage=10,
            include_margin=True,
            planned_add_base_qty=Decimal("0.5"),
            perp_contract_val=Decimal("0.01"),
        )
        assert res_a == {"perp": 5, "margin": 4}
        await gw_a.close()

        # Case B: Instrument ceiling (5x SWAP, 3x MARGIN) lower than tier max (20x / 10x)
        srv_b = _MockOkxLiveServer(
            bus=bus,
            swap_inst_max_lever="5",
            margin_inst_max_lever="3",
            initial_perp_lever="2",
            initial_margin_lever="2",
        )
        gw_b = OkxExchangeGateway(
            ExchangeConfig(),
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv_b.handler),
        )
        await gw_b.connect()
        res_b = await gw_b.ensure_open_cross_leverage(
            base_ccy="BTC",
            perp_symbol="BTC-USDT-SWAP",
            target_perp_leverage=10,
            target_margin_leverage=10,
            include_margin=True,
            planned_add_base_qty=Decimal("0.1"),
            perp_contract_val=Decimal("0.01"),
        )
        assert res_b == {"perp": 5, "margin": 3}
        await gw_b.close()

        # Case C: Planned size exceeds highest published tier -> LeverageSetupError, zero POSTs
        srv_c = _MockOkxLiveServer(bus=bus, perp_pos_contracts="490")
        gw_c = OkxExchangeGateway(
            ExchangeConfig(),
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv_c.handler),
        )
        await gw_c.connect()
        with pytest.raises(LeverageSetupError, match="最高风险阶梯上限"):
            await gw_c.ensure_open_cross_leverage(
                base_ccy="BTC",
                perp_symbol="BTC-USDT-SWAP",
                target_perp_leverage=10,
                include_margin=False,
                planned_add_base_qty=Decimal("0.5"),  # +50 contracts -> 540 > 500
                perp_contract_val=Decimal("0.01"),
            )
        assert srv_c.set_leverage_posts == []
        await gw_c.close()

        # Case D: Missing MARGIN tiers when include_margin=True -> LeverageSetupError (never silently passes)
        srv_d = _MockOkxLiveServer(bus=bus, missing_margin_tiers=True)
        gw_d = OkxExchangeGateway(
            ExchangeConfig(),
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv_d.handler),
        )
        await gw_d.connect()
        with pytest.raises(LeverageSetupError, match="缺少 OKX 借币保证金阶梯"):
            await gw_d.ensure_open_cross_leverage(
                base_ccy="BTC",
                perp_symbol="BTC-USDT-SWAP",
                target_perp_leverage=10,
                target_margin_leverage=10,
                include_margin=True,
            )
        await gw_d.close()

        # Case E: set-leverage POST succeeds but re-query leverage-info remains 3x -> LeverageSetupError
        srv_e = _MockOkxLiveServer(
            bus=bus, initial_perp_lever="3", unconfirmed_set_leverage=True
        )
        gw_e = OkxExchangeGateway(
            ExchangeConfig(),
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv_e.handler),
        )
        await gw_e.connect()
        with pytest.raises(LeverageSetupError, match="未确认"):
            await gw_e.ensure_open_cross_leverage(
                base_ccy="BTC",
                perp_symbol="BTC-USDT-SWAP",
                target_perp_leverage=10,
                include_margin=False,
            )
        await gw_e.close()

        # Case F: GlobalCapitalRiskGate must use confirmed leverage (2x/2x) rather than target (10x/10x),
        # and fail closed when leverage-info cannot be confirmed.
        srv_f = _MockOkxLiveServer(bus=bus, initial_perp_lever="2", initial_margin_lever="2")
        gw_f = OkxExchangeGateway(
            ExchangeConfig(leverage=10, margin_leverage=10),
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv_f.handler),
        )
        await gw_f.connect()
        gate = GlobalCapitalRiskGate(
            reservations=CapitalReservationManager(),
            risk_config_provider=GlobalRiskConfig,
        )
        # Available margin = 40000. At 2x/2x, per_u_imr = 0.5 + 0.5 = 1.0 -> max 40000 (not 200000 at 10x/10x).
        # Request 50000: would pass under 10x/10x (imr_need=10000 <= 40000), MUST reject under confirmed 2x/2x!
        res_f = await gate.evaluate_open_risk(
            ccy="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            planned_notional_usdt=Decimal("50000"),
            ref_price=Decimal("1000"),
            gateway=gw_f,
            perp_leverage=Decimal("10"),
            margin_leverage=Decimal("10"),
            prefer_official_simulation=False,
        )
        assert res_f.allowed is False
        assert "50000" in res_f.reason

        async def _broken_confirmed(**kwargs: Any) -> dict[str, Decimal]:
            raise LeverageSetupError("leverage-info unavailable")

        gw_f.get_confirmed_cross_leverage = _broken_confirmed  # type: ignore[method-assign]
        res_unconf = await gate.evaluate_open_risk(
            ccy="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            planned_notional_usdt=Decimal("100"),
            ref_price=Decimal("1000"),
            gateway=gw_f,
            perp_leverage=Decimal("10"),
            margin_leverage=Decimal("10"),
            prefer_official_simulation=False,
        )
        assert res_unconf.allowed is False
        assert res_unconf.simulation_mode == "unconfirmed_leverage"
        assert res_unconf.max_allowed_notional_usdt == Decimal("0")
        await gw_f.close()

    asyncio.run(_run())


@pytest.mark.parametrize(
    ("injected_exc", "expected_category"),
    [
        (NameError("name 'ArbDirection' is not defined"), "program_error"),
        (InsufficientFundsError("not enough margin"), "insufficient_funds"),
        (InsufficientMarginError("insufficient margin", code="51008"), "insufficient_funds"),
        (InsufficientBorrowError("borrow quota 0"), "insufficient_borrow"),
        (RiskAdmissionError("margin ratio below minimum"), "risk_admission_failed"),
        (LeverageSetupError("missing margin tiers"), "leverage_setup_failed"),
        (PermissionDeniedError("bad key", code="50110"), "exchange_permission_denied"),
        (GatewayError("exchange rejected", code="51000"), "exchange_rejected"),
        (PreTradeCheckError("account mode invalid"), "pre_trade_failed"),
    ],
)
def test_startup_error_classification_is_granular(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    injected_exc: Exception,
    expected_category: str,
) -> None:
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "err-cls.sqlite3"))

    async def _run() -> None:
        bus = AsyncEventBus()
        srv = _MockOkxLiveServer(bus=bus, direction=ArbDirection.NEGATIVE)
        cfg = _make_live_okx_config(
            db_path=tmp_path / "err.sqlite3",
            task_id=f"err-{expected_category}",
            direction=ArbDirection.NEGATIVE,
        )
        gw = OkxExchangeGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            http_transport=httpx.MockTransport(srv.handler),
        )
        _stub_ws_for_gateway(gw)
        store = SqliteStateStore(cfg.system.state_db_path)
        engine = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store)

        async def _boom(*args: Any, **kwargs: Any) -> None:
            raise injected_exc

        engine.pre_trade_checker.verify_all = _boom  # type: ignore[method-assign]
        with pytest.raises(type(injected_exc)):
            await engine.start()

        assert engine.fsm.state == TaskState.HALTED
        assert engine.last_error_category == expected_category
        assert engine.last_state_reason.startswith(f"{expected_category}: ")
        saved = await store.load_task_state(cfg.task.task_id)
        assert saved is not None
        meta = json.loads(saved[1])
        assert meta["state_reason"] == expected_category
        assert meta["error_category"] == expected_category
        await store.close()

    asyncio.run(_run())


def test_supervisor_live_okx_auto_leverage_before_gate_and_partial_admission(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from funding_arb.core.enums import Environment

    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "sup-risk.sqlite3"))

    async def _run() -> None:
        creds = ExchangeCredentials("k", "s", "p", simulated=False)
        store = SqliteStateStore(tmp_path / "sup-state.sqlite3")
        await store.initialize()

        def _make_sup(srv: _MockOkxLiveServer) -> TaskSupervisor:
            return TaskSupervisor(
                state_store=store,
                server_env=Environment.LIVE,
                simulated=False,
                state_db_path=str(tmp_path / "sup-state.sqlite3"),
                credentials_provider=lambda: creds,
                venue=VenueId.OKX,
                gateway_factory=lambda ex_cfg, c, bus: OkxExchangeGateway(
                    ex_cfg, c, bus, http_transport=httpx.MockTransport(srv.handler)
                ),
            )

        # Scenario 1: Exact screenshot case (availEq=732.06, initial 5x/5x, target=2000, auto_apply=True)
        # Upgrades & confirms 10x/10x BEFORE evaluate_open_risk -> IMR need drops from 800.00 to 400.00 <= 732.06 -> allowed!
        tier1_wide_perp = [{"tier": "1", "minSz": "0", "maxSz": "10000", "mmr": "0.0125", "imr": "0.05", "maxLever": "20"}]
        tier1_wide_margin = [{"tier": "1", "minSz": "0", "maxSz": "100", "mmr": "0.02", "imr": "0.10", "maxLever": "10"}]
        srv1 = _MockOkxLiveServer(
            bus=AsyncEventBus(),
            direction=ArbDirection.NEGATIVE,
            initial_perp_lever="5",
            initial_margin_lever="5",
            perp_tiers=tier1_wide_perp,
            margin_tiers=tier1_wide_margin,
            avail_eq_usd="732.06",
            total_eq_usd="1500",
        )
        sup1 = _make_sup(srv1)
        cfg1 = _make_live_okx_config(
            db_path=tmp_path / "sup-state.sqlite3",
            task_id="sup-auto-10x",
            direction=ArbDirection.NEGATIVE,
            auto_apply_open_leverage=True,
            target_notional_usdt="2000",
            single_slice_usdt="500",
        )
        gw1 = OkxExchangeGateway(cfg1.exchange, creds, AsyncEventBus(), http_transport=httpx.MockTransport(srv1.handler))
        await gw1.connect()
        _, planned1 = await sup1._enforce_open_risk_gate_locked(cfg1, creds, task_id=cfg1.task.task_id, gateway=gw1)
        assert planned1 == Decimal("2000")
        assert len(srv1.set_leverage_posts) == 2
        assert srv1.perp_lever == "10" and srv1.margin_lever == "10"
        await gw1.close()

        # Scenario 2: auto_apply=False with 5x/5x & availEq=732.06 -> ZERO set-leverage POSTs;
        # full 2000 needs 800 > 732.06, clamps initial reservation to <= 1830.15 (>= 25U); if availEq=5 -> rejects (< 25U)!
        srv2 = _MockOkxLiveServer(
            bus=AsyncEventBus(),
            direction=ArbDirection.NEGATIVE,
            initial_perp_lever="5",
            initial_margin_lever="5",
            avail_eq_usd="732.06",
            total_eq_usd="1500",
        )
        sup2 = _make_sup(srv2)
        cfg2 = _make_live_okx_config(
            db_path=tmp_path / "sup-state.sqlite3",
            task_id="sup-no-auto-5x",
            direction=ArbDirection.NEGATIVE,
            auto_apply_open_leverage=False,
            target_notional_usdt="2000",
            single_slice_usdt="500",
        )
        gw2 = OkxExchangeGateway(cfg2.exchange, creds, AsyncEventBus(), http_transport=httpx.MockTransport(srv2.handler))
        await gw2.connect()
        _, planned2 = await sup2._enforce_open_risk_gate_locked(cfg2, creds, task_id=cfg2.task.task_id, gateway=gw2)
        assert srv2.set_leverage_posts == []
        assert Decimal("25") <= planned2 <= Decimal("1830.15")
        await gw2.close()

        srv2_low = _MockOkxLiveServer(
            bus=AsyncEventBus(),
            direction=ArbDirection.NEGATIVE,
            initial_perp_lever="5",
            initial_margin_lever="5",
            avail_eq_usd="5",
            total_eq_usd="1500",
        )
        gw2_low = OkxExchangeGateway(cfg2.exchange, creds, AsyncEventBus(), http_transport=httpx.MockTransport(srv2_low.handler))
        await gw2_low.connect()
        _, small = await _make_sup(srv2_low)._enforce_open_risk_gate_locked(cfg2, creds, task_id="sup-low", gateway=gw2_low)
        assert small == Decimal("12.50") and srv2_low.set_leverage_posts == []
        await gw2_low.close()

        # Scenario 3: auto_apply=True but set-leverage unconfirmed / missing tiers -> fails closed with LeverageSetupError
        srv3 = _MockOkxLiveServer(
            bus=AsyncEventBus(),
            direction=ArbDirection.NEGATIVE,
            initial_perp_lever="5",
            initial_margin_lever="5",
            avail_eq_usd="732.06",
            total_eq_usd="1500",
            unconfirmed_set_leverage=True,
        )
        gw3 = OkxExchangeGateway(cfg1.exchange, creds, AsyncEventBus(), http_transport=httpx.MockTransport(srv3.handler))
        await gw3.connect()
        with pytest.raises(LeverageSetupError, match="未确认"):
            await _make_sup(srv3)._enforce_open_risk_gate_locked(cfg1, creds, task_id="sup-unconf", gateway=gw3)
        await gw3.close()

        # Scenario 4: Confirmed 10x/10x, target=4000 (needs 800 > 732.06), single_slice=500 -> partial reservation <= 3660.30
        srv4 = _MockOkxLiveServer(
            bus=AsyncEventBus(),
            direction=ArbDirection.NEGATIVE,
            initial_perp_lever="10",
            initial_margin_lever="10",
            perp_tiers=tier1_wide_perp,
            margin_tiers=tier1_wide_margin,
            avail_eq_usd="732.06",
            total_eq_usd="1500",
        )
        cfg4 = _make_live_okx_config(
            db_path=tmp_path / "sup-state.sqlite3",
            task_id="sup-partial-4000",
            direction=ArbDirection.NEGATIVE,
            auto_apply_open_leverage=True,
            target_notional_usdt="4000",
            single_slice_usdt="500",
        )
        gw4 = OkxExchangeGateway(cfg4.exchange, creds, AsyncEventBus(), http_transport=httpx.MockTransport(srv4.handler))
        await gw4.connect()
        _, planned4 = await _make_sup(srv4)._enforce_open_risk_gate_locked(cfg4, creds, task_id=cfg4.task.task_id, gateway=gw4)
        assert Decimal("25") <= planned4 <= Decimal("3660.30")
        await gw4.close()

        await store.close()

    asyncio.run(_run())
