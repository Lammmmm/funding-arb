"""Exercise the dashboard route through the real OKX payload mapper, without exchange I/O."""

import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from test_close_residual_safety import summary

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.server.app import create_app

URL = "/api/portfolio/cleanup?venue=okx"
DEBT = "0.3095499628924584"
REMAINDER = "9.754400337107542"


class Account:
    debt = DEBT
    spot = "-" + DEBT
    size = "3"
    pending = False
    hold = False
    pos_side = "net"
    simulate_error = False
    price = "0.06694"

    def __init__(self):
        self.writes = []

    async def get(self, path, *, params=None, **kwargs):
        endpoint = path.split("/")[-1]
        if endpoint == "config":
            return [{"acctLv": "3", "posMode": "net_mode"}]
        if endpoint == "risk-state":
            return []
        if endpoint == "ticker":
            return [dict(instId=params["instId"], askPx=self.price)]
        if endpoint == "balance":
            assert params == {"ccy": "BERA"}
            return [
                dict(
                    details=[
                        dict(ccy="BERA", eq=self.spot, liab=self.debt, interest="0", frozenBal="0")
                    ]
                    if self.spot
                    else []
                )
            ]
        if endpoint == "positions":
            return (
                [
                    dict(
                        instId="BERA-USDT-SWAP",
                        ccy="",
                        posSide=self.pos_side,
                        pos=self.size,
                        mgnMode="cross",
                        markPx=self.price,
                    )
                ]
                if self.size
                else []
            )
        if endpoint == "orders-pending":
            return [{"ordId": "x"}] if self.pending else []
        if endpoint == "instruments":
            swap = params["instType"] == "SWAP"
            return [
                dict(
                    instId=params["instId"],
                    tickSz="0.00001",
                    baseCcy="BERA",
                    quoteCcy="USDT",
                    minSz="1" if swap else "10",
                    lotSz="1" if swap else "0.001",
                    ctVal="0.1" if swap else "",
                )
            ]
        if endpoint == "one-click-repay-currency-list-v2":
            return [
                dict(
                    debtData=[dict(debtCcy="BERA", debtAmt=DEBT)],
                    repayData=[dict(repayCcy="USDT", repayAmt="20")],
                )
            ]
        if endpoint == "easy-convert-currency-list":
            return [
                dict(fromData=[dict(fromCcy="BERA", fromAmt="9.7544003371075416")], toCcy=["USDT"])
            ]
        if endpoint == "order":
            return [dict(self.writes[-1], ordId="1", state="filled", accFillSz="3")]
        raise AssertionError(path)

    async def post(self, path, *, body, **kwargs):
        self.writes.append(body)
        if path.endswith("/one-click-repay-v2"):
            assert body == {"debtCcy": "BERA", "repayCcyList": ["USDT"]}
            if self.simulate_error:
                raise GatewayError("timeout", outcome_unknown=True)
            if not self.hold:
                self.debt, self.spot = "0", REMAINDER
            return [dict(body, ts="100")]
        if path.endswith("/order"):
            assert self.debt == "0"
            assert body["instId"] == "BERA-USDT-SWAP" and body["sz"] == "3"
            assert (
                body["reduceOnly"] is True
                and body["side"] == "sell"
                and body["ordType"] == "market"
            )
            self.size = None
            return [dict(ordId="1", sCode="0")]
        assert path.endswith("/easy-convert")
        assert body == {"source": "1", "fromCcy": ["BERA"], "toCcy": "USDT"}
        self.spot = None
        return [dict(fromCcy="BERA", toCcy="USDT", status="running")]


@pytest.fixture
def dashboard(tmp_path):
    creds = ExchangeCredentials("k", "s", "p", simulated=True)
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.DEMO},
        credentials_provider=lambda: creds,
        db_path=tmp_path / "tail.sqlite",
        dashboard_token="tok",
    )
    with TestClient(app) as client:
        rt = app.state.runtimes[VenueId.OKX]
        gw = OkxExchangeGateway(ExchangeConfig(), creds, AsyncEventBus())
        account = Account()
        gw.http.get, gw.http.post = account.get, account.post
        rt.portfolio._get_gateway = AsyncMock(return_value=gw)
        assert client.post(URL, json={"ccy": "BERA"}).status_code == 401
        client.headers["X-Dashboard-Token"] = "tok"
        yield client, account, rt


def preview(client):
    response = client.post(URL, json={"ccy": "BERA"})
    assert response.status_code == 200, response.text
    return response.json()


def confirm(client, plan):
    return client.post(URL, json={"ccy": "BERA", "confirmation": plan["confirmation"]})


def test_the_patrol_knows_of_a_cleanup_while_it_runs(dashboard):
    """It buys coins and converts them. GRAM, 2027-01-02: that looked like a forced repayment."""
    client, account, rt = dashboard
    told, post = [], account.post
    rt.position_manager.expect_leg_change = lambda ccy, sec=60: told.append((ccy, sec))

    async def write(*args, **kwargs):
        told.append("order")
        return await post(*args, **kwargs)

    rt.portfolio._get_gateway.return_value.http.post = write
    plan = preview(client)
    assert not told
    assert confirm(client, plan).status_code == 200
    assert told == [("BERA", 60), "order", "order", ("BERA", 30)]


def test_bera_cleanup_and_separate_conversion(dashboard):
    client, account, _ = dashboard
    plan = preview(client)
    assert not account.writes and plan["debt"] == DEBT and plan["perp"] == "0.3"
    assert plan["min_buy"] == "10" and Decimal(plan["estimated_buy_usdt"]) > Decimal("0.6")
    result = confirm(client, plan).json()
    assert not result["cleared"] and result["offer_convert"] and result["spot"] == REMAINDER
    assert confirm(client, plan).status_code == 409 and len(account.writes) == 2
    convert = preview(client)
    assert convert["convert"] and len(account.writes) == 2
    assert confirm(client, convert).json()["cleared"] and len(account.writes) == 3


@pytest.mark.parametrize(
    "field,value",
    [
        ("size", "4"),
        ("size", "300"),
        ("pending", True),
        ("pos_side", "long"),
        ("price", "0.07"),
    ],
)
def test_stale_or_unsafe_preview(dashboard, field, value):
    client, account, _ = dashboard
    plan = preview(client)
    setattr(account, field, value)
    assert confirm(client, plan).status_code == 409
    assert not account.writes


def test_conflicts_and_invalid_asset(dashboard):
    client, account, rt = dashboard
    assert client.post(URL, json={"ccy": "USDT"}).status_code == 400
    assert client.post(URL, json={"ccy": "BERA-USDT"}).status_code == 422
    rt.supervisor._symbol_locks[("BERA-USDT", "BERA-USDT-SWAP")] = "running"
    assert client.post(URL, json={"ccy": "BERA"}).status_code == 409
    assert not account.writes


@pytest.mark.parametrize("unknown", [False, True])
def test_repay_must_settle_before_swap(dashboard, monkeypatch, unknown):
    from funding_arb.execution import dust

    monkeypatch.setattr(dust, "asyncio", SimpleNamespace(sleep=AsyncMock(), gather=asyncio.gather))
    client, account, _ = dashboard
    account.hold, account.simulate_error = True, unknown
    plan = preview(client)
    assert confirm(client, plan).status_code == 502
    assert confirm(client, plan).status_code == 409
    assert len(account.writes) == 1


def test_dashboard_keeps_ignored_tails_accessible_and_checks_each_leg():
    assert summary("-0.31", "0.3", "0.067").cleanup_assets == ["VVV"]
    assert summary("9.75", "0", "0.067").cleanup_assets == ["VVV"]
    assert summary("-0.3", "0", "0.067").cleanup_assets == ["VVV"]
    assert not summary("-100", "100", "0.067").cleanup_assets
    assert not summary("-1", "1", "1").cleanup_assets


@pytest.mark.parametrize("leg", ["swap", "debt"])
def test_cleanup_single_leg_does_not_recreate_other_leg(dashboard, leg):
    client, account, _ = dashboard
    if leg == "swap":
        account.debt, account.spot = "0", None
    else:
        account.size = None
    result = confirm(client, preview(client)).json()
    assert len(account.writes) == 1
    assert result["cleared"] == (leg == "swap")
    assert result["offer_convert"] == (leg == "debt")


def test_cannot_convert_if_exchange_amount_differs(dashboard):
    client, account, _ = dashboard
    account.debt, account.spot, account.size = "0", "9", None
    assert confirm(client, preview(client)).status_code == 409
    assert not account.writes


def test_same_coin_cleanup_blocks_parallel_requests_and_entry(dashboard):
    from threading import Event, Thread

    client, account, rt = dashboard
    plan = preview(client)
    started, resume = Event(), Event()
    result = []
    gw = rt.portfolio._get_gateway.return_value

    async def hold(path, **kwargs):
        if path.endswith("one-click-repay-currency-list-v2"):
            started.set()
            await asyncio.to_thread(resume.wait, 5)
        return await account.get(path, **kwargs)

    gw.http.get = hold
    worker = Thread(target=lambda: result.append(confirm(client, plan)))
    worker.start()
    try:
        assert started.wait(3)
        assert confirm(client, plan).status_code == 409
        assert (
            client.post(
                "/api/v2/market-snipe/tasks", json={"ccy": "BERA", "target_notional_usdt": "10"}
            ).status_code
            == 409
        )
    finally:
        resume.set()
        worker.join(timeout=5)
    assert result[0].status_code == 200
    assert len(account.writes) == 2
