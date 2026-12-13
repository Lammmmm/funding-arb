"""Tests for V2 Delta Neutral read-only research, Borrow Stats Center, Telegram alerts, daily report, and /api/v2/* routes."""

from decimal import Decimal
from pathlib import Path
import time

from fastapi.testclient import TestClient
import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.monitor.alerts_v2 import ArbitrageAlertDispatcher, build_daily_arbitrage_report
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.server.app import create_app
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.borrow_stats import compute_borrow_stats
from funding_arb.strategy.delta_neutral_research import analyze_delta_neutral_strategy


class _MemNotifier(BaseNotifier):
    def __init__(self) -> None:
        self.items: list[tuple[str, str, AlertSeverity]] = []

    async def send_alert(self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO) -> None:
        self.items.append((title, message, severity))


def _mock_v2_okx_transport() -> httpx.MockTransport:
    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = dict(request.url.params)
        if path == "/api/v5/account/config":
            return httpx.Response(200, json={"code": "0", "data": [{
                "acctLv": "3", "posMode": "net_mode", "autoLoan": True, "stgyType": "0", "level": "VIP 1", "uid": "1001"
            }]})
        if path == "/api/v5/account/risk-state":
            return httpx.Response(200, json={"code": "0", "data": [{"atRisk": "false"}]})
        if path == "/api/v5/account/precheck-set-delta-neutral":
            return httpx.Response(200, json={"code": "0", "data": [{"result": "true", "stgyType": "1"}]})
        if path == "/api/v5/public/interest-rate-loan-quota":
            return httpx.Response(200, json={"code": "0", "data": [{
                "basic": [
                    {"ccy": "USDT", "quota": "5000000", "rate": "0.00008"},
                    {"ccy": "SOL", "quota": "5000", "rate": "0.0001"},
                ],
                "vip": [{"level": "VIP 1", "loanQuotaCoef": "5"}],
                "regular": [{"level": "Lv1", "loanQuotaCoef": "1"}],
                "configCcyList": [{"ccy": "USDT", "rate": "0.00008"}],
                "config": [
                    {"ccy": "USDT", "level": "VIP 1", "quota": "6000000", "stgyType": "1"},
                    {"ccy": "USDT", "level": "VIP 1", "quota": "5000000", "stgyType": "0"},
                ],
            }]})
        if path == "/api/v5/account/balance":
            return httpx.Response(200, json={"code": "0", "data": [{
                "totalEq": "10000", "adjEq": "10000", "availEq": "8000", "imr": "1000", "mmr": "100", "mgnRatio": "100",
                "details": [{"ccy": "USDT", "cashBal": "10000", "eq": "10000", "eqUsd": "10000", "liab": "0", "availBal": "8000"}],
            }]})
        if path == "/api/v5/account/positions":
            return httpx.Response(200, json={"code": "0", "data": []})
        if path == "/api/v5/public/instruments":
            it = q.get("instType")
            if it == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "settleCcy": "USDT", "ctValCcy": "SOL", "state": "live"}]})
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "quoteCcy": "USDT", "state": "live"}]})
        if path == "/api/v5/market/tickers":
            it = q.get("instType")
            if it == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "instType": "SWAP", "last": "100", "bidPx": "99.9", "askPx": "100.1", "volCcy24h": "2000000"}]})
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "instType": "SPOT", "last": "100", "bidPx": "99.9", "askPx": "100.1", "volCcy24h": "20000000"}]})
        if path == "/api/v5/public/funding-rate":
            cur_ms = int(time.time() * 1000)
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "fundingRate": "-0.0015", "fundingTime": str(cur_ms), "nextFundingTime": str(cur_ms + 28800000)}]})
        if path == "/api/v5/public/funding-rate-history":
            cur_ms = int(time.time() * 1000)
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": "SOL-USDT-SWAP", "fundingRate": "-0.0015", "realizedRate": "-0.0015", "fundingTime": str(cur_ms - i * 28800000)}
                for i in range(10)
            ]})
        if path == "/api/v5/account/interest-limits":
            return httpx.Response(200, json={"code": "0", "data": [{"records": [{"ccy": "SOL", "rate": "0.0001", "loanQuota": "100", "surplusLmt": "100", "usedLmt": "0"}]}]})
        if path == "/api/v5/account/max-loan":
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "side": "sell", "maxLoan": "25"}]})
        if path == "/api/v5/market/candles":
            return httpx.Response(200, json={"code": "0", "data": []})
        return httpx.Response(200, json={"code": "0", "data": []})

    return OkxMockTransport(_handler)


@pytest.mark.asyncio
async def test_delta_neutral_research_borrow_stats_and_alerts(tmp_path: Path) -> None:
    transport = _mock_v2_okx_transport()
    gw = OkxExchangeGateway(ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=True), AsyncEventBus(), http_transport=transport)
    await gw.connect()
    try:
        rep = await analyze_delta_neutral_strategy(gw, auth_gateway=gw)
        assert rep.current_stgy_type == "0"
        assert rep.precheck_eligible is True
        assert "USDT" in rep.independent_quota_ccys
        assert "不等于独立的平台借币资金池" in rep.pool_caveat_note
    finally:
        await gw.close()

    # Borrow Stats Center aggregation
    store = SqliteStateStore(tmp_path / "stats.sqlite3")
    await store.initialize()
    now_t = 1_700_000_000_000
    await store.record_borrow_observation(
        ccy="SOL", spot_symbol="SOL-USDT", status="waiting",
        avail_base=Decimal("0"), avail_usdt=Decimal("0"),
        borrow_apr_pct=Decimal("3.65"), rate_confirmed=True, ts_ms=now_t - 60_000,
    )
    await store.record_borrow_observation(
        ccy="SOL", spot_symbol="SOL-USDT", status="available",
        avail_base=Decimal("10"), avail_usdt=Decimal("1000"),
        borrow_apr_pct=Decimal("4.00"), rate_confirmed=True, ts_ms=now_t - 30_000,
    )
    await store.record_borrow_observation(
        ccy="SOL", spot_symbol="SOL-USDT", status="available",
        avail_base=Decimal("10"), avail_usdt=Decimal("1000"),
        borrow_apr_pct=Decimal("4.00"), rate_confirmed=True, ts_ms=now_t,
    )
    await store.record_borrow_event(
        ccy="SOL", event_type="quota_released", amount_base=Decimal("10"), amount_usdt=Decimal("1000"), ts_ms=now_t - 30_000
    )
    await store.record_borrow_event(
        ccy="SOL", event_type="snipe_success", amount_usdt=Decimal("500"), ts_ms=now_t - 20_000
    )
    stats = await compute_borrow_stats(store, ccy="SOL", ref_ts_ms=now_t)
    assert len(stats) == 1
    w24 = stats[0]["windows"]["24h"]
    assert w24["sample_count"] == 3
    assert w24["release_count"] == 1
    assert w24["snipe_success_rate_pct"] == "100.0"
    assert "轮询采样" in stats[0]["sample_disclaimer"]
    await store.close()

    # Telegram alert anti-spam & daily report
    mem = _MemNotifier()
    disp = ArbitrageAlertDispatcher(mem, default_cooldown_sec=300.0)
    suppressed = await disp.notify_event("snipe_missed", "missed", "ordinary zero")
    assert suppressed is False
    sent = await disp.notify_snipe_milestone("SOL", "25%", "progress 25%")
    assert sent is True
    assert len(mem.items) == 1

    daily = build_daily_arbitrage_report(
        account_equity_usd=Decimal("10000"),
        margin_ratio=Decimal("10"),
        safety_level="safe",
        positions=[],
        realized_funding_usd=Decimal("25"),
        realized_interest_usd=Decimal("3"),
        trading_cost_usd=Decimal("2"),
    )
    assert daily["net_profit_usd"] == "20.0000"


def test_v2_fastapi_routes_and_emergency_controls(tmp_path: Path) -> None:
    transport = _mock_v2_okx_transport()
    app = create_app(
        venue=VenueId.OKX,
        db_path=tmp_path / "v2_api.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(cfg, c, bus, http_transport=transport),
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(cfg, c, bus, http_transport=transport),
    )

    with TestClient(app) as client:
        # 1. V2 scan
        r_scan = client.get("/api/v2/scan")
        assert r_scan.status_code == 200, r_scan.text
        sc = r_scan.json()
        assert len(sc["executable"]) == 1
        assert sc["executable"][0]["borrow_status"] == "available"

        # 2. Snipe queue CRUD
        r_add = client.post("/api/v2/snipe/tasks", json={"perp_symbol": "SOL-USDT-SWAP", "target_notional_usdt": "1500"})
        assert r_add.status_code == 201, r_add.text
        tid = r_add.json()["task_id"]
        assert client.get("/api/v2/snipe/tasks").json()[0]["task_id"] == tid
        assert client.post(f"/api/v2/snipe/tasks/{tid}/pause").json()["state"] == "paused"
        assert client.post(f"/api/v2/snipe/tasks/{tid}/resume").json()["state"] == "validating"
        assert client.post(f"/api/v2/snipe/tasks/{tid}/cancel").json()["state"] == "closed"

        # 3. Risk config accepts auto_increase_leverage=True and updates parameters
        r_bad = client.put("/api/v2/risk/config", json={"auto_increase_leverage": True})
        assert r_bad.status_code == 200
        assert r_bad.json()["auto_increase_leverage"] is True

        r_ok = client.put("/api/v2/risk/config", json={"single_exec_max_usdt": "400"})
        assert r_ok.status_code == 200
        assert r_ok.json()["single_exec_max_usdt"] == "400"
        assert r_ok.json()["auto_live_execution_enabled"] is False

        # 4. Delta Neutral read-only, extreme stress, hedge metrics, daily report
        assert client.get("/api/v2/delta-neutral/research").status_code == 200
        assert len(client.get("/api/v2/risk/extreme-stress").json()) >= 7
        assert client.get("/api/v2/hedge-metrics").status_code == 200
        assert client.get("/api/v2/reports/daily").status_code == 200

        # 5. Emergency controls: close-all requires exact confirm_phrase
        r_em_bad = client.post("/api/v2/emergency/close-all-and-repay", json={"confirm_phrase": "WRONG"})
        assert r_em_bad.status_code == 400
        r_em_ok = client.post("/api/v2/emergency/close-all-and-repay", json={"confirm_phrase": "CLOSE_ALL_MANAGED"})
        assert r_em_ok.status_code == 200
        assert r_em_ok.json()["reduce_only_mode"] is True
