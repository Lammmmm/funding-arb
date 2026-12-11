import asyncio
from decimal import Decimal
from types import SimpleNamespace

from click.testing import CliRunner
from fastapi.testclient import TestClient
import pytest

from funding_arb import cli
from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment
from funding_arb.core.exceptions import GatewayError, NetworkTransientError
from funding_arb.execution.spot_borrow import CLOSED_MS, POLL_MS, RECHECK_MS, WRITE_GAP_MS, SpotBorrowQueue
from funding_arb.gateways.okx.rate_limiter import OKX_RATE_LIMIT_RULES, classify_okx_endpoint_bucket
from funding_arb.monitor.notifier import BaseNotifier
from funding_arb.server.app import create_app
from funding_arb.storage.spot_borrow import SpotBorrowStore


class Notices(BaseNotifier):
    def __init__(self):
        self.titles = []

    async def send_alert(self, title, message, severity):
        self.titles.append(title)


class Exchange:
    credentials = ExchangeCredentials("mock-key", "mock-secret", "mock-passphrase", simulated=False)

    def __init__(self):
        self.quota = Decimal("100")
        self.mode = "1"
        self.replies = []
        self.submitted = []
        self.history = []

    async def get_account_config(self):
        return SimpleNamespace(
            uid="mock-account", main_uid="mock-master", acct_lv=self.mode,
            spot_manual_borrow_supported=self.mode == "1", risk_state_at_risk=False,
        )

    async def get_borrow_rate(self, ccy):
        return SimpleNamespace(hourly_rate=Decimal("0.00001"), rate_confirmed=True)

    async def get_spot_manual_max_loan(self, ccy):
        if isinstance(self.quota, Exception):
            raise self.quota
        return self.quota

    async def get_spot_manual_borrow_history(self, ccy):
        return list(self.history)

    async def spot_manual_borrow_repay(self, ccy, side, amt, *, authorized=False):
        assert side == "borrow" and authorized
        self.submitted.append((ccy, amt))
        result = self.replies.pop(0) if self.replies else amt
        if isinstance(result, Exception):
            raise result
        return {"ccy": ccy, "side": "borrow", "amt": str(result)}

    async def close(self):
        pass


class Scenario:
    def __init__(self, tmp_path):
        self.now = 100_000
        self.exchange = Exchange()
        self.notices = Notices()
        self.store = SpotBorrowStore(tmp_path / "borrow.sqlite3")
        self.queue = SpotBorrowQueue(self.store, self.gateway, self.notices, clock=lambda: self.now)

    async def gateway(self):
        return self.exchange

    async def step(self, task, delay=None):
        if delay is not None:
            self.now += delay
        assert await self.queue.tick()
        return self.store.get(task.task_id)


@pytest.mark.asyncio
async def test_disabled_zero_and_partial_batches_recover_to_target(tmp_path):
    s = Scenario(tmp_path)
    task = await s.queue.add("zeta", "10")
    assert not s.exchange.submitted
    with pytest.raises(ValueError, match="已有"):
        await s.queue.add("ZETA", "1")
    s.exchange.replies = [GatewayError("closed", code="59410")]
    row = await s.step(task)
    assert (row.status, row.error_code, row.next_ts_ms - s.now) == ("disabled", "59410", CLOSED_MS)
    s.now += CLOSED_MS - 1
    assert not await s.queue.tick()
    s.exchange.quota = Decimal("0")
    row = await s.step(task, 1)
    assert row.status == "disabled" and row.attempts == 1

    s.exchange.quota = Decimal("4")
    s.exchange.replies = [Decimal("3")]
    row = await s.step(task, CLOSED_MS)
    assert row.borrowed == Decimal("3") and row.remaining == Decimal("7")
    assert s.notices.titles == ["OKX 借币已恢复", "OKX 分批借币成功"]
    s.exchange.quota = Decimal("100")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.status == "completed" and row.borrowed == Decimal("10") and row.attempts == 3
    assert s.exchange.submitted == [("ZETA", Decimal("10")), ("ZETA", Decimal("4")), ("ZETA", Decimal("7"))]
    assert row.snapshot(s.now)["estimated_daily_cost"] == "0.00240"
    assert not await s.queue.tick()


@pytest.mark.asyncio
async def test_quota_shrink_utilization_pause_resume_and_stop(tmp_path):
    s = Scenario(tmp_path)
    task = await s.queue.add("SOL", "10")
    s.exchange.replies = [
        GatewayError("utilized", code="59417"), GatewayError("too much", code="59412"),
        GatewayError("margin", code="59411"),
    ]
    row = await s.step(task)
    assert (row.error_code, row.next_ts_ms - s.now) == ("59417", POLL_MS)
    row = await s.step(task, POLL_MS)
    assert row.error_code == "59412" and row.batch_cap == Decimal("5")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.control == "run" and row.next_ts_ms - s.now == CLOSED_MS
    assert s.exchange.submitted[-1][1] == Decimal("5")
    await s.queue.control(task.task_id, "pause")
    s.now += 30_000
    assert not await s.queue.tick()
    assert s.notices.titles == []
    await s.queue.control(task.task_id, "run")
    row = await s.step(task)
    assert row.borrowed == Decimal("5")
    await s.queue.control(task.task_id, "stop")
    row = await s.step(task)
    assert row.status == "stopped" and row.borrowed == Decimal("5")


@pytest.mark.asyncio
async def test_zero_quota_network_backoff_and_minimum(tmp_path):
    s = Scenario(tmp_path)
    task = await s.queue.add("BTC", "2")
    s.exchange.quota = Decimal("0")
    row = await s.step(task)
    assert row.attempts == 0 and row.next_ts_ms - s.now == POLL_MS
    s.exchange.quota = NetworkTransientError("timeout")
    assert (await s.step(task, POLL_MS)).next_ts_ms - s.now == 5_000
    assert (await s.step(task, 5_000)).next_ts_ms - s.now == 10_000
    s.exchange.quota = Decimal("0.4")
    s.exchange.replies = [GatewayError("Minimum borrowing limit is 1.5.", code="59414"), Decimal("1.5")]
    row = await s.step(task, 10_000)
    assert row.min_qty == Decimal("1.5")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.attempts == 1
    s.exchange.quota = Decimal("2")
    assert (await s.step(task, POLL_MS)).borrowed == Decimal("1.5")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.status == "failed" and row.error_code == "59414"
    assert len(s.exchange.submitted) == 2


@pytest.mark.asyncio
async def test_unconfirmed_submission_survives_restart_and_never_repeats(tmp_path):
    s = Scenario(tmp_path)
    task = await s.queue.add("DOGE", "2")
    s.exchange.replies = [NetworkTransientError("read timeout")]
    row = await s.step(task)
    assert row.pending is not None and row.status == "reconciling"
    assert row.borrowed == 0
    s.store = SpotBorrowStore(s.store.path)
    s.queue = SpotBorrowQueue(s.store, s.gateway, s.notices, clock=lambda: s.now)
    row = await s.step(task, RECHECK_MS)
    assert row.pending is not None and row.attempts == 1
    stamp = row.pending.sent_ts_ms + 500
    s.exchange.history = [(stamp, Decimal("1"), Decimal("1")), (stamp + 1, Decimal("2"), Decimal("3"))]
    assert (await s.step(task, RECHECK_MS)).status == "reconciling"
    s.exchange.history = [(stamp + 1, Decimal("2"), Decimal("2"))]
    row = await s.step(task, RECHECK_MS)
    assert row.status == "completed" and row.borrowed == Decimal("2")
    assert len(s.exchange.submitted) == 1


@pytest.mark.asyncio
async def test_master_account_write_budget_shared_across_currencies(tmp_path):
    s = Scenario(tmp_path)
    await s.queue.add("ETH", "1")
    task2 = await s.queue.add("SOL", "1")
    first, second = await asyncio.gather(s.queue.tick(), s.queue.tick())
    assert first or second
    assert len(s.exchange.submitted) == 1
    row = await s.step(task2, WRITE_GAP_MS)
    assert row.status == "completed" and len(s.exchange.submitted) == 2
    bucket = classify_okx_endpoint_bucket("POST", "/api/v5/account/spot-manual-borrow-repay")
    rule = OKX_RATE_LIMIT_RULES[bucket]
    assert rule.is_write and (rule.max_requests, rule.window_sec) == (1, 3)


def test_cli_borrow_uses_live_creds_and_shared_queue(monkeypatch, tmp_path):
    gateway = Exchange()
    notices = Notices()
    monkeypatch.setattr(cli, "load_credentials", lambda *args, **kwargs: gateway.credentials)
    monkeypatch.setattr(cli, "OkxExchangeGateway", lambda *args, **kwargs: gateway)
    monkeypatch.setattr(cli, "build_telegram_notifier_from_env", lambda: notices)
    result = CliRunner().invoke(
        cli.main, ["borrow", "--state-db", str(tmp_path / "borrow.sqlite3")], input="sol\n1.25\n"
    )
    assert result.exit_code == 0, result.output
    assert "LIVE |" in result.output
    assert gateway.submitted == [("SOL", Decimal("1.25"))]
    assert notices.titles == ["OKX 借币目标已达成"]


def test_dashboard_borrow_task_requires_auth_and_controls_own_task(tmp_path):
    gateway = Exchange()
    app = create_app(
        db_path=tmp_path / "okx.sqlite3", server_env=Environment.LIVE, dashboard_token="mock-dashboard",
        credentials_provider=lambda: gateway.credentials, portfolio_gateway_factory=lambda *args, **kwargs: gateway,
    )
    async def connect():
        pass
    gateway.connect = connect
    client = TestClient(app)
    route = "/api/spot-borrow/tasks"
    headers = {"X-Dashboard-Token": "mock-dashboard"}
    assert client.post(route, json={"ccy": "ZETA", "amount": "2"}).status_code == 401
    result = client.post(route, json={"ccy": "ZETA", "amount": "2"}, headers=headers)
    assert result.status_code == 201, result.text
    task_id = result.json()["task_id"]
    assert client.post(f"{route}/{task_id}/pause", headers=headers).status_code == 204
    assert client.get(route, headers=headers).json()[0]["status"] == "paused"
    assert client.post(f"{route}/{task_id}/resume", headers=headers).status_code == 204
    assert client.post(f"{route}/{task_id}/stop", headers=headers).status_code == 204
    assert not gateway.submitted


def test_live_borrow_rejects_demo_configuration(monkeypatch):
    monkeypatch.setenv("OKX_SIMULATED", "1")
    result = CliRunner().invoke(cli.main, ["borrow", "--ccy", "SOL", "--amount", "1"])
    assert result.exit_code == 1
    assert "Environment conflict" in result.output


class TransferExchange(Exchange):
    def __init__(self):
        super().__init__()
        self.mode = "3"
        self.http = self
        self.owned = Decimal("0")
        self.cash = Decimal("0")
        self.debt = Decimal("0")
        self.receipt = {}

    async def get_account_config(self):
        profile = await super().get_account_config()
        profile.auto_loan = True
        profile.is_restricted = False
        return profile

    async def get(self, path, *, params, auth):
        assert auth
        if path == "/api/v5/account/max-withdrawal":
            return [{"ccy": params["ccy"], "maxWd": str(self.owned), "maxWdEx": str(self.owned + self.quota)}]
        if path == "/api/v5/account/balance":
            return [{"details": [{"ccy": params["ccy"], "cashBal": str(self.cash), "liab": str(self.debt)}]}]
        assert path == "/api/v5/asset/transfer-state"
        assert params == {"clientId": self.receipt["clientId"], "type": "0"}
        return [dict(self.receipt)]

    async def post(self, path, *, body):
        assert path == "/api/v5/asset/transfer"
        assert (body["type"], body["from"], body["to"], body["loanTrans"]) == ("0", "18", "6", True)
        self.submitted.append(body)
        reply = self.replies.pop(0) if self.replies else "success"
        self.receipt = {**body, "transId": "123", "state": "pending" if isinstance(reply, Exception) else reply}
        if isinstance(reply, Exception):
            raise reply
        if reply == "success":
            qty = Decimal(body["amt"])
            self.cash -= qty
            self.debt += qty
        return [self.receipt]


def transfer_scenario(tmp_path):
    s = Scenario(tmp_path)
    s.exchange = TransferExchange()
    s.queue = SpotBorrowQueue(s.store, s.gateway, s.notices, mode="margin_transfer", clock=lambda: s.now)
    return s


@pytest.mark.asyncio
async def test_margin_transfer_waits_for_pure_borrow_and_accumulates(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("DOGE", "3")
    s.exchange.owned = Decimal("1")
    assert (await s.step(task)).error_code == "own_balance"
    s.exchange.owned = Decimal("0")
    s.exchange.cash = Decimal("1")
    assert (await s.step(task, POLL_MS)).error_code == "own_balance"
    assert not s.exchange.submitted
    s.exchange.cash = Decimal("0")
    s.exchange.quota = Decimal("1.25")
    assert (await s.step(task, POLL_MS)).borrowed == Decimal("1.25")
    s.exchange.quota = Decimal("10")
    final = await s.step(task, WRITE_GAP_MS)
    assert (final.mode, final.status, final.borrowed) == ("margin_transfer", "completed", Decimal("3"))
    assert [x["amt"] for x in s.exchange.submitted] == ["1.25", "1.75"]


@pytest.mark.asyncio
async def test_margin_transfer_timeout_requires_matching_receipt_and_new_debt(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("DOGE", "1")
    s.exchange.replies = [NetworkTransientError("deadline")]
    row = await s.step(task)
    client_id = row.pending.transfer_client_id
    assert row.status == "reconciling" and client_id == s.exchange.submitted[0]["clientId"]
    s.store = SpotBorrowStore(s.store.path)
    s.queue = SpotBorrowQueue(s.store, s.gateway, s.notices, mode="margin_transfer", clock=lambda: s.now)
    s.exchange.receipt["state"] = "success"
    assert (await s.step(task, RECHECK_MS)).borrowed == 0
    assert len(s.exchange.submitted) == 1
    s.exchange.cash, s.exchange.debt = Decimal("-1"), Decimal("1")
    s.exchange.receipt["to"] = "18"
    assert (await s.step(task, RECHECK_MS)).borrowed == 0
    s.exchange.receipt["to"] = "6"
    assert (await s.step(task, RECHECK_MS)).status == "completed"
    assert len(s.exchange.submitted) == 1


@pytest.mark.asyncio
async def test_margin_transfer_known_errors_shrink_pause_and_keep_code(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("DOGE", "2")
    s.exchange.replies = [GatewayError("over available", code="58116"), GatewayError("risk", code="58121")]
    assert (await s.step(task)).batch_cap == Decimal("1")
    row = await s.step(task, WRITE_GAP_MS)
    assert (row.error_code, row.control, row.pending) == ("58121", "run", None)
    assert row.next_ts_ms - s.now == CLOSED_MS
    assert [x["amt"] for x in s.exchange.submitted] == ["2", "1"]
    assert classify_okx_endpoint_bucket("POST", "/api/v5/asset/transfer") == "asset_transfer"


def test_margin_transfer_dashboard_uses_main_account_even_with_spot_config(monkeypatch, tmp_path):
    config = tmp_path / "spot.env"
    config.write_text("OKX_SIMULATED=0\n", encoding="utf-8")
    monkeypatch.setenv("OKX_SPOT_BORROW_ENV_FILE", str(config))
    monkeypatch.setenv("OKX_BORROW_MODE", "margin_transfer")
    gateway = TransferExchange()
    app = create_app(
        db_path=tmp_path / "okx.sqlite3", server_env=Environment.LIVE, dashboard_token="mock-dashboard",
        credentials_provider=lambda: gateway.credentials, portfolio_gateway_factory=lambda *args, **kwargs: gateway,
    )
    async def connect():
        pass
    gateway.connect = connect
    client = TestClient(app)
    headers = {"X-Dashboard-Token": "mock-dashboard"}
    assert client.get("/api/spot-borrow/config", headers=headers).json()["mode"] == "margin_transfer"
    result = client.post("/api/spot-borrow/tasks", headers=headers, json={"ccy": "DOGE", "amount": "1"})
    assert result.status_code == 201 and result.json()["mode"] == "margin_transfer"
    assert not gateway.submitted


def test_borrow_without_dashboard_token_is_loopback_same_origin_only(tmp_path):
    gateway = Exchange()
    app = create_app(
        db_path=tmp_path / "okx.sqlite3", server_env=Environment.LIVE, dashboard_token="",
        credentials_provider=lambda: gateway.credentials, portfolio_gateway_factory=lambda *args, **kwargs: gateway,
    )
    async def connect():
        pass
    gateway.connect = connect
    client = TestClient(app, base_url="http://127.0.0.1:8787", client=("127.0.0.1", 50100))
    route = "/api/spot-borrow/tasks"
    config = client.get("/api/spot-borrow/config")
    assert config.status_code == 200 and config.json()["auth_required"] is False
    assert client.get(route).json() == []
    payload = {"ccy": "SOL", "amount": "1"}
    assert client.post(route, json=payload).status_code == 403
    assert client.post(route, json=payload, headers={"Origin": "https://other.example"}).status_code == 403
    assert client.get(route, headers={"Host": "other.example"}).status_code == 403
    assert client.get(route, headers={"X-Forwarded-For": "203.0.113.1"}).status_code == 403
    remote = TestClient(app, base_url="http://127.0.0.1:8787", client=("203.0.113.1", 50100))
    assert remote.get(route).status_code == 403
    result = client.post(route, json=payload, headers={"Origin": "http://127.0.0.1:8787"})
    assert result.status_code == 201
    assert not gateway.submitted


@pytest.mark.asyncio
async def test_loop_has_no_expiry_and_borrows_only_remaining_target(tmp_path):
    s = Scenario(tmp_path)
    task = await s.queue.add("ZETA", "10")
    s.exchange.quota = Decimal("0")
    for _ in range(100):
        row = await s.step(task, POLL_MS)
        assert row.status == "waiting" and row.control == "run"
    assert row.poll_count == 100 and row.attempts == 0
    s.exchange.quota = Decimal("3")
    for _ in range(4):
        row = await s.step(task, max(POLL_MS, WRITE_GAP_MS))
    assert row.status == "completed" and row.borrowed == Decimal("10")
    assert [qty for _, qty in s.exchange.submitted] == [Decimal("3"), Decimal("3"), Decimal("3"), Decimal("1")]
    assert row.poll_count == 104 and row.last_success_ts_ms == s.now
    assert row.error_code is None and row.error is None
    assert row.snapshot(s.now)["loop_active"] is False
    assert not await s.queue.tick()


@pytest.mark.asyncio
async def test_transfer_insufficient_balance_retries_smaller_until_target(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("ZETA", "2")
    s.exchange.replies = [GatewayError("Insufficient balance", code="58350")]
    row = await s.step(task)
    assert row.status == "waiting" and row.control == "run" and row.pending is None
    assert row.error_code == "58350" and row.batch_cap == Decimal("1")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.borrowed == Decimal("1") and row.error_code is None
    row = await s.step(task, WRITE_GAP_MS)
    assert row.status == "completed" and row.borrowed == Decimal("2")
    assert [r["amt"] for r in s.exchange.submitted] == ["2", "1", "1"]


@pytest.mark.asyncio
async def test_resume_stopped_task_keeps_checkpoint_after_restart(tmp_path):
    s = Scenario(tmp_path)
    task = await s.queue.add("ZETA", "3")
    s.exchange.quota = Decimal("1")
    assert (await s.step(task)).borrowed == Decimal("1")
    await s.queue.control(task.task_id, "stop")
    row = await s.step(task)
    assert row.status == "stopped" and row.snapshot(s.now)["can_resume"] is True
    s.store = SpotBorrowStore(s.store.path)
    s.queue = SpotBorrowQueue(s.store, s.gateway, s.notices, clock=lambda: s.now)
    assert not await s.queue.tick()
    await s.queue.control(task.task_id, "run")
    s.exchange.quota = Decimal("10")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.status == "completed" and row.borrowed == Decimal("3")
    assert s.exchange.submitted[-1][1] == Decimal("2")
    assert row.snapshot(s.now)["can_resume"] is False
    with pytest.raises(KeyError):
        await s.queue.control(task.task_id, "run")


@pytest.mark.asyncio
async def test_resume_pending_stopped_task_does_not_resubmit_unknown_transfer(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("ZETA", "3")
    s.exchange.quota = Decimal("1")
    s.exchange.replies = [NetworkTransientError("timeout")]
    row = await s.step(task)
    pending_id = row.pending.transfer_client_id
    await s.queue.control(task.task_id, "stop")
    await s.queue.control(task.task_id, "run")
    row = await s.step(task)
    assert row.pending.transfer_client_id == pending_id and row.attempts == 1
    assert len(s.exchange.submitted) == 1
    s.exchange.receipt["state"] = "success"
    s.exchange.cash = Decimal("-1")
    s.exchange.debt = Decimal("1")
    row = await s.step(task, RECHECK_MS)
    assert row.borrowed == Decimal("1") and row.pending is None
    s.exchange.quota = Decimal("10")
    row = await s.step(task, WRITE_GAP_MS)
    assert row.status == "completed" and row.borrowed == Decimal("3")
    assert [r["amt"] for r in s.exchange.submitted] == ["1", "2"]


@pytest.mark.asyncio
@pytest.mark.parametrize("control", ["run", "stop"])
async def test_legacy_58350_pending_recovers_only_with_rejection_and_unchanged_balance(tmp_path, control):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("ZETA", "2")
    s.exchange.replies = [NetworkTransientError("timeout")]
    row = await s.step(task)
    row.pending.outcome_unknown = None  # Legacy checkpoint has no certainty flag.
    row.error_code = "58350"
    s.store.save(row)
    if control == "stop":
        await s.queue.control(task.task_id, "stop")
    original_get = s.exchange.get
    async def get(path, *, params, auth):
        if path == "/api/v5/asset/transfer-state":
            raise GatewayError("clientId is incorrect", code="58129")
        return await original_get(path, params=params, auth=auth)
    s.exchange.get = get
    s.exchange.debt = Decimal("1")  # Contradicting account evidence cannot be discarded.
    assert (await s.step(task, RECHECK_MS)).pending is not None
    s.exchange.debt = Decimal("0")
    row = await s.step(task, RECHECK_MS)
    assert row.pending is None and row.borrowed == 0 and row.attempts == 1
    assert row.status == ("waiting" if control == "run" else "stopped")
    assert len(s.exchange.submitted) == 1


@pytest.mark.asyncio
async def test_timeout_with_58350_and_missing_receipt_remains_pending(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("ZETA", "2")
    s.exchange.replies = [NetworkTransientError("ambiguous", code="58350", outcome_unknown=True)]
    row = await s.step(task)
    assert row.pending.outcome_unknown is True
    original_get = s.exchange.get
    async def get(path, *, params, auth):
        if path == "/api/v5/asset/transfer-state":
            raise GatewayError("clientId is incorrect", code="58129")
        return await original_get(path, params=params, auth=auth)
    s.exchange.get = get
    for _ in range(3):
        row = await s.step(task, RECHECK_MS)
        assert row.pending is not None and row.status == "reconciling"
    assert len(s.exchange.submitted) == 1


@pytest.mark.asyncio
async def test_resume_cannot_duplicate_another_active_currency_task(tmp_path):
    s = Scenario(tmp_path)
    first = await s.queue.add("ZETA", "2")
    await s.queue.control(first.task_id, "stop")
    assert (await s.step(first)).status == "stopped"
    await s.queue.add("ZETA", "3")
    with pytest.raises(ValueError, match="其他借币任务"):
        await s.queue.control(first.task_id, "run")
    assert s.store.get(first.task_id).status == "stopped"


@pytest.mark.asyncio
async def test_transfer_confirmation_allows_accrued_interest_and_clears_errors(tmp_path):
    s = transfer_scenario(tmp_path)
    task = await s.queue.add("ZETA", "2")
    s.exchange.replies = [NetworkTransientError("timeout")]
    s.exchange.quota = Decimal("1")
    await s.step(task)
    s.exchange.receipt["state"] = "success"
    s.exchange.cash = Decimal("-1.00001")
    s.exchange.debt = Decimal("1.00001")
    row = await s.step(task, RECHECK_MS)
    assert row.borrowed == Decimal("1") and row.pending is None
    assert row.error is None and row.error_code is None


def test_dashboard_resume_retains_target_and_rejects_duplicate_currency(tmp_path):
    gateway = Exchange()
    app = create_app(
        db_path=tmp_path / "okx.sqlite3", server_env=Environment.LIVE, dashboard_token="mock-dashboard",
        credentials_provider=lambda: gateway.credentials, portfolio_gateway_factory=lambda *args, **kwargs: gateway,
    )
    async def connect():
        pass
    gateway.connect = connect
    client = TestClient(app)
    headers = {"X-Dashboard-Token": "mock-dashboard"}
    route = "/api/spot-borrow/tasks"
    first = client.post(route, json={"ccy": "ZETA", "amount": "50000"}, headers=headers).json()
    store = SpotBorrowStore(tmp_path / "spot_borrow.sqlite3")
    task = store.get(first["task_id"])
    task.borrowed = Decimal("10000")
    task.status = "stopped"
    store.save(task)
    store.control(task.task_id, task.account, "run")
    row = client.get(route, headers=headers).json()[0]
    assert row["loop_active"] is True and row["remaining"] == "40000"
    assert client.post(f"{route}/{task.task_id}/stop", headers=headers).status_code == 204
    task = store.get(task.task_id)
    task.status = "stopped"
    store.save(task)
    assert client.post(f"{route}/{task.task_id}/resume", headers=headers).status_code == 204
    row = client.get(route, headers=headers).json()[0]
    assert row["target"] == "50000" and row["borrowed"] == "10000" and row["remaining"] == "40000"
    assert client.post(f"{route}/{task.task_id}/stop", headers=headers).status_code == 204
    task = store.get(task.task_id)
    task.status = "stopped"
    store.save(task)
    assert client.post(route, json={"ccy": "ZETA", "amount": "1"}, headers=headers).status_code == 201
    assert client.post(f"{route}/{task.task_id}/resume", headers=headers).status_code == 409
    assert not gateway.submitted
