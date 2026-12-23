"""Unit tests for WP-05: SqliteStateStore crash recovery and HTTP alert notifiers."""

import asyncio
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import Any

import httpx

from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.types import FillEvent, OrderState
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.monitor.notifier import (
    AlertSeverity,
    BaseNotifier,
    CompositeNotifier,
    TelegramNotifier,
    WebhookNotifier,
    WxPusherNotifier,
)
from funding_arb.storage.state_store import SqliteStateStore


def test_halted_task_reserves_pair_until_last_order_settles(tmp_path: Path) -> None:
    async def run() -> None:
        store = SqliteStateStore(tmp_path / "locks.db")
        await store.initialize()
        pair = ("BTC-USDT", "BTC-USDT-SWAP")
        await store.save_task_config("old", "{}", state=TaskState.HALTED,
                                     spot_symbol=pair[0], perp_symbol=pair[1])
        order = OrderState(
            client_order_id="m1", exchange_order_id="e1", venue=VenueId.OKX,
            symbol=pair[0], inst_type=InstrumentType.SPOT, side=OrderSide.BUY,
            order_type=OrderType.LIMIT, price=Decimal("50000"), qty_base=Decimal("1"),
            status=OrderStatus.CANCELING,
        )
        await store.save_order("old", order)
        assert await store.find_unsettled_task(*pair, excluding="new") == "old"
        assert await store.find_unsettled_task(pair[0], "ETH-USDT-SWAP", excluding="new") == "old"
        assert await store.find_unsettled_task(*pair, excluding="old") is None
        order.status = OrderStatus.CANCELED
        await store.save_order("old", order)
        assert await store.find_unsettled_task(*pair, excluding="new") is None
        await store.close()

    asyncio.run(run())


def test_sqlite_state_store_wal_50_fills_idempotent_crash_recovery(tmp_path: Path) -> None:
    db_file = tmp_path / "nested" / "arb_state.sqlite3"
    hedging_cfg = HedgingConfig(compensate_base_fee=True)
    live_acc = ExposureAccumulator("BTC", OrderSide.SELL, hedging_cfg)

    fills: list[FillEvent] = []
    for i in range(50):
        is_maker = i % 2 == 0
        fill = FillEvent(
            fill_id=f"fill_{i}",
            client_order_id=f"cl_{i // 2}",
            exchange_order_id=f"ex_{i // 2}",
            venue=VenueId.OKX,
            symbol="BTC-USDT" if is_maker else "BTC-USDT-SWAP",
            inst_type=InstrumentType.SPOT if is_maker else InstrumentType.PERP,
            leg_type=LegType.SPOT if is_maker else LegType.PERP,
            leg_role=LegRole.MAKER if is_maker else LegRole.TAKER,
            side=OrderSide.BUY if is_maker else OrderSide.SELL,
            fill_price=Decimal("60000.5"),
            fill_qty_base=Decimal("0.012") if is_maker else Decimal("0.01"),
            fee=Decimal("0.000012") if is_maker else Decimal("0.3"),
            fee_ccy="BTC" if is_maker else "USDT",
            is_maker=is_maker,
            ts_ms=1700000000000 + i * 100,
        )
        fills.append(fill)
        assert live_acc.record_fill(fill)

    async def _write_and_recover() -> tuple[ExposureAccumulator, tuple[TaskState, str] | None, str]:
        store = SqliteStateStore(db_file)
        await store.initialize()

        # Verify WAL journal mode
        with sqlite3.connect(str(db_file)) as check_conn:
            mode = check_conn.execute("PRAGMA journal_mode;").fetchone()[0]

        await store.save_task_state("task-recover-50", TaskState.RUNNING, '{"slice":25}')
        await store.save_task_state("task-recover-50", TaskState.HEDGING, '{"slice":26}')
        await store.save_order(
            "task-recover-50",
            OrderState(
                client_order_id="cl_0",
                exchange_order_id="ex_0",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.SPOT,
                side=OrderSide.BUY,
                order_type=OrderType.POST_ONLY,
                price=Decimal("60000.0"),
                qty_base=Decimal("0.024"),
                filled_qty_base=Decimal("0.012"),
                avg_fill_price=Decimal("60000.5"),
                fee_paid=Decimal("0.000012"),
                fee_ccy="BTC",
                status=OrderStatus.PARTIALLY_FILLED,
            ),
        )

        # Write all 50 fills + duplicate writes (must be ignored idempotently)
        for f in fills:
            await store.save_fill("task-recover-50", f)
        for f in fills[:10]:
            await store.save_fill("task-recover-50", f)

        await store.close()

        # Simulate process restart with a fresh SqliteStateStore and ExposureAccumulator
        reopened = SqliteStateStore(db_file)
        await reopened.initialize()
        loaded_state = await reopened.load_task_state("task-recover-50")
        recovered_acc = ExposureAccumulator("BTC", OrderSide.SELL, hedging_cfg)
        replayed = await reopened.replay_into_accumulator("task-recover-50", recovered_acc)
        assert replayed == 50
        await reopened.close()
        return recovered_acc, loaded_state, str(mode)

    recovered_acc, loaded_state, journal_mode = asyncio.run(_write_and_recover())
    assert journal_mode.lower() == "wal"
    assert loaded_state == (TaskState.HEDGING, '{"slice":26}')
    assert recovered_acc.raw_net_delta_base == live_acc.raw_net_delta_base
    assert recovered_acc.gross_maker_filled_base == live_acc.gross_maker_filled_base
    # 25 maker fills * (0.012 - 0.000012) - 25 taker fills * 0.01 = 0.2997 - 0.25 = 0.0497 BTC
    assert recovered_acc.raw_net_delta_base == Decimal("0.0497")


def test_http_notifiers_payloads_and_non_blocking_error_isolation() -> None:
    sent_requests: list[tuple[str, dict[str, Any]]] = []

    def ok_handler(request: httpx.Request) -> httpx.Response:
        sent_requests.append((str(request.url), json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json={"ok": True})

    def fail_handler(request: httpx.Request) -> httpx.Response:
        if "timeout" in str(request.url):
            raise httpx.ReadTimeout("Simulated 3s timeout")
        return httpx.Response(500, text="Internal Server Error")

    class RaisingNotifier(BaseNotifier):
        async def send_alert(
            self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
        ) -> None:
            raise RuntimeError("boom")

    async def _run() -> None:
        ok_transport = httpx.MockTransport(ok_handler)
        tg = TelegramNotifier("bot_tok", "chat_99", transport=ok_transport)
        wx = WxPusherNotifier("wx_tok", ["uid_1", "uid_2"], transport=ok_transport)
        wh = WebhookNotifier("https://hooks.example.com/arb", transport=ok_transport)

        comp = CompositeNotifier([tg, wx, wh])
        await comp.send_alert("Hedge Alert", "Filled 0.5 BTC", AlertSeverity.WARNING)

        # Error / timeout resilience: must NOT raise!
        fail_transport = httpx.MockTransport(fail_handler)
        tg_fail = TelegramNotifier("bot_tok", "chat_99", transport=fail_transport)
        wh_timeout = WebhookNotifier("https://hooks.example.com/timeout", transport=fail_transport)
        comp_resilient = CompositeNotifier([RaisingNotifier(), tg_fail, wh_timeout, wh])
        await comp_resilient.send_alert("Critical", "Test isolation", AlertSeverity.CRITICAL)

    asyncio.run(_run())

    assert len(sent_requests) == 4
    tg_url, tg_body = next(r for r in sent_requests if "api.telegram.org" in r[0])
    assert tg_url == "https://api.telegram.org/botbot_tok/sendMessage"
    assert tg_body["chat_id"] == "chat_99"
    assert tg_body["text"] == "Hedge Alert\nFilled 0.5 BTC"

    wx_url, wx_body = next(r for r in sent_requests if "wxpusher" in r[0])
    assert wx_url == "https://wxpusher.zjiecode.com/api/send/message"
    assert wx_body["appToken"] == "wx_tok"
    assert wx_body["uids"] == ["uid_1", "uid_2"]

    wh_bodies = [b for u, b in sent_requests if "hooks.example.com" in u]
    assert len(wh_bodies) == 2
    assert wh_bodies[0] == {"title": "Hedge Alert", "message": "Filled 0.5 BTC", "severity": "WARNING"}
    assert wh_bodies[1] == {"title": "Critical", "message": "Test isolation", "severity": "CRITICAL"}
