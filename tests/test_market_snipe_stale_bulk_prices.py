"""Stale bulk prices must be re-read, never relabelled with local return time."""

import asyncio
from decimal import Decimal as D

import pytest
from test_market_snipe_probe_io import sample_gateway, sample_pipeline

from funding_arb.core.enums import OrderSide
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import now_ms


PRICE_PATHS = ("market/index-tickers", "public/mark-price")


def override_rows(gw, path, bulk_age, single_age, *, bulk_price="100", single_price="95"):
    original = gw.http.get
    observed = {}
    inst_id = "SOL-USDT" if path == PRICE_PATHS[0] else "SOL-USDT-SWAP"

    async def get(route, params=None, **kwargs):
        rows = await original(route, params=params, **kwargs)
        if route.removeprefix("/api/v5/") == path:
            single = "instId" in (params or {})
            for row in rows:
                if row.get("instId") != inst_id:
                    continue
                value = single_age if single else bulk_age
                if value == "missing":
                    row.pop("ts", None)
                elif value == "invalid":
                    row["ts"] = "invalid"
                else:
                    row["ts"] = str(now_ms() - value)
                key = "idxPx" if path == PRICE_PATHS[0] else "markPx"
                row[key] = single_price if single else bulk_price
                observed["single" if single else "bulk"] = dict(row)
        return rows

    gw.http.get = get
    return inst_id, observed


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PRICE_PATHS)
@pytest.mark.parametrize("bulk_age", [15000, 26000])
async def test_only_aged_required_rows_are_refreshed_with_exchange_timestamps(path, bulk_age):
    gw, state = sample_gateway()
    inst_id, observed = override_rows(gw, path, bulk_age, 600)
    try:
        result = await gw.get_account_sample_inputs(["SOL", "BTC"], ["SOL", "BTC"], [])
        key = "index" if path == PRICE_PATHS[0] else "mark"
        assert result[key][inst_id] == observed["single"]
        assert result[key][inst_id]["ts"] != observed["bulk"]["ts"]
        assert int(result[key][inst_id]["ts"]) < now_ms() - 500
        requests = [
            params for route, params in state["calls"] if route == path and "instId" in params
        ]
        assert (
            requests == [dict(instId=inst_id)]
            if path == PRICE_PATHS[0]
            else requests == [dict(instId=inst_id, instType="SWAP")]
        )
        assert not any(p.get("instId", "").startswith("BTC") for p in requests)
    finally:
        await gw.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PRICE_PATHS)
@pytest.mark.parametrize("bad", [26000, -1000, "missing", "invalid"])
async def test_failed_refresh_cannot_make_invalid_prices_fresh(path, bad):
    gw, state = sample_gateway()
    inst_id, observed = override_rows(gw, path, bad, bad)
    try:
        with pytest.raises(GatewayError, match="行情补查仍过期或时间异常"):
            await gw.get_account_sample_inputs(["SOL", "BTC"], ["SOL", "BTC"], [])
        requests = [
            p for route, p in state["calls"] if route == path and p.get("instId") == inst_id
        ]
        assert len(requests) == 1
    finally:
        await gw.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PRICE_PATHS)
async def test_older_single_response_cannot_replace_newer_valid_bulk_price(path):
    gw, _ = sample_gateway()
    inst_id, observed = override_rows(gw, path, 6000, 9000)
    try:
        result = await gw.get_account_sample_inputs(["SOL", "BTC"], ["SOL", "BTC"], [])
        key = "index" if path == PRICE_PATHS[0] else "mark"
        assert result[key][inst_id] == observed["bulk"]
        assert int(observed["single"]["ts"]) < int(result[key][inst_id]["ts"])
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_stale_bulk_prices_do_not_pause_real_risk_inventory_loop(tmp_path, monkeypatch):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch)
    state["bulk_stale_ms"] = 26000
    state["single_price_stale_ms"] = 600
    task.request = task.request.model_copy(update={"retry_interval_ms": 100})
    gw.fail_spot_at = {
        n: GatewayError("platform's loan quota is insufficient", code="51008") for n in range(1, 8)
    }
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 8)
        assert task.status == "completed", task.snapshot()
        assert len([r for r in gw.requests if r.side == OrderSide.SELL]) == 8
        assert task.spot_notional == task.hedged_notional == D(500)
        assert not task.pending and gw.spot + gw.perp == 0
        assert any(
            route == "market/index-tickers" and p.get("instId") == "SOL-USDT"
            for route, p in state["calls"]
        )
    finally:
        await engine.shutdown()
