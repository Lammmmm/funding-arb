"""Several orders in one OKX request: every order has its own result."""

import json
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from okx_test_transport import OkxMockTransport

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import InstrumentType, MarginMode, OrderSide, OrderType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    GatewayError,
    NetworkTransientError,
    OrderNotFoundError,
    RateLimitError,
)
from funding_arb.core.types import AmendOrderRequest, InstrumentMeta, OrderRequest
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import (
    OKX_RATE_LIMIT_RULES,
    OkxRateLimiter,
    classify_okx_endpoint_bucket,
)

POOL = "Order failed. platform's loan quota is insufficient."
META = InstrumentMeta(
    venue=VenueId.OKX, symbol="MOVE-USDT", inst_type=InstrumentType.MARGIN, base_ccy="MOVE",
    quote_ccy="USDT", tick_size=D("0.00001"), lot_size=D("0.01"), min_size=D(1), inst_id_code=77,
)


def sale(number, coins="1000"):
    return OrderRequest(f"s{number}", VenueId.OKX, "MOVE-USDT", InstrumentType.MARGIN, OrderSide.SELL,
                        OrderType.LIMIT, D(coins), D("0.02"), margin_mode=MarginMode.CROSS,
                        auto_borrow_repay=True, tag="ms1")


def move(number, price="0.0199"):
    return AmendOrderRequest(VenueId.OKX, "MOVE-USDT", InstrumentType.MARGIN,
                             client_order_id=f"s{number}", new_price=D(price), side=OrderSide.SELL)


def item(cid, code="0", text="", order_id="x"):
    return {"clOrdId": cid, "ordId": order_id if code == "0" else "", "sCode": code, "sMsg": text}


def gateway(answer, meta=META):
    sent = []

    def handler(request):
        sent.append((request.url.path, json.loads(request.content or b"null")))
        status, body = answer(*sent[-1])
        return httpx.Response(status, json=body)

    gw = OkxExchangeGateway(
        ExchangeConfig(), ExchangeCredentials(api_key="k", api_secret="s", passphrase="p"),
        AsyncEventBus(), http_transport=OkxMockTransport(handler))
    gw.rate_limiter = gw.http.rate_limiter = OkxRateLimiter()
    gw.get_instrument_meta = AsyncMock(return_value=meta)
    return gw, sent


@pytest.mark.asyncio
@pytest.mark.parametrize("top,codes", [
    ("0", ["0", "0", "0"]), ("2", ["51008", "0", "0"]), ("1", ["51008", "51008", "51008"]),
])
async def test_each_order_is_accepted_or_refused_on_its_own(top, codes):
    gw, sent = gateway(lambda path, body: (200, {"code": top, "msg": "", "data": [
        item(o["clOrdId"], code, POOL if code != "0" else "")
        for o, code in zip(body, codes, strict=True)]}))
    checks = []
    results = await gw.place_orders([sale(n) for n in range(3)], pre_submit_check=lambda: checks.append(1))
    assert len(sent) == 1 and sent[0][0] == "/api/v5/trade/batch-orders" and checks == [1]
    assert {(o["ordType"], o["px"], o["side"], o["tag"]) for o in sent[0][1]} == {
        ("limit", "0.02", "sell", "ms1")}
    for number, (code, result) in enumerate(zip(codes, results, strict=True)):
        if code == "0":
            assert result.client_order_id == f"s{number}" and result.qty_base == 1000
        else:
            assert result.code == "51008" and not result.outcome_unknown and POOL in str(result)
    await gw.http.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer,error,unknown", [
    ((200, {"code": "0", "msg": "", "data": [item("s0")]}), GatewayError, True),
    ((200, {"code": "0", "msg": "", "data": [item("s1"), item("s0")]}), GatewayError, True),
    ((502, {}), NetworkTransientError, True),
    ((429, {"code": "50011", "msg": "Too Many Requests"}), RateLimitError, False),
    ((200, {"code": "50014", "msg": "Parameter missing", "data": []}), GatewayError, False),
])
async def test_a_failure_of_the_whole_request_is_not_a_result_of_its_orders(answer, error, unknown):
    gw, _ = gateway(lambda path, body: answer)
    with pytest.raises(error) as caught:
        await gw.place_orders([sale(0), sale(1)])
    assert caught.value.outcome_unknown is unknown
    await gw.http.close()


@pytest.mark.asyncio
async def test_a_failed_local_check_sends_nothing():
    gw, sent = gateway(lambda path, body: (200, {"code": "0", "data": []}))

    def refuse():
        raise GatewayError("paused", code="LOCAL_SUBMISSION_ABORT")

    with pytest.raises(GatewayError, match="paused"):
        await gw.place_orders([sale(0), sale(1)], pre_submit_check=refuse)
    assert not sent
    await gw.http.close()


@pytest.mark.asyncio
async def test_price_changes_go_out_together_over_the_private_stream():
    gw, sent = gateway(lambda path, body: (200, {"code": "0", "data": []}))
    gw.ws._private_authed, frames = True, []

    async def send(raw):
        frame = json.loads(raw)
        frames.append(frame)
        rows = [item(a["clOrdId"], "51503" if a["clOrdId"] == "s1" else "0", "gone")
                for a in frame["args"]]
        await gw.ws.handle_private_message(json.dumps(
            {"id": frame["id"], "op": frame["op"], "code": "2", "msg": "", "data": rows}))

    gw.ws._private_ws = SimpleNamespace(send=send)
    results = await gw.amend_orders([move(n) for n in range(23)])
    assert [f["op"] for f in frames] == ["batch-amend-orders"] * 2 and not sent
    assert [len(f["args"]) for f in frames] == [20, 3]
    assert all(a["instIdCode"] == 77 and "instId" not in a and a["newPx"] == "0.0199"
               for f in frames for a in f["args"])
    assert isinstance(results[1], OrderNotFoundError) and len(results) == 23
    assert all(r.price == D("0.0199") for i, r in enumerate(results) if i != 1)

    async def silent(raw):
        raise ConnectionError("closed")

    gw.ws._private_ws = SimpleNamespace(send=silent)
    lost = await gw.amend_orders([move(0), move(1)])
    assert all(r.outcome_unknown for r in lost) and not sent  # Never sent a second time.
    await gw.http.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [True, False])
async def test_every_price_change_uses_a_slot(stream):
    """OKX counts orders here too. Ten steps of 20 orders in a second must not get it refused."""
    gw, _ = gateway(lambda path, body: (200, {"code": "0", "data": [
        item(o["clOrdId"]) for o in (body if isinstance(body, list) else [body])]}),
        META if stream else replace(META, inst_id_code=None))
    used, single = [], []

    async def acquire(bucket, identity, *, cost=1, **options):
        used.append((bucket, cost))
        single.append((bucket, identity.partition("|")[2]))
        return 0

    async def amend(rows):
        return [item(r["clOrdId"]) for r in rows]

    gw.rate_limiter = gw.http.rate_limiter = SimpleNamespace(
        acquire=acquire, record_success=AsyncMock(), record_rate_limit=AsyncMock(),
        uid_of=lambda api_key: "")
    gw.ws._private_authed, gw.ws._private_ws, gw.ws.amend_orders = stream, object(), amend
    await gw.amend_orders([move(n) for n in range(23)])
    assert [u for u in used if u[0] == "batch_amend"] == [("batch_amend", 20), ("batch_amend", 3)]
    rule = OKX_RATE_LIMIT_RULES["batch_amend"]
    assert 200 <= rule.max_requests <= 300 and rule.window_sec == 2
    gw.ws.amend_order = lambda row: amend([row])
    await gw.amend_order(move(0))  # One by one they count for their coin.
    assert single[-1] == ("trade_write", "MOVE-USDT")
    await gw.http.close()


@pytest.mark.asyncio
async def test_price_changes_and_cancels_over_rest():
    def answer(path, body):
        rows = [item(o["clOrdId"], "0" if n else "51400", "" if n else "closed")
                for n, o in enumerate(body)]
        return 200, {"code": "2", "msg": "", "data": rows}

    gw, sent = gateway(answer, replace(META, inst_id_code=None))
    results = await gw.amend_orders([move(0), move(1)])
    assert isinstance(results[0], GatewayError) and results[1].price == D("0.0199")
    await gw.cancel_orders("MOVE-USDT", [f"s{n}" for n in range(21)])
    assert [(path.rsplit("/", 1)[1], len(body)) for path, body in sent] == [
        ("amend-batch-orders", 2), ("cancel-batch-orders", 20), ("cancel-batch-orders", 1)]
    assert sent[1][1][0] == {"instId": "MOVE-USDT", "clOrdId": "s0"}
    await gw.http.close()


@pytest.mark.asyncio
async def test_a_rate_limit_on_batches_never_holds_back_single_orders():
    gw, _ = gateway(lambda path, body: (200, {"code": "1", "msg": "", "data": [
        item(o["clOrdId"], "50011", "Too Many Requests") for o in body]}))
    results = await gw.place_orders([sale(0), sale(1)])
    assert all(isinstance(r, RateLimitError) and not r.outcome_unknown for r in results)
    buckets = [classify_okx_endpoint_bucket("POST", "/api/v5/trade/" + path)
               for path in ("order", "batch-orders", "amend-batch-orders")]
    assert len(set(buckets)) == 3
    cooling = {bucket for bucket, _ in gw.rate_limiter._cooldown_until}
    assert cooling == {buckets[1]}
    await gw.http.close()


@pytest.mark.asyncio
async def test_every_order_of_a_batch_uses_a_slot():
    gw, _ = gateway(lambda path, body: (200, {"code": "0", "msg": "", "data": [
        item(o["clOrdId"]) for o in body]}))
    await gw.place_orders([sale(n) for n in range(7)])
    await gw.place_orders([sale(7)])
    used = {bucket: len(window) for (bucket, _), window in gw.rate_limiter._windows.items()}
    assert used["batch_place"] == 8
    await gw.http.close()
