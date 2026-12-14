"""Offline: real OKX reads/cache/quota limiter, real V2/SQLite, simulated fills.

Set SNIPE_TESTS_DIR to this checkout's tests; PYTHONPATH selects baseline/candidate
src. Uses only temporary risk/execution databases and a closed mock transport.
"""

import argparse
import asyncio
import gc
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time

sys.path.insert(0, os.environ["SNIPE_TESTS_DIR"])
from test_market_snipe_latency import add_rejected_history
from test_market_snipe_probe_io import sample_pipeline
from funding_arb.core.enums import OrderSide, OrderStatus
from funding_arb.core.exceptions import GatewayError


def summary(xs):
    if not xs:
        return None
    s = sorted(xs)
    # Nearest-rank percentile, including the upper tail for small samples.
    return dict(
        n=len(xs),
        mean=round(statistics.mean(xs), 3),
        p50=round(statistics.median(xs), 3),
        p95=round(s[(95 * len(s) + 99) // 100 - 1], 3),
        maximum=round(s[-1], 3),
    )


async def once(history, misses, thin, args):
    with tempfile.TemporaryDirectory(prefix="probe-io-offline-") as folder:
        os.environ["FUNDING_ARB_OKX_RISK_DB"] = str(Path(folder) / "risk.sqlite")
        symbols = ["SOL", "BTC", "ETH", "APE", "BABY", "WLFI", "BERA", "BARD"][: args.assets]
        target = "500" if misses else "7500"
        engine, gw, task, state = await sample_pipeline(
            Path(folder),
            None,
            target,
            delay=args.latency_ms / 1000,
            limited=True,
            thin=thin,
            symbols=symbols,
        )
        task.request = task.request.model_copy(update={"retry_interval_ms": 1000})
        add_rejected_history(task, history)
        gw.fail_spot_at = {
            n: GatewayError("platform's loan quota is insufficient", code="51008")
            for n in range(1, misses + 1)
        }
        sent = []
        confirmed = {}
        first_reads = None
        auth = []
        original_account = engine._account_order

        def account(t, o, s):
            if s.status == OrderStatus.FILLED and o.request.side == OrderSide.SELL:
                confirmed.setdefault(o.request.client_order_id, time.monotonic_ns())
            return original_account(t, o, s)

        engine._account_order = account
        original_place = gw.place_order

        async def place(req, *, pre_submit_check=None):
            nonlocal first_reads

            def check():
                if pre_submit_check:
                    pre_submit_check()
                if req.side == OrderSide.SELL:
                    sent.append((req.client_order_id, time.monotonic_ns()))

            try:
                if req.side == OrderSide.SELL and first_reads is None:
                    first_reads = len(state["calls"])
                result = await original_place(req, pre_submit_check=check)
            except GatewayError:
                await asyncio.sleep(0.026)
                raise
            await asyncio.sleep(0.25)
            return result

        gw.place_order = place
        original_fill = gw._fill

        async def fill(*values):
            await asyncio.sleep(0.15)
            return await original_fill(*values)

        gw._fill = fill
        original_auth = engine.risk.authorize

        async def authorize(*values):
            started = time.monotonic_ns()
            try:
                return await original_auth(*values)
            finally:
                auth.append((time.monotonic_ns() - started) / 1e6)

        engine.risk.authorize = authorize
        started = time.monotonic_ns()
        try:
            await engine.control(task.task_id, "start")
            await asyncio.wait_for(task.runner, 90 + misses * 4)
            assert task.status == "completed", task.snapshot()
            probes = [(b[1] - a[1]) / 1e6 for a, b in zip(sent, sent[1:])][:misses]
            successful = [(cid, stamp) for cid, stamp in sent if cid in confirmed]
            gaps = [(b[1] - confirmed[a[0]]) / 1e6 for a, b in zip(successful, successful[1:])]
            orders = list(task.orders.values())
            warm = state["calls"][first_reads:]
            result = dict(
                history=history,
                assets=args.assets,
                misses=misses,
                thin_spot=thin,
                startup_to_wire_ms=round((sent[0][1] - started) / 1e6, 3),
                probe_ms=summary(probes),
                probe_samples_ms=probes,
                attempts_per_minute=round(60000 / statistics.mean(probes), 3) if probes else None,
                gap_ms=summary(gaps),
                gap_samples_ms=gaps,
                three_fills_ms=round((confirmed[successful[2][0]] - successful[0][1]) / 1e6, 3)
                if len(successful) >= 3
                else None,
                risk_ms=summary(auth),
                hedge_ms=summary(
                    [
                        o.timings["hedge_dispatch_ms"]
                        for o in orders
                        if "hedge_dispatch_ms" in o.timings
                    ]
                ),
                sample_ms=summary(
                    [
                        o.timings["account_sample_ms"]
                        for o in orders
                        if o.timings.get("account_sample_ms", 0) > 0
                    ]
                ),
                warm_sample_ms=summary(
                    [
                        o.timings["account_sample_ms"]
                        for o in orders
                        if o.timings.get("account_sample_ms", 0) > 0
                        and o.request.client_order_id != sent[0][0]
                    ]
                ),
                warm_reads=len(warm),
                warm_books=sum(p == "market/books" for p, _ in warm),
                warm_perp_deep_reads=sum(
                    p == "market/books" and q.get("sz") == "400" and q["instId"] == task.perp_symbol
                    for p, q in warm
                ),
                actual_spot_orders=len(sent),
                fills=len((await engine.store.load())["fills"]),
            )
            print(json.dumps(result), flush=True)
            assert not task.pending and gw.spot + gw.perp == 0
        finally:
            await engine.shutdown()
    gc.collect()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--misses", type=int, default=32)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--latency-ms", type=int, default=35)
    parser.add_argument("--assets", type=int, choices=range(2, 9), default=8)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        await once(0, 3, True, args)
        return
    for history in (0, 150000):
        for _ in range(args.runs):
            await once(history, 0, False, args)
        await once(history, args.misses, True, args)


if __name__ == "__main__":
    asyncio.run(main())
