"""Closed transport benchmark with real 47-task history and 20Hz UI notifications."""

import argparse, asyncio, json, os, shutil, statistics, time
from pathlib import Path
from types import SimpleNamespace

repo = Path(__file__).resolve().parents[1]
os.environ["SNIPE_TESTS_DIR"] = str(repo / "tests")
ns = {
    "__name__": "offline_benchmark",
    "__file__": str(repo / "scripts/benchmark_market_snipe_probe_io.py"),
}
exec(compile(Path(ns["__file__"]).read_text(), ns["__file__"], "exec"), ns)
from funding_arb.core.enums import Environment
from funding_arb.server.app import _DashboardWsHub
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore

parser = argparse.ArgumentParser()
parser.add_argument("--metrics", required=True)
parser.add_argument("--misses", type=int, default=24)
parser.add_argument("--history", type=int, default=150000)
parser.add_argument("--history-db", required=True)
args = parser.parse_args()
metrics = Path(args.metrics)
metrics.write_text("")
original_pipeline = ns["sample_pipeline"]


def forbidden(*values, **kwargs):
    raise AssertionError("Offline dashboard forbids exchange access")


class Sink:
    async def send_json(self, data):
        json.dumps(data, separators=(",", ":"), ensure_ascii=False)

    async def close(self, **kwargs):
        pass


def summary(xs):
    if not xs:
        return None
    s = sorted(xs)
    return dict(
        n=len(s),
        mean=round(statistics.mean(s), 3),
        p50=round(statistics.median(s), 3),
        p95=round(s[(95 * len(s) + 99) // 100 - 1], 3),
        maximum=round(s[-1], 3),
    )


async def pipeline(*values, **kwargs):
    engine, gw, task, state = await original_pipeline(*values, **kwargs)
    db = Path(values[0]) / "display-history.sqlite3"
    shutil.copy(args.history_db, db)
    store = SqliteStateStore(db)
    await store.initialize()
    supervisor = TaskSupervisor(
        state_store=store,
        state_db_path=str(db),
        server_env=Environment.LIVE,
        simulated=False,
        credentials_provider=forbidden,
        gateway_factory=forbidden,
    )
    reads = []
    lags = []
    original_list = supervisor.list_tasks

    async def read():
        start = time.monotonic_ns()
        try:
            return await original_list()
        finally:
            reads.append((time.monotonic_ns() - start) / 1e6)

    supervisor.list_tasks = read
    hub = _DashboardWsHub(
        supervisor, server_env=Environment.LIVE, simulated=False, push_interval_sec=1
    )
    await hub.add_client(Sink())
    hub.start()
    previous = engine.on_change

    def change():
        hub.notify_change()
        if previous:
            previous()

    engine.on_change = change

    async def updates():
        while True:
            started = time.monotonic()
            await asyncio.sleep(0.05)
            lags.append(max(0, (time.monotonic() - started - 0.05) * 1000))
            hub.notify_change()

    ticker = asyncio.create_task(updates())
    shutdown = engine.shutdown

    async def close():
        try:
            await shutdown()
        finally:
            ticker.cancel()
            await asyncio.gather(ticker, return_exceptions=True)
            await hub.stop()
            await store.close()
            with metrics.open("a") as out:
                out.write(
                    json.dumps(
                        dict(
                            case=len(metrics.read_text().splitlines()),
                            warm_ui_read_ms=summary(reads[1:]),
                            event_loop_lag_ms=summary(lags),
                            ui_builds=len(reads),
                        )
                    )
                    + "\n"
                )

    engine.shutdown = close
    return engine, gw, task, state


ns["sample_pipeline"] = pipeline


async def main():
    options = SimpleNamespace(assets=6, latency_ms=35)
    await ns["once"](args.history, 0, False, options)
    await ns["once"](args.history, args.misses, True, options)


asyncio.run(main())
