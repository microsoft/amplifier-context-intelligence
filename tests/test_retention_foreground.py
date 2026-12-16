"""RST-1 disposable lifecycle/load regression, not a production benchmark.

Run with ``.venv/bin/python -m pytest tests/test_retention_foreground.py -q -s``.
The real lifespan, auth, HTTP handlers, queue, blob store and maintenance worker
run against tmp_path. Neo4j/schema/graph flushing use maintained doubles; the
event-dispatch handler writes a real blob instead of constructing a graph.
Results measure server-side interference, not network transport, Neo4j throughput,
Azure Files or deployment startup.

Timing uses a fixed three adjacent pairs, reversing order on the middle pair,
not retries until success. Every trial must satisfy functionality and the hard
deadline. Compare median *paired budget ratios* to limit host-load drift; retain
all p95/max observations, including outliers, without increasing any budget.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import sqlite3
import threading
import time
from collections import defaultdict
from contextlib import asynccontextmanager, contextmanager
from statistics import median
from unittest.mock import AsyncMock

import httpx
import pytest

from context_intelligence_server import blob_retention as r
from context_intelligence_server import main
from context_intelligence_server import preview_inventory as pi
from context_intelligence_server import retention_service as rs
from context_intelligence_server.blob_store import AsyncDiskBlobStore
from context_intelligence_server.config import Settings
from context_intelligence_server.registry import SessionRegistry
from tests.conftest import MockNeo4jDriver
from tests.test_online_retention import (
    _crash_preview_after_window,
    _preview_identity,
    finish,
    payload,
    until,
)

pytestmark = pytest.mark.raw_identity_factory

DATA_HEADERS = {"Authorization": "Bearer foreground-test"}
ADMIN_HEADERS = {"Authorization": "Bearer foreground-admin"}
# Local regression budgets, not new product SLAs. Relative comparisons alone
# amplify sub-millisecond baseline noise; keep an explicit absolute allowance.
STARTUP_ALLOWANCE_MS = 250.0
FOREGROUND_ALLOWANCE_MS = 100.0
DEADLINE_SECONDS = 5
PAIRS = 3
OPERATIONS = ("health", "status", "event_202", "event_to_blob", "query")


@asynccontextmanager
async def serving(root, state, monkeypatch, *, qualification=None):
    """Run the actual application lifespan; no socket or external DB is used."""
    settings = Settings(
        blob_path=str(root),
        queues_path=str(state / "queues"),
        api_keys_store_path=str(state / "keys.json"),
        entra_identities_store_path=str(state / "identities.json"),
        api_keys={hashlib.sha256(b"foreground-test").hexdigest(): {"id": "fixture"}},
        admin_api_key_sha256=hashlib.sha256(b"foreground-admin").hexdigest(),
        allow_unauthenticated=False,
        auth_mode="static",
        access_control_mode="compatibility",
        neo4j={
            "admin": {
                "url": "bolt://unused.invalid:7687",
                "username": "fixture",
                "password": "fixture",
                "access_mode": "WRITE",
            },
            "cypher_query": {
                "url": "bolt://unused.invalid:7687",
                "username": "fixture",
                "password": "fixture",
                "access_mode": "READ",
            },
        },
        recovery={"enabled": False},
        retention_resume=qualification,
    )
    # Fresh registries between trials: no carried-over counters, drainers,
    # locks or warmed queues. MonkeyPatch restores the global singleton too.
    with monkeypatch.context() as patch:
        import context_intelligence_server.neo4j_store as graph_module
        import context_intelligence_server.registry as registry_module

        registry = SessionRegistry()
        driver = MockNeo4jDriver(rows=[{"answer": 1}])
        driver.close = AsyncMock()
        driver.verify_connectivity = AsyncMock()
        patch.setattr(graph_module.AsyncGraphDatabase, "driver", lambda *a, **k: driver)
        patch.setattr(main, "ensure_neo4j_schema", AsyncMock(return_value=True))
        patch.setattr(graph_module.Neo4jGraphStore, "flush", AsyncMock())
        patch.setattr(main, "setup_logging", lambda: None)
        patch.setattr(main, "_settings", settings)
        patch.setattr(main, "registry", registry)
        patch.setattr(main.app.state, "registry", registry)
        patch.setattr(registry_module, "get_settings", lambda: settings)
        # Dispatch still traverses the real queue and drainer. The synthetic
        # handler writes a real blob instead of fabricating graph visibility.
        store = AsyncDiskBlobStore(root)

        async def process(worker, event, data, handlers, **kwargs):
            await store.write(worker.session_id, data["key"], {"value": data["key"]})

        patch.setattr(registry_module, "process_event", process)
        wrapper = main.create_asgi_app(settings)
        lifespan = main.lifespan(main.app)
        started = time.perf_counter()
        startup = asyncio.create_task(lifespan.__aenter__())
        entered = False
        try:
            await asyncio.wait_for(asyncio.shield(startup), DEADLINE_SECONDS)
            entered = True
            startup_ms = (time.perf_counter() - started) * 1000
            await until(lambda: main.app.state.identity_state == "ready")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=wrapper),
                base_url="http://test",
                headers=DATA_HEADERS,
            ) as client:
                yield client, main.app.state.retention_service, registry, startup_ms
        finally:
            # The caller releases its blocked I/O BEFORE leaving this context,
            # including assertion failures. Do not cancel admitted real I/O.
            if not entered:
                await startup
            await lifespan.__aexit__(None, None, None)


def tree(root, count=84):
    """Same deterministic disk population in baseline and recovery trials."""
    for index in range(count):
        payload(root, f"old-{index}", f"s{index % 3}")
    with r.RootLock(root):
        pass


def interrupted_preview(root):
    """Use the maintained crash fixture, but never silently test legacy v2."""
    admitted = _crash_preview_after_window(root)
    snapshot = json.loads((root / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes())
    assert snapshot["version"] == rs.PREVIEW_VERSION == 3
    assert snapshot["windows"] > 0 and snapshot["report"]["files"] > 0
    assert (root / r.METADATA / pi.DATABASE).is_file()
    return admitted


async def foreground(client, registry, *, clients=4, rounds=8):
    """Concurrent health/status, durable ingestion, blob readback and queries."""
    samples = defaultdict(list)

    async def timed(name, operation):
        start = time.perf_counter()
        result = await operation
        samples[name].append((time.perf_counter() - start) * 1000)
        return result

    async def lane(number):
        session = f"live-{number}"
        for index in range(rounds):
            key = f"event-{index}"
            health = await timed("health", client.get("/health"))
            assert health.status_code == 200 and health.json()["status"] == "ok"
            status = await timed("status", client.get("/status"))
            assert status.status_code == 200
            start = time.perf_counter()
            event = await timed(
                "event_202",
                client.post(
                    "/events",
                    json={
                        "event": "tool:post",
                        "workspace": "fixture",
                        "data": {
                            "session_id": session,
                            "timestamp": "2026-01-01T00:00:00Z",
                            "key": key,
                        },
                    },
                ),
            )
            assert event.status_code == 202, event.text
            # A 202 alone proves admission, not a working drainer/blob path.
            async with asyncio.timeout(DEADLINE_SECONDS):
                while True:
                    blob = await client.get(f"/blobs/{session}/{key}")
                    if blob.status_code != 404:
                        break
                    await asyncio.sleep(0.002)
            assert blob.status_code == 200, blob.text
            assert blob.json() == {"value": key}
            samples["event_to_blob"].append((time.perf_counter() - start) * 1000)
            query = await timed(
                "query",
                client.post("/cypher", json={"query": "RETURN 1 AS answer"}),
            )
            assert query.status_code == 200, query.text
            assert query.json()["results"] == [{"answer": 1}]

    started = time.perf_counter()
    async with asyncio.timeout(DEADLINE_SECONDS):
        await asyncio.gather(*(lane(n) for n in range(clients)))
        expected = clients * rounds
        await until(lambda: registry._written_total == expected)
    elapsed = time.perf_counter() - started
    assert registry._accepted_total == registry._written_total == expected
    assert registry._write_retries_total == 0
    # Use nearest-rank percentiles; retain count/max so a percentile cannot
    # hide a stalled request in these intentionally small local trials.
    result = {
        name: {
            "count": len(values),
            "p95_ms": sorted(values)[math.ceil(len(values) * 0.95) - 1],
            "max_ms": max(values),
        }
        for name, values in samples.items()
    }
    result["events_per_second"] = expected / elapsed
    return result


def paired_comparison(measurements):
    """Apply unchanged budgets within pairs before taking their median.

    Pooling baselines first can hide a regression in a quiet pair behind a
    different, busy baseline. A fixed majority must meet each original bound;
    a lone scheduling spike cannot decide the test. No trial is retried or
    dropped, and functional assertions/timeouts are never aggregated.
    """
    assert len(measurements) == PAIRS
    ratios = defaultdict(list)
    for pair in measurements:
        baseline, recovery = pair["baseline"], pair["recovery"]
        ratios["startup_ms"].append(
            recovery["startup_ms"] / (baseline["startup_ms"] * 3 + STARTUP_ALLOWANCE_MS)
        )
        for name in OPERATIONS:
            for percentile in ("p95_ms", "max_ms"):
                ratios[f"{name}.{percentile}"].append(
                    recovery[name][percentile]
                    / (baseline[name][percentile] * 3 + FOREGROUND_ALLOWANCE_MS)
                )
        # Avoid a vacuous availability-only result with requests serialized.
        ratios["throughput"].append(
            baseline["events_per_second"] / 4 / recovery["events_per_second"]
        )
    medians = {name: median(values) for name, values in ratios.items()}
    assert all(value <= 1 for value in medians.values()), (medians, dict(ratios))
    return medians


@pytest.mark.parametrize(
    "metric",
    ["startup_ms", "throughput"]
    + [f"{name}.{p}" for name in OPERATIONS for p in ("p95_ms", "max_ms")],
)
def test_paired_comparison_preserves_each_budget(metric):
    def observation():
        return {
            "startup_ms": 10.0,
            "events_per_second": 100.0,
            **{name: {"p95_ms": 73.0, "max_ms": 73.0} for name in OPERATIONS},
        }

    pairs = [
        {"baseline": observation(), "recovery": observation()} for _ in range(PAIRS)
    ]
    for index in range(PAIRS):
        value = pairs[index]["recovery"]
        if metric == "startup_ms":
            value["startup_ms"] = 281.0  # Original 3*10 + 250 budget is 280.
        elif metric == "throughput":
            value["events_per_second"] = 24.0  # Original minimum is 100/4.
        else:
            name, percentile = metric.split(".")
            value[name][percentile] = 336.0  # Original 3*73 + 100 budget is 319.
        if index == 0:
            paired_comparison(pairs)  # A single outlier is retained, not decisive.
        else:
            with pytest.raises(AssertionError):
                paired_comparison(pairs)  # A repeated breach must still fail.


def test_comparison_normalizes_within_pairs_not_pooled_baselines():
    pairs = []
    for baseline in (1.0, 1000.0, 1.0):
        observation = {
            "startup_ms": 1.0,
            "events_per_second": 100.0,
            **{name: {"p95_ms": baseline, "max_ms": baseline} for name in OPERATIONS},
        }
        pairs.append(
            {
                "baseline": observation,
                "recovery": {
                    **observation,
                    "event_to_blob": {"p95_ms": 336.0, "max_ms": 336.0},
                },
            }
        )
    with pytest.raises(AssertionError):
        paired_comparison(pairs)


@pytest.mark.parametrize("stage", ["read", "corrupt-read", "decode"])
async def test_blocked_preview_recovery_foreground(
    tmp_path, monkeypatch, stage, record_property
):
    """Every request and real blob write/read must finish before I/O release."""
    measurements = []
    for repeat in range(PAIRS):
        pair = {}
        order = (
            ("baseline", "recovery") if repeat % 2 == 0 else ("recovery", "baseline")
        )
        for name in order:
            directory = tmp_path / f"{repeat}-{name}"
            root = directory / "blobs"
            await asyncio.to_thread(tree, root)
            if name == "recovery":
                pair[name] = await blocked_trial(
                    root, directory / "state", monkeypatch, stage
                )
            else:
                async with serving(root, directory / "state", monkeypatch) as trial:
                    client, service, registry, startup_ms = trial
                    await service._recovery_task
                    pair[name] = await foreground(client, registry)
                    pair[name]["startup_ms"] = startup_ms
        measurements.append(pair)
        print(
            "RST1 "
            + json.dumps({"stage": stage, "pair": repeat, **pair}, sort_keys=True)
        )
    record_property("rst1_measurements", json.dumps(measurements, sort_keys=True))
    medians = paired_comparison(measurements)
    print(
        "RST1_PAIRED "
        + json.dumps({"stage": stage, "median_budget_ratios": medians}, sort_keys=True)
    )


async def blocked_trial(root, state, monkeypatch, stage):
    admitted = await asyncio.to_thread(interrupted_preview, root)
    if stage == "corrupt-read":
        (root / r.METADATA / rs.PREVIEW_SNAPSHOT).write_text("{")
    entered, release = threading.Event(), threading.Event()
    thread_ids = set()

    def block():
        thread_ids.add(threading.get_ident())
        entered.set()
        assert release.wait(15), "test failed to release blocked maintenance I/O"

    with monkeypatch.context() as patch:
        if stage in {"read", "corrupt-read"}:
            real_open = os.open

            def blocked_open(name, flags, *args, **kwargs):
                fd = real_open(name, flags, *args, **kwargs)
                if name == rs.PREVIEW_SNAPSHOT and "dir_fd" in kwargs:
                    try:
                        block()  # Descriptor open, maintenance lease held.
                    except BaseException:
                        os.close(fd)
                        raise
                return fd

            patch.setattr(os, "open", blocked_open)
        elif stage == "decode":
            decode = rs.RetentionService._decode_snapshot

            def blocked_decode(self, body):
                block()
                return decode(self, body)

            patch.setattr(rs.RetentionService, "_decode_snapshot", blocked_decode)

        # Finally is INSIDE the lifespan: an assertion must release the real
        # thread before shutdown tries to drain it.
        async with serving(root, state, monkeypatch) as trial:
            client, service, registry, startup_ms = trial
            try:
                await until(entered.is_set)
                assert len(thread_ids) == 1
                url = f"/admin/blobs/prune/{admitted['id']}"
                assert (await client.get(url, headers=ADMIN_HEADERS)).status_code == 503
                recovery = await foreground(client, registry)
                recovery["startup_ms"] = startup_ms
                assert not release.is_set(), (
                    "foreground ran after recovery was released"
                )
                assert not service._recovery_task.done()
            finally:
                release.set()
            await service._recovery_task
            if stage == "corrupt-read":
                assert (await client.get(url, headers=ADMIN_HEADERS)).status_code == 503
                assert service.task is None
            else:
                await finish(service)
                recovered = service.status(admitted["id"])
                assert recovered["state"] == "ready", recovered
                assert _preview_identity(recovered) == _preview_identity(admitted)
                assert recovered["confirmed"] is False
                assert recovered["report"]["deleted"] == 0
            assert (await client.get("/health")).status_code == 200
    return recovery


@contextmanager
def observed_inventory_windows(monkeypatch):
    """Count successful real v3 transactions, not calls to the legacy scanner."""
    committed = []
    scan = r.scan_window
    inventory_window = rs.RetentionService._inventory_window

    def bounded_scan(*args, **kwargs):
        # Controlled, bounded slow storage; real enumeration/metadata I/O and
        # SQLite transactions still happen. Legacy v2 must fail this assertion.
        assert isinstance(kwargs["progress"].inventory, pi.Inventory)
        time.sleep(0.005)
        return scan(*args, **kwargs, max_entries=4, max_candidates=4, budget_ns=10**9)

    def committed_window(self):
        assert self._preview_protocol == 3
        result = inventory_window(self)
        committed.append(threading.get_ident())
        return result

    with monkeypatch.context() as patch:
        patch.setattr(r, "scan_window", bounded_scan)
        patch.setattr(rs.RetentionService, "_inventory_window", committed_window)
        yield committed


async def test_active_preview_recovery_load_comparison(
    tmp_path, monkeypatch, record_property
):
    """Alternate three baseline/recovery pairs while the worker makes progress."""
    measurements = []
    for repeat in range(PAIRS):
        pair = {}
        # Reverse order on alternate pairs to expose simple warm-cache bias.
        order = (False, True) if repeat % 2 == 0 else (True, False)
        for recovering in order:
            name = "recovery" if recovering else "baseline"
            root = tmp_path / f"{repeat}-{name}" / "blobs"
            await asyncio.to_thread(tree, root, 1200)
            admitted = (
                await asyncio.to_thread(interrupted_preview, root)
                if recovering
                else None
            )
            with observed_inventory_windows(monkeypatch) as committed:
                async with serving(root, root.parent / "state", monkeypatch) as trial:
                    client, service, registry, startup_ms = trial
                    await service._recovery_task
                    if recovering:
                        await until(committed.__len__)
                    before = len(committed)
                    files_before = service.report.files if recovering else 0
                    result = await foreground(client, registry, rounds=12)
                    result["startup_ms"] = startup_ms
                    result["scan_windows_during_load"] = len(committed) - before
                    if recovering:
                        assert len(committed) > before, (
                            "recovery did no work under load"
                        )
                        assert len(set(committed)) == 1, "parallel maintenance workers"
                        public = service.status()
                        result["preview_protocol"] = service._preview_protocol
                        result["inventory_files_during_load"] = (
                            public["report"]["files"] - files_before
                        )
                        assert result["inventory_files_during_load"] > 0
                        assert service.task is not None and not service.task.done(), (
                            "workload did not overlap the full recovery interval"
                        )
                    else:
                        assert not committed and service.task is None
                    pair[name] = result
                    if admitted is not None:
                        # Cooperatively stop only this disposable preview;
                        # no apply, cancellation or approval request is sent.
                        assert service.status(admitted["id"])["confirmed"] is False
                        assert service.report.deleted == 0
            if recovering:
                # After shutdown there is no concurrent inventory writer. Check
                # durable work, not just invocation counts of a legacy scanner.
                with sqlite3.connect(root / r.METADATA / pi.DATABASE) as db:
                    saved = json.loads(
                        db.execute("SELECT body FROM state WHERE id=1").fetchone()[0]
                    )
                    accounted = db.execute(
                        "SELECT count(*) FROM names WHERE done=1"
                    ).fetchone()[0]
                assert saved["identity"]["id"] == admitted["id"]
                assert saved["windows"] >= public["windows"]
                assert saved["report"]["files"] >= public["report"]["files"]
                # Completed sessions compact per-file keys into one marker.
                assert accounted > 0
                assert saved["report"]["deleted"] == 0
        measurements.append(pair)
        print("RST1_LOAD " + json.dumps({"pair": repeat, **pair}, sort_keys=True))
    record_property("rst1_load_measurements", json.dumps(measurements, sort_keys=True))
    medians = paired_comparison(measurements)
    print(
        "RST1_LOAD_PAIRED "
        + json.dumps({"median_budget_ratios": medians}, sort_keys=True)
    )
