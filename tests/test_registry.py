"""Tests for SessionRegistry and SessionWorker."""

import asyncio
import contextlib
import dataclasses
import gc
import json
import logging
import sqlite3
import time
import weakref
from collections import deque
from collections.abc import AsyncGenerator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI

import context_intelligence_server.registry as registry_module
from context_intelligence_server.blob_store import AsyncDiskBlobStore
from context_intelligence_server.queue_manager import QueueManager, Record
from context_intelligence_server.registry import (
    CompletedSession,
    SessionRegistry,
    SessionWorker,
)
from context_intelligence_server.services import HookStateService


class _RetentionQueue(QueueManager):
    """Observe only queue-created Records; never keep payloads or call histories."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.observed: list[tuple[weakref.ReferenceType[Record], int]] = []
        self.idle: dict[str, asyncio.Event] = {}
        self.trace: list[str] = []
        self.read_ready = asyncio.Event()
        self.read_ready.set()

    async def read_batch(self, session_id: str, max_items: int):
        await self.read_ready.wait()
        batch = await super().read_batch(session_id, max_items)
        self.observed.extend((weakref.ref(r), len(r.raw)) for r in batch.records)
        if not batch.records:
            # Runs after read_batch returns and the drainer enters its idle await.
            asyncio.get_running_loop().call_soon(self.idle[session_id].set)
        return batch

    async def commit(self, session_id: str, new_offset: int) -> None:
        self.trace.append("commit")
        await super().commit(session_id, new_offset)

    def live_count(self) -> int:
        gc.collect()
        return sum(ref() is not None for ref, _ in self.observed)


def _retention_worker(reg, qm, sid, monkeypatch):
    """Real drain/parse/queue path; scalar-only handler and graph test doubles."""
    async def flush():
        qm.trace.append("flush")

    async def close():
        qm.trace.append("close")

    async def dispatch(worker, event, data, handlers, **kwargs):
        qm.trace.append("dispatch")

    monkeypatch.setattr(registry_module, "setup_handlers", lambda services: {})
    monkeypatch.setattr(reg, "_process_one", dispatch)
    reg._queue_manager = qm
    reg._write_semaphore = asyncio.Semaphore(4)
    reg._max_delivery_attempts = 2
    worker = SessionWorker(
        session_id=sid, workspace="/ws",
        services=SimpleNamespace(graph=SimpleNamespace(
            flush=flush, close=close, discard_buffer=lambda: None,
        )),
    )
    reg._register_for_test(worker)
    qm.idle[sid] = asyncio.Event()
    return worker


async def _append_retention_records(qm, sid, generation=0, events=None):
    for index, event in enumerate(events or ["tool:pre"] * 3):
        await qm.append(sid, _line(event, "/ws", {
            "session_id": sid,
            "payload": f"{sid}:{generation}:{index}:" + chr(65 + index) * (1 << 20),
        }))


@pytest.mark.parametrize("worker_count", [1, 4])
async def test_idle_payload_retention(tmp_path, monkeypatch, worker_count):
    """An alive idle worker owns no completed Record, including repeated batches."""
    qm = _RetentionQueue(tmp_path / "retention")
    reg = SessionRegistry()
    workers = [_retention_worker(reg, qm, f"idle-{i}", monkeypatch)
               for i in range(worker_count)]
    tasks = []
    try:
        for worker in workers:
            await _append_retention_records(qm, worker.session_id)
            tasks.append(asyncio.create_task(reg.drain_worker(worker, flush_timeout=60)))
        for generation in range(2):
            for worker in workers:
                await asyncio.wait_for(qm.idle[worker.session_id].wait(), 5)
                assert await qm.pending_count(worker.session_id) == 0
            assert all(not task.done() for task in tasks)
            assert len(qm.observed) == worker_count * 3 * (generation + 1)
            assert all(size > (1 << 20) for _, size in qm.observed)
            assert qm.live_count() == 0, "completed Records retained by alive idle drainers"
            if generation == 0:
                # Do not let an awakened worker split the next seeded batch
                # while its three real append operations are still in progress.
                qm.read_ready.clear()
                for worker in workers:
                    qm.idle[worker.session_id].clear()
                    await _append_retention_records(qm, worker.session_id, generation=1)
                qm.read_ready.set()
        assert qm.trace.count("dispatch") == worker_count * 6
        assert qm.trace.count("commit") == worker_count * 2
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.wait_for(asyncio.gather(*tasks), 5)


async def test_idle_payload_callback_owner(tmp_path, monkeypatch):
    """Keep in-flight payloads, and rebind rather than mutate a callback's list."""
    qm = _RetentionQueue(tmp_path / "callback-owner")
    reg = SessionRegistry()
    worker = _retention_worker(reg, qm, "callback", monkeypatch)
    entered, release = asyncio.Event(), asyncio.Event()
    owned = []

    async def receipt(worker, records):
        owned.append(records)
        entered.set()
        await release.wait()
        assert len(records) == 3
        assert all(len(record.raw) > (1 << 20) for record in records)

    reg.on_batch_written = receipt
    await _append_retention_records(qm, worker.session_id)
    task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=60))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert not task.done()
        assert qm.live_count() == 3
        release.set()
        await asyncio.wait_for(qm.idle[worker.session_id].wait(), 5)
        assert not task.done()
        assert len(owned[0]) == 3
        assert qm.live_count() == 3  # Intentional external owner, not a leak.
        owned.clear()
        assert qm.live_count() == 0, "drainer retained callback records after owner release"
    finally:
        task.cancel()
        await asyncio.wait_for(task, 5)


@pytest.mark.parametrize("fault", [
    "transient", "deterministic", "poison", "isolation_abort",
    "notification", "read_error", "cancel_flush", "terminal",
])
async def test_payload_lifetime_faults(tmp_path, monkeypatch, fault):
    """Exercise real retry, isolation, finalization and supervision with real offsets."""
    qm = _RetentionQueue(tmp_path / "faults")
    reg = SessionRegistry()
    worker = _retention_worker(reg, qm, "fault", monkeypatch)
    entered, release = asyncio.Event(), asyncio.Event()
    flushes = 0
    notifications = []
    # Captured LogRecord tracebacks are intentional external owners of failed batches.
    monkeypatch.setattr(registry_module.logger, "disabled", True)
    monkeypatch.setattr(registry_module, "_DRAIN_POLL_INTERVAL", 0.01)
    monkeypatch.setattr(registry_module, "_TRANSIENT_BACKOFF_BASE", 0.001)

    async def flush():
        nonlocal flushes
        flushes += 1
        qm.trace.append("flush")
        if flushes == 1:
            entered.set()
            await release.wait()
        if fault == "poison" or (
            fault in ("deterministic", "isolation_abort") and flushes <= 2
        ):
            # deterministic: one failed batch, then succeed on the next.
            if fault != "deterministic" or flushes == 1:
                raise ValueError("synthetic deterministic graph failure")
        if (fault == "transient" and flushes == 1) or (
            fault == "isolation_abort" and flushes == 3
        ):
            raise ConnectionError("synthetic transient graph failure")

    async def notify(worker, records):
        notifications.append(len(records))
        qm.trace.append("notify")
        if fault == "notification":
            raise RuntimeError("synthetic notification failure")

    original_read = qm.read_batch
    reads = 0

    async def fail_read(sid, max_items):
        nonlocal reads
        reads += 1
        if reads == 2:
            assert qm.live_count() == 0, "prior iteration payload survived until next read"
            raise OSError("synthetic next-read failure")
        return await original_read(sid, max_items)

    worker.services.graph.flush = flush
    reg.on_batch_written = notify
    if fault == "read_error":
        monkeypatch.setattr(qm, "read_batch", fail_read)
    events = ["tool:pre", "session:end", "tool:post"] if fault == "terminal" else None
    await _append_retention_records(qm, worker.session_id, events=events)
    reg.start_drain(worker)
    task = worker.task
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert qm.live_count() == 3
        assert await QueueManager.pending_count(qm, worker.session_id) == 3
        assert "commit" not in qm.trace
        if fault == "cancel_flush":
            task.cancel()
        release.set()
        if fault in ("terminal", "cancel_flush", "read_error"):
            if fault == "read_error":
                with pytest.raises(OSError, match="synthetic next-read"):
                    await asyncio.wait_for(asyncio.shield(task), 5)
            else:
                await asyncio.wait_for(asyncio.shield(task), 5)
            # Done callback supervises exceptions and owns its close task.
            checkpoint = asyncio.Event()
            asyncio.get_running_loop().call_soon(checkpoint.set)
            await asyncio.wait_for(checkpoint.wait(), 5)
            if reg._close_tasks:
                await asyncio.wait_for(asyncio.gather(*list(reg._close_tasks)), 5)
            assert worker.store_closed and reg.active_count() == 0
        else:
            await asyncio.wait_for(qm.idle[worker.session_id].wait(), 5)
            assert not task.done()
        assert qm.live_count() == 0
        fresh = QueueManager(tmp_path / "faults")
        assert await fresh.pending_count(worker.session_id) == (
            3 if fault == "cancel_flush" else 0
        )
        dead = await fresh.read_dead_letters(worker.session_id)
        assert len(dead) == (3 if fault == "poison" else 0)
        if fault == "terminal":
            assert notifications == [1, 2]  # Prefix then genuine finalizer tail.
            assert qm.trace.count("dispatch") == 5
            assert len(reg.completed_sessions()) == 1
        elif fault in ("notification", "read_error"):
            assert notifications == [3]
            assert qm.trace.count("dispatch") == 3
            assert qm.trace.index("flush") < qm.trace.index("commit")
            assert qm.trace.index("commit") < qm.trace.index("notify")
    finally:
        if not task.done():
            task.cancel()
            await asyncio.wait_for(task, 5)

async def test_payload_commit_effect_then_raise(tmp_path, monkeypatch):
    """An irreversible queue commit still goes to supervision, never poison retry."""
    from context_intelligence_server.recovery import RecoveryReceiptStore

    qm = _RetentionQueue(tmp_path / "commit-effect")
    reg = SessionRegistry()
    worker = _retention_worker(reg, qm, "boundary", monkeypatch)
    monkeypatch.setattr(registry_module.logger, "disabled", True)
    origin = {"session_id": "boundary", "source_stream_sha256": "a" * 64,
              "source_line_sha256": "b" * 64, "ordinal": 0}
    receipts = RecoveryReceiptStore(tmp_path / "receipts.sqlite3")
    lease = tmp_path / "lease.json"
    lease.write_text(json.dumps({
        "allow": True, "expires_at": time.time() + 60, "lease_id": "synthetic-lease",
    }))
    assert (
        await receipts.admit(
            origin,
            "test",
            "/ws",
            {
                "event": "tool:pre",
                "workspace": "/ws",
                "data": {
                    "session_id": "boundary",
                    "timestamp": "2026-01-01T00:00:00+00:00",
                },
            },
            lease,
        )
        == "accepted"
    )
    await receipts.mark(origin, "enqueued")
    original_commit = qm.commit

    async def commit_effect(sid, offset):
        await original_commit(sid, offset)
        raise OSError("synthetic commit took effect then raised")

    async def receipt(worker, records):
        qm.trace.append("notify")
        await receipts.mark(origin, "written")

    monkeypatch.setattr(qm, "commit", commit_effect)
    reg.on_batch_written = receipt
    await _append_retention_records(qm, "boundary", events=["tool:pre"])
    reg.start_drain(worker)
    task = worker.task
    with pytest.raises(OSError, match="took effect"):
        await asyncio.wait_for(asyncio.shield(task), 5)
    checkpoint = asyncio.Event()
    asyncio.get_running_loop().call_soon(checkpoint.set)
    await asyncio.wait_for(checkpoint.wait(), 5)
    if reg._close_tasks:
        await asyncio.wait_for(asyncio.gather(*list(reg._close_tasks)), 5)
    assert worker.store_closed and reg.active_count() == 0
    assert qm.trace.count("dispatch") == 1
    assert "notify" not in qm.trace
    assert await QueueManager(tmp_path / "commit-effect").pending_count("boundary") == 0
    # Notification follows commit, so this failure leaves the receipt enqueued.
    assert await RecoveryReceiptStore(tmp_path / "receipts.sqlite3").status() == {"enqueued": 1}
    assert await qm.read_dead_letters("boundary") == []


async def _scoped_probe_queue(tmp_path, denial):
    """Real durable queues with a denied first binding and an eligible second one."""
    from context_intelligence_server.queue_manager import fold_worker_key
    from context_intelligence_server.session_claims import SessionClaimStore

    root = tmp_path / "scoped-startup"
    qm = _RetentionQueue(root)
    claims = SessionClaimStore(tmp_path / "claims.sqlite3")
    blocked_original = "a-blocked-" * 60
    allowed_original = "z-allowed-" * 60
    blocked_key = fold_worker_key(blocked_original)
    allowed_key = fold_worker_key(allowed_original)
    assert await claims.claim(allowed_original, "owner", "/ws")
    if denial == "provisional":
        assert (
            await claims.reserve_recovery(blocked_original, "owner", "/ws", "token")
            == "reserved"
        )
    else:
        # Same owner/workspace is insufficient: the folded alias is another original.
        assert await claims.claim(blocked_key, "owner", "/ws")
    assert not await claims.storage_identity_matches(blocked_original)
    assert await claims.storage_identity_matches(allowed_original)
    for key, original in (
        (blocked_key, blocked_original),
        (allowed_key, allowed_original),
    ):
        await qm.append(
            key,
            json.dumps(
                {
                    "event": "tool:pre",
                    "workspace": "/ws",
                    "created_by": "owner",
                    "data": {"session_id": original, "payload": "x" * (1 << 20)},
                }
            ).encode(),
        )
    expected_keys = [blocked_key, allowed_key]
    assert await qm.recover() == expected_keys
    return qm, claims, expected_keys, (blocked_original, allowed_original)


@pytest.mark.parametrize("respawn_limit", [1, 2])
@pytest.mark.parametrize("denial", ["provisional", "alias"])
async def test_startup_scoped_probe_releases_payloads(
    tmp_path,
    monkeypatch,
    denial,
    respawn_limit,
):
    """Denied probes consume no dispatch slot and retain no payload before idle."""
    from context_intelligence_server import main

    qm, claims, expected_keys, originals = await _scoped_probe_queue(tmp_path, denial)
    blocked_key, allowed_key = expected_keys
    blocked_original, allowed_original = originals
    reg = SessionRegistry()
    reg._queue_manager = qm
    spawned, probed, reclaim_live, sweep_live = [], [], [], []
    original_read, original_reclaim = qm.read_batch, qm.reclaim_drained_orphans
    sweep_entered, park = asyncio.Event(), asyncio.Event()

    def get_or_create(sid, workspace, *, created_by=None):
        spawned.append((sid, workspace, created_by))

    async def read(sid, max_items):
        assert qm.live_count() == 0, "previous startup probe survived into next read"
        probed.append(sid)
        batch = await original_read(sid, max_items)
        # Release the completed to_thread Future's ownership before measuring startup.
        checkpoint = asyncio.Event()
        asyncio.get_running_loop().call_soon(checkpoint.set)
        await asyncio.wait_for(checkpoint.wait(), 5)
        return batch

    async def reclaim():
        reclaim_live.append(qm.live_count())
        return await original_reclaim()

    async def sweep(interval, limit):
        assert interval == 1 and limit == respawn_limit
        sweep_live.append(qm.live_count())
        sweep_entered.set()
        await park.wait()

    monkeypatch.setattr(reg, "get_or_create", get_or_create)
    monkeypatch.setattr(qm, "read_batch", read)
    monkeypatch.setattr(qm, "reclaim_drained_orphans", reclaim)
    monkeypatch.setattr(main, "registry", reg)
    monkeypatch.setattr(
        main,
        "_settings",
        SimpleNamespace(
            crash_recovery_respawn_limit=respawn_limit,
            crash_recovery_sweep_interval_seconds=1,
        ),
    )
    monkeypatch.setattr(main, "_crash_recovery_sweep_loop", sweep)
    test_app = FastAPI()
    test_app.state.access_control_mode = "scoped"
    test_app.state.session_claims = claims
    test_app.state.recovery_complete = asyncio.Event()
    task = asyncio.create_task(main._startup_recovery_body(test_app))
    try:
        await asyncio.wait_for(sweep_entered.wait(), 5)
        assert not task.done(), "measure the still-live startup coroutine"
        assert test_app.state.recovery_complete.is_set()
        assert spawned == [(allowed_key, "/ws", "owner")]
        assert probed == expected_keys
        assert len(qm.observed) == 2
        assert all(size > (1 << 20) for _, size in qm.observed)
        assert reclaim_live == [0]
        assert sweep_live == [0]
        assert qm.live_count() == 0
        assert reg._accepted_total == 2 and reg._written_total == 0
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)

    fresh = QueueManager(tmp_path / "scoped-startup")
    assert await fresh.recover() == expected_keys
    for key, original in (
        (blocked_key, blocked_original),
        (allowed_key, allowed_original),
    ):
        assert await fresh.pending_count(key) == 1
        data = json.loads((await fresh.read_batch(key, 1)).lines[0])
        assert data["data"]["session_id"] == original
        assert data["created_by"] == "owner"
        assert await fresh.read_dead_letters(key) == []


@pytest.mark.parametrize("denial", ["provisional", "alias"])
async def test_topup_scoped_probe_budget_repeated(tmp_path, monkeypatch, denial):
    """Two real cap-one passes must both reach the valid key behind a denied one."""
    from context_intelligence_server import main

    qm, claims, expected_keys, originals = await _scoped_probe_queue(tmp_path, denial)
    reg = SessionRegistry()
    reg._queue_manager = qm
    spawned, probed = [], []
    original_read = qm.read_batch

    def get_or_create(sid, workspace, *, created_by=None):
        spawned.append((sid, workspace, created_by))

    async def read(sid, max_items):
        assert qm.live_count() == 0, "previous top-up probe survived into next read"
        probed.append(sid)
        batch = await original_read(sid, max_items)
        checkpoint = asyncio.Event()
        asyncio.get_running_loop().call_soon(checkpoint.set)
        await asyncio.wait_for(checkpoint.wait(), 5)
        return batch

    monkeypatch.setattr(reg, "get_or_create", get_or_create)
    monkeypatch.setattr(qm, "read_batch", read)
    monkeypatch.setattr(main, "registry", reg)
    monkeypatch.setattr(
        main,
        "app",
        SimpleNamespace(
            state=SimpleNamespace(
                access_control_mode="scoped",
                session_claims=claims,
            )
        ),
    )
    results = []
    for _ in range(2):
        results.append(await main._crash_recovery_topup(1))
        assert qm.live_count() == 0
    assert results == [1, 1]
    assert probed == expected_keys * 2
    assert spawned == [(expected_keys[1], "/ws", "owner")] * 2
    assert len(qm.observed) == 4
    assert all(size > (1 << 20) for _, size in qm.observed)
    assert not await claims.storage_identity_matches(originals[0])
    assert await claims.storage_identity_matches(originals[1])
    fresh = QueueManager(tmp_path / "scoped-startup")
    assert await fresh.recover() == expected_keys
    for key, original in zip(expected_keys, originals):
        assert await fresh.pending_count(key) == 1
        data = json.loads((await fresh.read_batch(key, 1)).lines[0])
        assert data["data"]["session_id"] == original
        assert await fresh.read_dead_letters(key) == []


@pytest.mark.parametrize("phase", ["startup", "topup"])
@pytest.mark.parametrize("fault", ["oserror", "valueerror", "empty", "malformed"])
async def test_recovery_probe_failures_do_not_consume_dispatch_budget(
    tmp_path,
    monkeypatch,
    caplog,
    phase,
    fault,
):
    """A cap-one pass skips a bad head, dispatches one valid key, and leaves a tail."""
    from context_intelligence_server import main

    root = tmp_path / "probe-failures"
    qm = _RetentionQueue(root)
    reg = SessionRegistry()
    reg._queue_manager = qm
    expected_keys = ["a-bad", "m-valid", "z-deferred"]
    for key in expected_keys:
        await qm.append(
            key,
            b"{"
            if key == "a-bad" and fault == "malformed"
            else _line("tool:pre", "/ws", {"session_id": key}),
        )
    original_read = qm.read_batch
    probed, spawned, sweep_live = [], [], []

    async def read(sid, max_items):
        assert qm.live_count() == 0
        probed.append(sid)
        if sid == "a-bad":
            if fault == "oserror":
                raise OSError("synthetic unreadable head")
            if fault == "valueerror":
                raise ValueError("synthetic invalid head")
        batch = await original_read(sid, max_items)
        if sid == "a-bad" and fault == "empty":
            batch = dataclasses.replace(
                batch, records=[], end_offset=batch.start_offset
            )
        checkpoint = asyncio.Event()
        asyncio.get_running_loop().call_soon(checkpoint.set)
        await asyncio.wait_for(checkpoint.wait(), 5)
        return batch

    def get_or_create(sid, workspace, *, created_by=None):
        spawned.append((sid, workspace, created_by))

    async def sweep(interval, limit):
        assert interval == 1 and limit == 1
        sweep_live.append(qm.live_count())

    test_app = FastAPI()
    test_app.state.access_control_mode = "legacy"
    test_app.state.recovery_complete = asyncio.Event()
    monkeypatch.setattr(qm, "read_batch", read)
    monkeypatch.setattr(reg, "get_or_create", get_or_create)
    monkeypatch.setattr(main, "registry", reg)
    monkeypatch.setattr(main, "app", test_app)
    monkeypatch.setattr(
        main,
        "_settings",
        SimpleNamespace(
            crash_recovery_respawn_limit=1,
            crash_recovery_sweep_interval_seconds=1,
        ),
    )
    monkeypatch.setattr(main, "_crash_recovery_sweep_loop", sweep)
    if phase == "startup":
        await main._startup_recovery_body(test_app)
        assert test_app.state.recovery_complete.is_set()
        assert reg._accepted_total == 3 and reg._written_total == 0
        assert sweep_live == [0]
        assert any(
            "1/2 respawned" in r.getMessage()
            and "1 session(s) deferred" in r.getMessage()
            for r in caplog.records
        )
    else:
        assert await main._crash_recovery_topup(1) == 1
    assert probed == expected_keys[:2]
    assert spawned == [("m-valid", "/ws", None)]
    assert qm.live_count() == 0
    fresh = QueueManager(root)
    assert await fresh.recover() == expected_keys
    for key in expected_keys:
        assert await fresh.pending_count(key) == 1
        assert await fresh.read_dead_letters(key) == []
    assert (await fresh.read_batch("a-bad", 1)).lines == [
        b"{"
        if fault == "malformed"
        else _line("tool:pre", "/ws", {"session_id": "a-bad"})
    ]


# ---------------------------------------------------------------------------
# Factory helper
# ---------------------------------------------------------------------------


def make_completed(
    session_id: str = "session-x",
    workspace: str = "/workspace/test",
    started_at: float | None = None,
    ended_at: float | None = None,
    events_processed: int = 5,
    error_count: int = 0,
    duration_seconds: float = 1.0,
) -> CompletedSession:
    """Factory for CompletedSession test instances."""
    now = time.time()
    return CompletedSession(
        session_id=session_id,
        workspace=workspace,
        started_at=started_at if started_at is not None else now - duration_seconds,
        ended_at=ended_at if ended_at is not None else now,
        events_processed=events_processed,
        error_count=error_count,
        duration_seconds=duration_seconds,
    )


# ---------------------------------------------------------------------------
# TestCompletedSession
# ---------------------------------------------------------------------------


class TestCompletedSession:
    def test_completed_session_is_dataclass(self) -> None:
        """CompletedSession must be a dataclass with all 7 required fields."""
        assert dataclasses.is_dataclass(CompletedSession)
        field_names = {f.name for f in dataclasses.fields(CompletedSession)}
        expected = {
            "session_id",
            "workspace",
            "started_at",
            "ended_at",
            "events_processed",
            "error_count",
            "duration_seconds",
        }
        assert expected == field_names

    def test_registry_has_completed_deque(self) -> None:
        """SessionRegistry._completed is a deque with maxlen=100."""
        reg = SessionRegistry()
        assert hasattr(reg, "_completed")
        assert isinstance(reg._completed, deque)
        assert reg._completed.maxlen == 100

    def test_completed_sessions_returns_list(self) -> None:
        """completed_sessions() returns a list (not a deque)."""
        reg = SessionRegistry()
        result = reg.completed_sessions()
        assert isinstance(result, list)

    def test_completed_ring_overflow(self) -> None:
        """Ring buffer retains at most 100 entries; oldest entry is evicted at 101."""
        reg = SessionRegistry()

        # Fill with 101 entries; first entry has session_id "session-0"
        for i in range(101):
            reg._completed.append(make_completed(session_id=f"session-{i}"))

        sessions = reg.completed_sessions()
        assert len(sessions) == 100
        # Oldest entry (session-0) must have been evicted
        ids = [s.session_id for s in sessions]
        assert "session-0" not in ids
        assert "session-1" in ids
        assert "session-100" in ids

    def test_session_worker_has_started_at_field(self) -> None:
        """SessionWorker must have a started_at field defaulting to time.time()."""
        field_names = {f.name for f in dataclasses.fields(SessionWorker)}
        assert "started_at" in field_names
        before = time.time()
        worker = SessionWorker(
            session_id="test",
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        after = time.time()
        assert before <= worker.started_at <= after

    def test_session_worker_has_error_count_field(self) -> None:
        """SessionWorker must have an error_count field defaulting to 0."""
        field_names = {f.name for f in dataclasses.fields(SessionWorker)}
        assert "error_count" in field_names
        worker = SessionWorker(
            session_id="test",
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        assert worker.error_count == 0


@pytest.fixture
async def registry() -> AsyncGenerator[SessionRegistry, None]:
    """Isolated SessionRegistry; cancels any orphaned drain tasks on teardown.

    Using an async fixture ensures the event loop is available so we can
    properly await task cancellation.  This prevents asyncio tasks created by
    get_or_create() from leaking across tests and stalling the event loop
    (particularly relevant for Python 3.11 where task cancellation requires
    the event loop to run).
    """
    reg = SessionRegistry()
    yield reg
    # Cancel any drain tasks still running at the end of the test
    for w in list(reg._workers.values()):
        if w.task and not w.task.done():
            w.task.cancel()
    # Gather all tasks (suppress CancelledError/TimeoutError from each)
    all_tasks = [
        w.task
        for w in reg._workers.values()
        if w.task is not None and not w.task.done()
    ]
    if all_tasks:
        await asyncio.gather(*all_tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_get_or_create_new_worker(registry: SessionRegistry) -> None:
    worker = registry.get_or_create("session-1", "/workspace/a")

    assert isinstance(worker, SessionWorker)
    assert worker.session_id == "session-1"
    assert worker.workspace == "/workspace/a"
    assert worker.task is not None
    assert isinstance(worker.task, asyncio.Task)


@pytest.mark.asyncio
async def test_get_or_create_returns_same_worker(registry: SessionRegistry) -> None:
    worker_a = registry.get_or_create("session-1", "/workspace/a")
    worker_b = registry.get_or_create("session-1", "/workspace/a")

    assert worker_a is worker_b


@pytest.mark.asyncio
async def test_active_count(registry: SessionRegistry) -> None:
    assert registry.active_count() == 0

    registry.get_or_create("session-1", "/workspace/a")
    assert registry.active_count() == 1

    registry.get_or_create("session-2", "/workspace/b")
    assert registry.active_count() == 2


@pytest.mark.asyncio
async def test_active_sessions(registry: SessionRegistry) -> None:
    registry.get_or_create("session-b", "/workspace/b")
    registry.get_or_create("session-a", "/workspace/a")

    sessions = registry.active_sessions()
    assert sorted(sessions) == sessions
    assert sessions == ["session-a", "session-b"]


@pytest.mark.asyncio
async def test_remove(registry: SessionRegistry) -> None:
    registry.get_or_create("session-1", "/workspace/a")
    assert registry.active_count() == 1

    registry.remove("session-1")
    assert registry.active_count() == 0


@pytest.mark.asyncio
async def test_remove_nonexistent_is_noop(registry: SessionRegistry) -> None:
    # Should not raise any exception
    registry.remove("nonexistent-session")
    assert registry.active_count() == 0


class TestSessionWorkerHasServices:
    def test_worker_has_services_attribute(self) -> None:
        field_names = {f.name for f in dataclasses.fields(SessionWorker)}
        assert "services" in field_names

    @pytest.mark.asyncio
    async def test_worker_services_is_hook_state_service(
        self, registry: SessionRegistry
    ) -> None:
        worker = registry.get_or_create("session-1", "/workspace/test")

        assert hasattr(worker, "services")
        assert isinstance(worker.services, HookStateService)

    @pytest.mark.asyncio
    async def test_worker_services_graph_workspace_matches_passed_workspace(
        self,
        registry: SessionRegistry,
    ) -> None:
        workspace = "/workspace/my-project"
        worker = registry.get_or_create("session-1", workspace)

        assert worker.services.graph.workspace == workspace

    @pytest.mark.asyncio
    # confirms workspace field added in this task (complements test_get_or_create_new_worker)
    async def test_worker_has_workspace_attribute(
        self, registry: SessionRegistry
    ) -> None:
        workspace = "/workspace/foo"
        worker = registry.get_or_create("session-1", workspace)

        assert worker.workspace == workspace

    @pytest.mark.asyncio
    async def test_worker_services_blob_store_is_async_disk_blob_store(
        self, registry: SessionRegistry
    ) -> None:
        """worker.services.blob_store is an AsyncDiskBlobStore instance."""
        worker = registry.get_or_create("session-1", "/workspace/test")

        assert isinstance(worker.services.blob_store, AsyncDiskBlobStore)

    @pytest.mark.asyncio
    async def test_worker_services_blob_store_root_matches_settings_blob_path(
        self, registry: SessionRegistry
    ) -> None:
        """worker.services.blob_store._root matches Settings.blob_path."""
        worker = registry.get_or_create("session-1", "/workspace/test")

        settings = registry_module.get_settings()
        blob_store = worker.services.blob_store
        assert isinstance(blob_store, AsyncDiskBlobStore)
        assert blob_store._root == Path(settings.blob_path)


class TestWorkerActivityTracking:
    """SessionWorker tracks activity: last_event, last_event_time, events_processed."""

    def test_worker_tracking_fields_initialized(self) -> None:
        """New SessionWorker has zeroed tracking fields."""
        worker = SessionWorker(
            session_id="test-session",
            workspace="/workspace/test",
            services=HookStateService(workspace="/workspace/test"),
        )

        assert worker.last_event == ""
        assert worker.last_event_time == 0.0
        assert worker.events_processed == 0

    @pytest.mark.asyncio
    async def test_worker_tracking_updated_after_drain(self) -> None:
        """Fields are updated after drain_worker processes an event."""
        reg = SessionRegistry()
        qm = reg.queue_manager
        sid = "test-session"
        worker = SessionWorker(
            session_id=sid,
            workspace="/workspace/test",
            services=HookStateService(workspace="/workspace/test"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        event = "tool_call"
        workspace = "/workspace/test"
        data: dict[str, object] = {"session_id": sid, "tool": "bash"}

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line(event, workspace, data))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))

            # Poll until the drain loop has committed past the appended line
            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break

            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert worker.last_event == event
        assert worker.last_event_time > 0.0
        assert worker.events_processed == 1

    @pytest.mark.asyncio
    async def test_worker_events_processed_increments(self) -> None:
        """events_processed counter increments once per event."""
        reg = SessionRegistry()
        qm = reg.queue_manager
        sid = "test-session"
        worker = SessionWorker(
            session_id=sid,
            workspace="/workspace/test",
            services=HookStateService(workspace="/workspace/test"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        event = "tool_call"
        workspace = "/workspace/test"
        data: dict[str, object] = {"session_id": sid, "tool": "bash"}

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            # Append three events
            await qm.append(sid, _line(event, workspace, data))
            await qm.append(sid, _line(event, workspace, data))
            await qm.append(sid, _line(event, workspace, data))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))

            # Poll until the drain loop has committed past all appended lines
            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break

            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert worker.events_processed == 3


class TestBatchCommittedDebugLog:
    """drain-path commit emits ONE DEBUG 'batch_committed' trace per commit."""

    @pytest.mark.asyncio
    async def test_batch_committed_logs_debug_with_offset(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        reg = SessionRegistry()
        qm = reg.queue_manager
        sid = "sess-commit"
        worker = SessionWorker(
            session_id=sid,
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool_call", "/ws", {"session_id": sid}))
            with caplog.at_level(logging.DEBUG, logger="context_intelligence_server"):
                task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
                for _ in range(50):
                    await asyncio.sleep(0.02)
                    if (await qm.read_batch(sid, 10)).lines == []:
                        break
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        records = [
            r
            for r in caplog.records
            if "batch_committed" in r.getMessage()
            and getattr(r, "session_id", None) == sid
        ]
        assert records, "expected a DEBUG batch_committed record with session_id"


class TestDrainBatchFailedThrottle:
    """drain_batch_failed logging is throttled off the local attempts counter:
    first failure WARNING (one traceback), middle attempts DEBUG, and a single
    budget-exhausted ERROR (no traceback storm)."""

    @pytest.mark.asyncio
    async def test_throttled_warning_then_debug_then_error(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        reg = SessionRegistry()
        qm = reg.queue_manager
        sid = "sess-fail"
        worker = SessionWorker(
            session_id=sid,
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        # Every flush fails -> the drain barrier raises -> drain_batch_failed path.
        worker.services.graph.flush = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("flush boom")
        )
        reg._register_for_test(worker)

        max_attempts = reg._max_delivery_attempts
        assert max_attempts >= 2

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool_call", "/ws", {"session_id": sid}))
            with caplog.at_level(logging.DEBUG, logger="context_intelligence_server"):
                # Small flush_timeout drives poll_interval so the 5 retries run fast.
                task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
                for _ in range(200):
                    await asyncio.sleep(0.02)
                    if any(
                        r.levelno == logging.ERROR
                        and "drain_batch_exhausted" in r.getMessage()
                        for r in caplog.records
                    ):
                        break
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        warnings = [
            r
            for r in caplog.records
            if r.levelno == logging.WARNING and "drain_batch_failed" in r.getMessage()
        ]
        errors = [
            r
            for r in caplog.records
            if r.levelno == logging.ERROR and "drain_batch_exhausted" in r.getMessage()
        ]
        debugs = [
            r
            for r in caplog.records
            if r.levelno == logging.DEBUG and "drain_batch_failed" in r.getMessage()
        ]
        with_traceback = [
            r
            for r in caplog.records
            if "drain_batch" in r.getMessage() and r.exc_info is not None
        ]

        assert len(warnings) == 1
        assert len(errors) == 1
        assert len(debugs) == max_attempts - 2
        # Only the first-failure WARNING carries a traceback (NOT per-attempt).
        assert len(with_traceback) == 1


class TestDeadLetterWarning:
    """The dead-letter path emits ONE WARNING per dead-lettered line (rare,
    accounted-for data loss that must be visible in prod)."""

    @pytest.mark.asyncio
    async def test_dead_letter_logs_warning_with_session_id(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        reg = SessionRegistry()
        sid = "sess-dead"
        worker = SessionWorker(
            session_id=sid,
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        reg._register_for_test(worker)
        reg.queue_manager.dead_letter = AsyncMock()  # type: ignore[method-assign]
        reg.queue_manager.commit = AsyncMock()  # type: ignore[method-assign]

        # A malformed line makes _parse_line raise inside _handle_exhausted_batch,
        # triggering the dead-letter path.
        poison = MagicMock()
        poison.records = [Record(b"{ this is not valid json", 0, 25)]

        with caplog.at_level(logging.WARNING, logger="context_intelligence_server"):
            await reg._handle_exhausted_batch(worker, poison, handlers=MagicMock())

        reg.queue_manager.dead_letter.assert_awaited()
        records = [
            r
            for r in caplog.records
            if r.levelno == logging.WARNING
            and "dead_letter" in r.getMessage()
            and getattr(r, "session_id", None) == sid
        ]
        assert records, "expected a WARNING dead_letter record with session_id"


class TestRingBufferEmission:
    """drain_worker emits an EventRecord to ring_buffer after each processed event."""

    @pytest.mark.asyncio
    async def test_ring_buffer_receives_record_after_event(self) -> None:
        """After drain processes an event, ring_buffer contains an EventRecord
        with the correct event, session_id, workspace, and result='ok'."""
        from context_intelligence_server.status import EventRingBuffer

        reg = SessionRegistry()
        qm = reg.queue_manager
        sid = "test-session"
        worker = SessionWorker(
            session_id=sid,
            workspace="/workspace/test",
            services=HookStateService(workspace="/workspace/test"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        event = "tool_call"
        workspace = "/workspace/test"
        data: dict[str, object] = {"session_id": sid, "tool": "bash"}

        fresh_buffer = EventRingBuffer()

        with (
            patch(
                "context_intelligence_server.registry.process_event",
                new_callable=AsyncMock,
            ),
            patch(
                "context_intelligence_server.registry.ring_buffer",
                fresh_buffer,
            ),
        ):
            await qm.append(sid, _line(event, workspace, data))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))

            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break

            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        records = fresh_buffer.recent()
        assert len(records) == 1
        record = records[0]
        assert record.event == event
        assert record.session_id == "test-session"
        assert record.workspace == "/workspace/test"
        assert record.result == "ok"


class TestDeregister:
    """_deregister removes the worker WITHOUT cancelling its asyncio task."""

    @pytest.mark.asyncio
    async def test_deregister_removes_from_workers(
        self, registry: SessionRegistry
    ) -> None:
        """_deregister removes session from _workers; active_count goes to 0."""
        worker = registry.get_or_create("session-1", "/workspace/a")
        task = worker.task
        assert registry.active_count() == 1

        registry._deregister("session-1")
        assert registry.active_count() == 0

        # Cleanup orphaned task
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    @pytest.mark.asyncio
    async def test_deregister_does_not_cancel_task(
        self, registry: SessionRegistry
    ) -> None:
        """Task is still running after _deregister (not cancelled)."""
        worker = registry.get_or_create("session-1", "/workspace/a")
        task = worker.task
        assert task is not None

        registry._deregister("session-1")

        # Task should still be running — not done, no cancel request issued
        assert not task.done()
        assert task.cancelling() == 0

        # Cleanup: cancel the orphaned task
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    @pytest.mark.asyncio
    async def test_deregister_nonexistent_is_noop(
        self, registry: SessionRegistry
    ) -> None:
        """_deregister on a nonexistent session_id does not raise."""
        # Should not raise
        registry._deregister("nonexistent-session")
        assert registry.active_count() == 0

    @pytest.mark.asyncio
    async def test_remove_cancels_task_but_deregister_does_not(
        self, registry: SessionRegistry
    ) -> None:
        """remove() cancels the task; _deregister() leaves the task running."""
        worker_a = registry.get_or_create("session-a", "/workspace/a")
        worker_b = registry.get_or_create("session-b", "/workspace/b")
        task_a = worker_a.task
        task_b = worker_b.task
        assert task_a is not None
        assert task_b is not None

        # remove() should issue a cancel request to the task
        registry.remove("session-a")
        assert task_a.cancelling() > 0

        # _deregister() should NOT cancel the task
        registry._deregister("session-b")
        assert not task_b.done()
        assert task_b.cancelling() == 0

        # Cleanup: await task_a (already cancelling via remove — cancel() is idempotent)
        task_a.cancel()
        try:
            await task_a
        except asyncio.CancelledError:
            pass
        # Cleanup: cancel the orphaned task_b
        task_b.cancel()
        try:
            await task_b
        except asyncio.CancelledError:
            pass


class TestCancelledErrorCallsClose:
    """CancelledError causes graph.close() (not just flush) to be called."""

    @pytest.mark.asyncio
    async def test_cancelled_error_calls_close(self) -> None:
        """graph.close is called when the drain task is cancelled."""
        reg = SessionRegistry()
        worker = SessionWorker(
            session_id="test-session",
            workspace="/workspace/test",
            services=HookStateService(workspace="/workspace/test"),
        )
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]

        task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
        await asyncio.sleep(0.02)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        worker.services.graph.close.assert_awaited_once()


class TestGetOrCreate:
    """SessionRegistry get_or_create creates workers correctly."""

    @pytest.mark.asyncio
    async def test_get_or_create_creates_worker(self) -> None:
        """get_or_create creates a new worker for an unknown session."""
        reg = SessionRegistry()
        worker = reg.get_or_create("session-restore", "/ws")

        assert worker is not None
        assert worker.session_id == "session-restore"
        assert isinstance(worker.services, HookStateService)


class TestProcessOneHandlersAnnotation:
    """task-10: _process_one handlers parameter must be annotated as Any (not dict[str, Any])."""

    def test_process_one_handlers_annotation_is_not_dict(self) -> None:
        """_process_one handlers param must NOT be annotated as dict[str, Any]."""
        import inspect
        import types

        sig = inspect.signature(SessionRegistry._process_one)
        handlers_param = sig.parameters["handlers"]
        annotation = handlers_param.annotation

        # The annotation must NOT be dict[str, Any]
        # After task-10 it should be Any (or PipelineHandlers)
        assert annotation is not dict, "handlers must not be plain dict"
        # If it's a generic alias (dict[str, Any]), it should fail this check
        assert not isinstance(annotation, types.GenericAlias), (
            "handlers annotation must not be dict[str, Any] (a GenericAlias); "
            f"got: {annotation!r}"
        )

    def test_process_one_handlers_annotation_is_any(self) -> None:
        """_process_one handlers param should be annotated as Any."""
        import inspect
        from typing import Any

        sig = inspect.signature(SessionRegistry._process_one)
        annotation = sig.parameters["handlers"].annotation

        assert annotation is Any, (
            f"Expected handlers annotation to be typing.Any, got: {annotation!r}"
        )


class TestProcessOneLogsException:
    """R-1: _process_one must log at ERROR level when process_event raises."""

    @pytest.mark.asyncio
    async def test_process_one_exception_logged(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """When process_event raises, _process_one must emit a logger.exception call
        containing the session_id and event name."""
        import logging

        reg = SessionRegistry()
        qm = reg.queue_manager
        sid = "test-session"
        worker = SessionWorker(
            session_id=sid,
            workspace="/workspace/test",
            services=HookStateService(workspace="/workspace/test"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        async def mock_process(w, event, data, handlers, **_kw):
            raise ValueError("handler exploded")

        with (
            patch(
                "context_intelligence_server.registry.process_event",
                side_effect=mock_process,
            ),
            caplog.at_level(logging.ERROR, logger="context_intelligence_server"),
        ):
            await qm.append(
                sid, _line("tool_call", "/workspace/test", {"session_id": sid})
            )
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        assert "process_one_failed" in caplog.text
        assert "test-session" in caplog.text
        assert "tool_call" in caplog.text


class TestRegistryOwnsDurableInfra:
    """SessionRegistry lazily owns a shared QueueManager + global write semaphore.

    The infra is built lazily (on first access) because the module-level
    registry singleton is constructed at import time, before the per-test
    ``safe_settings`` patch applies. Accessing it lazily lets each test get
    infra rooted at its own ``tmp_path`` queues dir.
    """

    def test_queue_manager_is_lazy_and_rooted_at_settings(self) -> None:
        """queue_manager is a QueueManager rooted at settings.queues_path, idempotent."""
        reg = SessionRegistry()
        qm = reg.queue_manager
        assert isinstance(qm, QueueManager)

        # Built from the (patched) settings the registry sees.
        settings = registry_module.get_settings()
        assert qm._dir == Path(settings.queues_path)

        # Idempotent: a second access returns the same instance (no rebuild).
        assert reg.queue_manager is qm

    def test_write_semaphore_capacity_matches_settings(self) -> None:
        """write_semaphore is an asyncio.Semaphore sized to settings.write_concurrency, idempotent."""
        reg = SessionRegistry()
        sem = reg.write_semaphore
        assert isinstance(sem, asyncio.Semaphore)

        settings = registry_module.get_settings()
        assert sem._value == settings.write_concurrency

        # Idempotent: a second access returns the same instance.
        assert reg.write_semaphore is sem


# ---------------------------------------------------------------------------
# Task 4a: Durable drain loop (QueueManager-backed)
# ---------------------------------------------------------------------------


@pytest.fixture
async def reg_qm() -> AsyncGenerator[tuple[SessionRegistry, Any], None]:
    """A SessionRegistry whose durable infra is rooted under the per-test
    queues dir (via safe_settings -> tmp_path). Cancels drain tasks on teardown."""
    reg = SessionRegistry()
    yield reg, reg.queue_manager
    for w in list(reg._workers.values()):
        if w.task and not w.task.done():
            w.task.cancel()
    tasks = [w.task for w in reg._workers.values() if w.task and not w.task.done()]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


def _line(event: str, workspace: str, data: dict) -> bytes:
    """Encode an appended event line exactly as POST /events stores it."""
    return json.dumps({"event": event, "workspace": workspace, "data": data}).encode(
        "utf-8"
    )


class TestDurableDrainLoop:
    async def test_appended_line_is_processed_and_offset_committed(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """A line appended to the log is dispatched to process_event, then the
        offset is committed (advanced past it)."""
        reg, qm = reg_qm
        sid = "s-drain"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ) as mock_process:
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        mock_process.assert_awaited()
        assert (await qm.read_batch(sid, 10)).lines == []  # offset advanced to EOF
        worker.services.graph.flush.assert_awaited()

    async def test_drain_advances_offset_for_a_folded_long_worker_key(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """A worker key derived from a deeply-nested sub-agent session id
        used to make EVERY commit() fail (ENAMETOOLONG on the +44-byte tmp
        suffix), so the offset could never advance: the drainer crashed and
        respawned forever, re-dispatching the same batch on every event
        (INCIDENT). Folding the key first (exactly what main.py's ingest
        path does) makes this session drain and complete normally instead.
        """
        from context_intelligence_server.queue_manager import fold_worker_key

        long_session_id = "sub-agent-chain-" + ("segment-" * 40)  # far over budget
        worker_key = fold_worker_key(long_session_id)
        assert worker_key != long_session_id  # sanity: this WOULD have broken pre-fix

        reg, qm = reg_qm
        worker = SessionWorker(
            session_id=worker_key,
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ) as mock_process:
            await qm.append(
                worker_key,
                _line("tool:pre", "/ws", {"session_id": long_session_id}),
            )
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(worker_key, 10)).lines == []:
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        mock_process.assert_awaited()
        # The committed offset advanced -- the historical bug is that
        # commit() raised OSError here forever, and the offset stayed 0.
        assert (await qm.read_batch(worker_key, 10)).lines == []
        worker.services.graph.flush.assert_awaited()

    async def test_offset_not_committed_when_flush_fails(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """If the flush barrier raises, the offset is NOT advanced (the line
        stays in the log for re-processing) until the retry budget is spent."""
        reg, qm = reg_qm
        sid = "s-fail"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("DeadlockDetected")
        )
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.sleep(0.1)  # allow a couple of failed retry passes
            assert (await qm.read_batch(sid, 10)).lines != []  # still pending
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def test_drain_worker_is_method_on_registry(self) -> None:
        """drain_worker must be an instance coroutine method on SessionRegistry
        (folded from the queue-era TestDrainLoopCallsProcessEvent)."""
        import inspect

        assert hasattr(SessionRegistry, "drain_worker")
        assert inspect.iscoroutinefunction(SessionRegistry.drain_worker)

    def test_flush_timeout_default_is_30s(self) -> None:
        """drain_worker default flush_timeout is 30 seconds (folded from the
        queue-era TestPeriodicFlush)."""
        import inspect

        sig = inspect.signature(SessionRegistry.drain_worker)
        assert sig.parameters["flush_timeout"].default == 30.0


class TestDurableSessionEnd:
    async def test_session_end_finalizes_and_deregisters(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        reg, qm = reg_qm
        sid = "s-end"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.wait_for(task, timeout=3.0)

        assert sid not in reg._workers
        assert len(reg._completed) == 1
        # CompletedSession field assertions folded from the queue-era
        # TestWorkerSelfTermination.test_session_end_writes_completed_session.
        cs = reg._completed[0]
        assert cs.session_id == sid
        assert cs.workspace == "/ws"
        # session:end is dispatched twice: once live, once via the
        # finalize re-read.
        assert cs.events_processed == 3
        assert cs.error_count == 0
        assert cs.ended_at > 0.0
        assert cs.duration_seconds >= 0.0
        assert cs.started_at <= cs.ended_at
        worker.services.graph.close.assert_awaited_once()

    async def test_session_end_graph_close_error_still_finalizes(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """If graph.close raises, the worker is still deregistered and a
        CompletedSession is still recorded (folded from the queue-era
        TestWorkerSelfTermination.test_session_end_graph_close_error_still_deregisters).
        """
        reg, qm = reg_qm
        sid = "s-end-close-err"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("close failed")
        )
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.wait_for(task, timeout=3.0)

        assert sid not in reg._workers
        assert len(reg._completed) == 1

    async def test_error_count_incremented_on_process_event_failure(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """error_count increments when process_event raises; the CompletedSession
        records it (folded from the queue-era
        TestWorkerSelfTermination.test_error_count_incremented_on_process_event_failure).
        """
        reg, qm = reg_qm
        sid = "s-end-err-count"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        call_count = 0

        async def mock_process(
            w: object, event: str, data: object, handlers: object, **_kw: object
        ) -> None:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise ValueError("processing error")

        with patch(
            "context_intelligence_server.registry.process_event",
            side_effect=mock_process,
        ):
            await qm.append(sid, _line("tool_call", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.wait_for(task, timeout=3.0)

        assert worker.error_count == 1
        assert len(reg._completed) == 1
        assert reg._completed[0].error_count == 1

    async def test_session_end_drains_tail_to_eof(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """Lines appended after session:end (tail) are drained read-to-EOF."""
        reg, qm = reg_qm
        sid = "s-tail"
        processed: list[str] = []

        async def _capture(
            w: object, event: str, data: object, h: object, **_kw: object
        ) -> None:
            processed.append(event)

        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event", side_effect=_capture
        ):
            await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("tail_event", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.wait_for(task, timeout=3.0)

        assert "session:end" in processed
        assert "tail_event" in processed

    async def test_tail_flush_failure_does_not_finalize(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """Panel finding #7: if the session:end tail flush raises, the session
        is NOT finalized — no CompletedSession, not closed, not deregistered —
        so the drainer can retry rather than lose the tail."""
        reg, qm = reg_qm
        sid = "s-tail-fail"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("DeadlockDetected")
        )
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.sleep(0.2)
            # Not finalized: still registered, not completed, not closed.
            assert sid in reg._workers
            assert len(reg._completed) == 0
            worker.services.graph.close.assert_not_awaited()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


class TestDurableStaleReaping:
    async def test_idle_periodic_check_and_stale_reap(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        reg, _qm = reg_qm
        sid = "s-stale"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        worker.last_event_time = time.time() - 10_000_000  # far in the past
        reg._register_for_test(worker)

        # Tiny flush_timeout so the idle branch fires its stale check quickly.
        task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
        await asyncio.wait_for(task, timeout=3.0)

        worker.services.graph.close.assert_awaited()
        assert sid not in reg._workers
        # Reaped stale sessions are NOT added to the completed ring (folded from
        # the queue-era TestStaleSessionReaping.test_stale_session_not_added_to_completed).
        assert len(reg._completed) == 0

    async def test_stale_reap_graph_close_error_still_deregisters(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """If graph.close raises during stale reaping, the worker is still
        deregistered (folded from the queue-era
        TestStaleSessionReaping.test_stale_reap_graph_close_error_still_deregisters).
        """
        reg, _qm = reg_qm
        sid = "s-stale-close-err"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.close = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("close failed")
        )
        worker.last_event_time = time.time() - 10_000_000  # far in the past
        reg._register_for_test(worker)

        task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
        await asyncio.wait_for(task, timeout=3.0)

        assert sid not in reg._workers


class TestDurableSpoolTrim:
    """Change 2 (fix/trim-spool-as-processed): the idle branch of the drain
    loop attempts delete_drained() on every idle tick, not just on a clean
    session:end -- so disk is reclaimed as sessions go quiet instead of only
    at _finalize_session."""

    async def test_idle_drained_session_trims_log_and_offset_keeps_dead_letters(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """A fully-drained (committed-to-EOF) idle session gets its .log and
        .offset reclaimed by the drain loop's idle branch, WITHOUT a
        session:end ever being seen -- and its .dead.jsonl survives."""
        reg, qm = reg_qm
        sid = "s-trim"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        # A dead-letter file already exists for this session (e.g. from an
        # earlier failure) and must survive the trim -- delete_drained keeps
        # .dead.jsonl.
        await qm.dead_letter(sid, b"poison", error="boom")

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            # Tiny flush_timeout so the idle branch's reclaim attempt fires
            # quickly once the appended line has drained.
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
            for _ in range(200):
                await asyncio.sleep(0.02)
                if not qm._log_path(sid).exists():
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert not qm._log_path(sid).exists()
        assert not qm._offset_path(sid).exists()
        assert qm._dead_path(sid).exists()  # kept -- never touched by trim

    async def test_idle_uncommitted_bytes_are_never_trimmed(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """A torn (non-newline-terminated) tail is uncommitted, unreadable
        bytes that read_batch never surfaces as a record, so the idle branch
        fires repeatedly with nothing to dispatch -- but delete_drained
        refuses every time (size > committed), so the files are retained,
        never silently dropped."""
        reg, qm = reg_qm
        sid = "s-trim-uncommitted"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        # A torn tail: bytes with no trailing newline are never a complete
        # record (read_batch's readline() breaks on it), so they sit
        # uncommitted indefinitely without any drain_worker dispatch at all.
        with open(qm._log_path(sid), "ab") as f:
            f.write(b"torn-no-newline-yet")

        task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
        # Give the idle branch several chances to fire (and refuse) the trim.
        await asyncio.sleep(0.3)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        assert qm._log_path(sid).exists()  # never dropped -- delete_drained refused

    async def test_idle_drained_session_trim_logs_at_info(
        self, reg_qm: tuple[SessionRegistry, Any], caplog: pytest.LogCaptureFixture
    ) -> None:
        """The drain loop's idle-branch trim log ("spool_trimmed") fires at
        INFO, not DEBUG -- a reclaim that leaves no trace in the journal is
        one an operator cannot confirm is happening (fix/trim-spool-as-
        processed: 16 files were trimmed on a live box and the log showed
        nothing at the old DEBUG level)."""
        reg, qm = reg_qm
        sid = "s-trim-info"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with (
            patch(
                "context_intelligence_server.registry.process_event",
                new_callable=AsyncMock,
            ),
            caplog.at_level(logging.INFO, logger="context_intelligence_server"),
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
            for _ in range(200):
                await asyncio.sleep(0.02)
                if not qm._log_path(sid).exists():
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert not qm._log_path(sid).exists()  # trim did happen

        info_records = [
            r
            for r in caplog.records
            if r.levelno == logging.INFO
            and "spool_trimmed" in r.getMessage()
            and getattr(r, "session_id", None) == sid
        ]
        assert info_records, (
            f"expected an INFO 'spool_trimmed' record for session={sid}; got "
            f"{[(r.levelname, r.getMessage()) for r in caplog.records]}"
        )


class _AccumBufferGraph:
    """FAITHFUL model of a real store's accumulating buffer (NOT a hollow mock).

    Unlike a mock that raises on the "current event", this models what a real
    Neo4jGraphStore actually does: writes ACCUMULATE in a buffer; flush() fails
    while the poison node is RESIDENT in that buffer (and _flush_body restores
    it on failure, so it stays resident); a SUCCESSFUL flush clears the buffer;
    discard_buffer() clears it without flushing. This is the mechanism the COE
    blocker is about — so the test exercises the real contamination path.
    """

    def __init__(self) -> None:
        self.workspace = "/ws"
        self.buffer: set[str] = set()  # keyed like _node_buffer (idempotent)
        self.flushed: list[str] = []
        self.discards = 0

    async def flush(self) -> None:
        if not self.buffer:
            return  # empty-buffer early return (mirrors neo4j_store :656-657)
        if "poison" in self.buffer:
            # Non-transient rejection. _flush_body restores the buffer on
            # failure, so the residue STAYS resident -> contamination unless
            # discard_buffer() is called on the give-up path.
            raise RuntimeError("poison node rejected by store")
        self.flushed.extend(sorted(self.buffer))
        self.buffer.clear()  # success clears

    def discard_buffer(self) -> None:
        self.buffer.clear()
        self.discards += 1

    async def close(self) -> None:
        pass


class TestDurableLinearPoisonIsolation:
    async def test_only_the_poison_line_is_dead_lettered_clean_buffer(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """In a batch [good1, poison, good2] against a FAITHFUL accumulating
        buffer, isolation flushes+commits the good lines and dead-letters ONLY
        the poison line — and the good lines actually PERSIST (proving the
        poison residue did NOT contaminate them). This fails without the
        discard_buffer() calls in _handle_exhausted_batch (decision #13):
        without them, good1's flush re-includes the resident poison and good1
        is wrongly dead-lettered too.
        """
        reg, qm = reg_qm
        sid = "poison-iso"

        fake = _AccumBufferGraph()
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph = fake  # type: ignore[assignment]

        async def _process(
            w: object, event: str, data: object, h: object, **_kw: object
        ) -> None:
            # process_event buffers the line's write (here: the event name).
            fake.buffer.add(event)

        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event", side_effect=_process
        ):
            await qm.append(sid, _line("good1", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("poison", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("good2", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            for _ in range(400):
                await asyncio.sleep(0.01)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        dead = await qm.read_dead_letters(sid)
        assert len(dead) == 1
        assert json.loads(dead[0]["payload"])["event"] == "poison"
        # The good lines actually persisted (no contamination from poison).
        assert fake.flushed == ["good1", "good2"]
        # discard_buffer was exercised on the give-up path(s).
        assert fake.discards >= 1
        assert (await qm.read_batch(sid, 10)).lines == []  # offset advanced past all 3


# ---------------------------------------------------------------------------
# Task 6: drainer is the SOLE flush trigger -> the global write semaphore
# actually bounds concurrent Neo4j writes (real process_event, real barrier)
# ---------------------------------------------------------------------------


class TestGlobalWriteSemaphoreRealPath:
    """The shared write semaphore must cap concurrent Neo4j flushes when the
    REAL drain path is exercised end to end.

    Before the sole-drainer change, process_event self-flushed every
    non-terminal event via an un-gated background per-event flush, so the
    semaphore-gated ``_flush_barrier`` was a near no-op under multi-session
    replay. Now process_event no longer self-flushes; the drainer's gated
    ``_flush_barrier`` is the ONLY write trigger, so the semaphore truly bounds
    concurrency. This test drives the REAL process_event (NOT mocked) and the
    REAL ``_flush_barrier``, stubbing only the store's ``flush`` as a slow
    counter, and proves both that flushes execute AND that they are capped.
    """

    async def test_concurrent_flushes_capped_driving_real_process_event(
        self, tmp_path: Path
    ) -> None:
        import context_intelligence_server.config as cfg
        import context_intelligence_server.registry as reg_mod

        class _S:
            blob_path = str(tmp_path / "blobs")
            queues_path = str(tmp_path / "queues")
            neo4j_url = "bolt://unused:7687"
            neo4j_user = "neo4j"
            neo4j_password = "unused"
            stale_session_timeout = 3600.0
            write_concurrency = 2
            max_delivery_attempts = 3

        in_flight = 0
        peak = 0
        flush_count = 0
        guard = asyncio.Lock()

        async def _slow_flush() -> None:
            nonlocal in_flight, peak, flush_count
            async with guard:
                in_flight += 1
                peak = max(peak, in_flight)
                flush_count += 1
            await asyncio.sleep(0.02)  # widen the window for overlap
            async with guard:
                in_flight -= 1

        # Patch BOTH the config module's get_settings and the registry's
        # imported reference so the lazily-built infra is sized to
        # write_concurrency=2 regardless of which name reads it.
        with (
            patch.object(cfg, "get_settings", return_value=_S()),
            patch.object(reg_mod, "get_settings", return_value=_S()),
        ):
            reg = SessionRegistry()
            qm = reg.queue_manager  # builds infra -> semaphore capacity == 2

            workers: list[SessionWorker] = []
            for i in range(6):
                sid = f"sem-{i}"
                worker = SessionWorker(
                    session_id=sid,
                    workspace="/ws",
                    services=HookStateService(workspace="/ws"),
                )
                # Stub ONLY the store flush as a slow concurrency counter.
                worker.services.graph.flush = _slow_flush  # type: ignore[method-assign]
                # Stub close so cancel-time _safe_close does NOT route through the
                # (ungated) GraphState.close -> flush path and pollute the peak.
                worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
                reg._register_for_test(worker)
                await qm.append(
                    sid,
                    _line(
                        "tool:pre",
                        "/ws",
                        {"session_id": sid, "timestamp": "2026-06-11T12:00:00+00:00"},
                    ),
                )
                workers.append(worker)

            tasks = [
                asyncio.create_task(reg.drain_worker(w, flush_timeout=10.0))
                for w in workers
            ]
            try:
                for _ in range(200):
                    await asyncio.sleep(0.02)
                    drained = True
                    for w in workers:
                        if (await qm.read_batch(w.session_id, 10)).lines != []:
                            drained = False
                            break
                    if drained and flush_count >= 6:
                        break
            finally:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        # COE R-c: a bare ``peak <= 2`` passes vacuously at peak == 0, so we
        # must FIRST prove flush actually executed (one barrier flush per line).
        assert flush_count >= 6
        # ...and that the semaphore capped overlap at its capacity of 2.
        assert 1 <= peak <= 2
        # No flush left in flight after all drainers stopped.
        assert in_flight == 0


# ---------------------------------------------------------------------------
# Task 7 (Phase B2, USER DECISION option a): a handler error inside
# process_event must PROPAGATE so the drainer dead-letters that line instead of
# committing the offset past a never-persisted event (no silent loss, no
# "fourth state"). Reuses the same poison-isolation path as a flush failure.
# ---------------------------------------------------------------------------


class TestHandlerErrorClose:
    async def test_handler_error_is_dead_lettered_not_silently_committed(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """When process_event (a handler step) raises for a line, that line is
        dead-lettered after the retry budget is spent — NOT silently committed
        past. The offset still advances (the batch is accounted for), but the
        offending event lands in the dead-letter log with its payload intact.
        """
        reg, qm = reg_qm
        sid = "handler-err"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        # Flush is mocked so the barrier never touches Neo4j; the failure here
        # comes from the HANDLER (process_event), not the flush.
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
            side_effect=RuntimeError("handler boom"),
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            for _ in range(400):
                await asyncio.sleep(0.01)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        # The poison line is dead-lettered (not silently dropped/committed past).
        dead = await qm.read_dead_letters(sid)
        assert len(dead) == 1
        assert json.loads(dead[0]["payload"])["event"] == "tool:pre"
        # Offset advanced past the dead-lettered line — the batch is accounted for.
        assert (await qm.read_batch(sid, 10)).lines == []


# ---------------------------------------------------------------------------
# Live conservation counters on SessionRegistry. These feed the
# pipeline-conservation snapshot in /status so silently-dropped events become
# observable (accepted vs written vs replayed, plus write retries).
# ---------------------------------------------------------------------------


class TestPipelineCounters:
    def test_counters_start_at_zero(self) -> None:
        """A fresh registry reports all four conservation counters at zero."""
        reg = SessionRegistry()
        counters = reg.pipeline_counters()
        assert counters == {
            "accepted_total": 0,
            "written_total": 0,
            "replayed_total": 0,
            "write_retries_total": 0,
        }

    def test_record_methods(self) -> None:
        """record_* methods increment their respective counters."""
        reg = SessionRegistry()
        reg.record_accepted()  # default n=1
        reg.record_accepted()  # default n=1 -> accepted == 2
        reg.record_written(3)
        reg.record_replayed(2)
        reg.record_write_retry()

        counters = reg.pipeline_counters()
        assert counters["accepted_total"] == 2
        assert counters["written_total"] == 3
        assert counters["replayed_total"] == 2
        assert counters["write_retries_total"] == 1

    def test_seed_counters_adds(self) -> None:
        """seed_counters ADDS a crash-recovery baseline (does not replace)."""
        reg = SessionRegistry()
        reg.record_accepted()  # accepted == 1
        reg.seed_counters(accepted=10, written=7)

        counters = reg.pipeline_counters()
        assert counters["accepted_total"] == 11
        assert counters["written_total"] == 7


# ---------------------------------------------------------------------------
# Task 6: SessionRegistry.pipeline_metrics() assembles the live
# conservation counters with disk-derived queue/dead aggregates into a single
# health block (residual + degraded). This is the /status aggregate that makes
# silent loss observable. LIVE per-process measure (not an all-time audit):
# finalized logs are deleted by delete_drained, so this is valid only under the
# single-worker guarantee. oldest_unflushed_age is DEFERRED to C2.
# ---------------------------------------------------------------------------


class TestPipelineMetrics:
    async def test_metrics_block_shape_and_residual(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """With 2 pending lines, accepted=5/written=3, replayed=1, retry=1:
        in_queue_total==2, dead_letter_total==0, residual==0 (conserved),
        degraded False, and oldest_unflushed_age is absent (deferred to C2)."""
        reg, qm = reg_qm
        sid = "metrics-shape"
        # Two complete, uncommitted lines -> in_queue_total == 2.
        await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
        await qm.append(sid, _line("tool:post", "/ws", {"session_id": sid}))

        reg.seed_counters(accepted=5, written=3)
        reg.record_replayed(1)
        reg.record_write_retry()

        await reg.queue_manager.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["accepted_total"] == 5
        assert metrics["written_total"] == 3
        assert metrics["replayed_total"] == 1
        assert metrics["write_retries_total"] == 1
        assert metrics["in_queue_total"] == 2
        assert metrics["dead_letter_total"] == 0
        assert metrics["residual"] == 0
        assert metrics["degraded"] is False
        assert "oldest_unflushed_age" not in metrics

    async def test_nonzero_residual_is_degraded(
        self, reg_qm: tuple[SessionRegistry, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """accepted=4/written=1 with no pending and no dead -> residual==3
        (events neither written nor queued nor dead): degraded True once the
        positive residual has persisted past _RESIDUAL_DEGRADED_GRACE.

        FIX B adaptation: a bare positive residual is no longer degraded on
        the very first observation (that would be the false-positive bug this
        fix corrects -- see TestDegradedFalsePositiveFix). The grace window is
        collapsed to 0.0 here so the test still proves "a real, non-clearing
        positive residual reports degraded", without asserting the transient
        no-grace-period behavior that used to cause false positives.
        """
        reg, _qm = reg_qm
        monkeypatch.setattr(registry_module, "_RESIDUAL_DEGRADED_GRACE", 0.0)
        reg.seed_counters(accepted=4, written=1)

        await reg.queue_manager.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["in_queue_total"] == 0
        assert metrics["dead_letter_total"] == 0
        assert metrics["residual"] == 3
        assert metrics["degraded"] is True

    async def test_dead_letters_force_degraded_even_at_zero_residual(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """1 dead letter + accepted=1/written=0: residual==0 (accounted for by
        the dead letter), but a nonzero dead_letter_total still forces
        degraded True."""
        reg, qm = reg_qm
        sid = "metrics-dead"
        await qm.dead_letter(sid, _line("bad", "/ws", {"session_id": sid}), "boom")

        reg.seed_counters(accepted=1, written=0)

        await reg.queue_manager.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["residual"] == 0
        assert metrics["dead_letter_total"] == 1
        assert metrics["degraded"] is True


# ---------------------------------------------------------------------------
# Cold-window contract (incident 2026-09-10): before refresh_all_stats() has
# ever produced a snapshot, pipeline_metrics() must not fabricate numbers --
# it must suppress residual/degraded entirely rather than treat unknown
# in_queue/dead as zero. Without this, a hanging endpoint is merely traded
# for a lying one. See QueueManager.derive_all_stats / registry.pipeline_metrics.
# ---------------------------------------------------------------------------


class TestPipelineMetricsColdWindow:
    async def test_cold_cache_suppresses_residual_and_does_not_latch_grace_timer(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """With a COLD stats cache (refresh_all_stats() never called), even
        a live-counter state that would otherwise imply a large positive
        residual must be suppressed entirely: stats_available False,
        residual None, degraded False, as_of_seconds None. Critically,
        _residual_positive_since must NOT be latched by this cold call --
        the grace-period timer must not start on unknown data."""
        reg, _qm = reg_qm
        # Would imply residual == 100 if the cold aggregate were trusted.
        reg.seed_counters(accepted=100, written=0)

        metrics = await reg.pipeline_metrics()

        assert metrics["stats_available"] is False
        assert metrics["residual"] is None
        assert metrics["degraded"] is False
        assert metrics["as_of_seconds"] is None
        assert reg._residual_positive_since is None

    async def test_after_refresh_reports_available_stats_and_age(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """After await refresh_all_stats(), pipeline_metrics() reports
        stats_available True, a real numeric residual, and as_of_seconds as
        a float >= 0 -- the snapshot is no longer unknown."""
        reg, qm = reg_qm
        reg.seed_counters(accepted=3, written=1)

        await qm.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["stats_available"] is True
        assert metrics["residual"] == 2
        assert isinstance(metrics["as_of_seconds"], float)
        assert metrics["as_of_seconds"] >= 0.0


# ---------------------------------------------------------------------------
# FIX B: degraded false-positive fix. A bare dead-letter purge (record_purged)
# keeps the residual conserved at zero, a NEGATIVE residual (transient
# two-clock skew between the live counters and the cached disk snapshot) never
# reports degraded, an accounted-for dead letter still reports degraded
# immediately (no grace period), and only a POSITIVE residual that has
# persisted past _RESIDUAL_DEGRADED_GRACE reports degraded.
# ---------------------------------------------------------------------------


class TestDegradedFalsePositiveFix:
    async def test_purge_decrements_accepted_residual_stays_zero(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """N dead-letters with accepted=N/written=0/in_queue=0: purging them
        via queue_manager.purge_dead_letters + registry.record_purged must
        drop accepted_total by N so the residual stays conserved at zero
        (not latch at +N forever)."""
        reg, qm = reg_qm
        sid = "fixb-purge"
        n = 3
        for i in range(n):
            await qm.dead_letter(
                sid, _line(f"bad{i}", "/ws", {"session_id": sid}), "boom"
            )
        reg.seed_counters(accepted=n, written=0)

        purged = await qm.purge_dead_letters(sid)
        reg.record_purged(purged)

        assert reg.pipeline_counters()["accepted_total"] == 0

        await qm.refresh_all_stats()
        metrics = await reg.pipeline_metrics()
        assert metrics["residual"] == 0
        assert metrics["degraded"] is False

    async def test_transient_in_queue_not_degraded(
        self, reg_qm: tuple[SessionRegistry, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """accepted=written=2 with ONE uncommitted (in-flight) line -> in_queue=1,
        dead=0 -> residual==-1. Must NOT be degraded, even with the grace
        window collapsed to 0.0, because a negative residual is clamped to
        lost=max(0,-1)=0 -- it can never be a positive, sustained loss."""
        reg, qm = reg_qm
        sid = "fixb-transient"
        monkeypatch.setattr(registry_module, "_RESIDUAL_DEGRADED_GRACE", 0.0)

        reg.record_accepted(2)
        reg.record_written(2)
        await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))

        await qm.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["residual"] == -1
        assert metrics["degraded"] is False

    async def test_dead_letter_reports_degraded(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """A dead-lettered line (accounted-for loss) reports degraded=True on
        the very first pipeline_metrics() call -- no grace-period dependence,
        unlike a bare positive residual."""
        reg, qm = reg_qm
        sid = "fixb-dead"
        await qm.dead_letter(sid, _line("bad", "/ws", {"session_id": sid}), "boom")
        reg.seed_counters(accepted=1, written=0)

        await qm.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["dead_letter_total"] >= 1
        assert metrics["degraded"] is True

    async def test_sustained_drop_reports_degraded(
        self, reg_qm: tuple[SessionRegistry, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """accepted=2/written=1 with in_queue=0/dead=0 -> residual==+1 (a real,
        silent drop). With the grace window collapsed to 0.0, the very first
        positive-residual observation is already 'sustained' and must report
        degraded=True."""
        reg, _qm = reg_qm
        monkeypatch.setattr(registry_module, "_RESIDUAL_DEGRADED_GRACE", 0.0)
        reg.seed_counters(accepted=2, written=1)

        await reg.queue_manager.refresh_all_stats()
        metrics = await reg.pipeline_metrics()

        assert metrics["residual"] == 1
        assert metrics["degraded"] is True


# ---------------------------------------------------------------------------
# Task 7: written/retry counter increments wired into the drainer at the
# four real commit/retry sites: (1) normal-path commit, (2) retry on flush
# failure, (3) per-line success during exhausted-batch isolation, and (4) the
# finalize tail commit. These prove the live conservation counters actually
# advance on the real drain paths (not just via the record_* primitives).
# ---------------------------------------------------------------------------


class TestWrittenCounterWiring:
    async def test_normal_commit_increments_written(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """drain_worker drives a 2-line batch through the normal commit path:
        written_total == 2 after the batch is processed and committed.

        Fails with assert 0 == 2 before the record_written wiring at the
        normal-path commit site."""
        reg, qm = reg_qm
        sid = "wcw-normal"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("tool:post", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            for _ in range(50):
                await asyncio.sleep(0.02)
                if (await qm.read_batch(sid, 10)).lines == []:
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert reg.pipeline_counters()["written_total"] == 2

    async def test_retry_increments_write_retries(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """A failed flush barrier (transient deadlock proxy) increments
        write_retries_total on each retry pass before the budget is spent."""
        reg, qm = reg_qm
        sid = "wcw-retry"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("DeadlockDetected")
        )
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.sleep(0.1)  # allow a couple of failed retry passes
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert reg.pipeline_counters()["write_retries_total"] >= 1

    @pytest.mark.parametrize("commit_return_delay", [0.0, 0.05])
    async def test_exhausted_batch_per_line_success_increments_written(
        self,
        reg_qm: tuple[SessionRegistry, Any],
        monkeypatch: pytest.MonkeyPatch,
        commit_return_delay: float,
    ) -> None:
        """During linear poison isolation, each line that flushes successfully
        increments written_total by 1; the dead-lettered poison line does not.
        For [good1, poison, good2] -> written_total == 2."""
        reg, qm = reg_qm
        sid = "wcw-exhausted"

        original_commit = qm.commit

        async def _commit(session_id: str, new_offset: int) -> None:
            await original_commit(session_id, new_offset)
            # The offset is visible before commit returns to the drainer.
            await asyncio.sleep(commit_return_delay)

        monkeypatch.setattr(qm, "commit", _commit)

        fake = _AccumBufferGraph()
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph = fake  # type: ignore[assignment]

        async def _process(
            w: object, event: str, data: object, h: object, **_kw: object
        ) -> None:
            fake.buffer.add(event)

        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event", side_effect=_process
        ):
            await qm.append(sid, _line("good1", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("poison", "/ws", {"session_id": sid}))
            await qm.append(sid, _line("good2", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            try:
                for _ in range(400):
                    await asyncio.sleep(0.01)
                    # An empty queue can precede the final counter update.
                    if reg.pipeline_counters()["written_total"] == 2:
                        break
            finally:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        assert reg.pipeline_counters()["written_total"] == 2
        assert (await qm.read_batch(sid, 10)).lines == []
        assert fake.flushed == ["good1", "good2"]
        dead = await qm.read_dead_letters(sid)
        assert len(dead) == 1
        assert json.loads(dead[0]["payload"])["event"] == "poison"

    async def test_finalize_tail_commit_increments_written(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """_finalize_session drains a tail line, flushes, commits, and records
        it: written_total == 1 after a single tail line is finalized."""
        reg, qm = reg_qm
        sid = "wcw-finalize"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tail_event", "/ws", {"session_id": sid}))
            await reg._finalize_session(worker, handlers={})

        assert reg.pipeline_counters()["written_total"] == 1


# ---------------------------------------------------------------------------
# Task 12: flush-chunk bounds threaded from settings into get_or_create
# ---------------------------------------------------------------------------


def test_get_or_create_threads_flush_chunk_bounds(monkeypatch) -> None:
    """get_or_create must pass flush_chunk_rows and flush_chunk_bytes
    (sourced from Settings) into the Neo4jGraphStore constructor.

    Fails before the fix because Neo4jGraphStore is constructed without
    those kwargs; passes after the fix at registry.py:441.
    """
    captured: dict[str, object] = {}

    class _FakeStore:
        def __init__(self, **kwargs: object) -> None:
            captured.update(kwargs)

    # Neutralise the drain task so the test stays a pure wiring assertion.
    monkeypatch.setattr(SessionRegistry, "start_drain", lambda self, worker: None)
    monkeypatch.setattr(registry_module, "Neo4jGraphStore", _FakeStore)

    reg = SessionRegistry()
    reg.get_or_create("sess-1", "ws-1")

    assert captured.get("flush_chunk_rows") == 100
    assert captured.get("flush_chunk_bytes") == 4_194_304


# ---------------------------------------------------------------------------
# Task 1 (Phase 2, #278): last_successful_flush liveness field
# ---------------------------------------------------------------------------


class TestLastSuccessfulFlushField:
    """SessionWorker.last_successful_flush defaults to creation time, not 0.0."""

    def test_defaults_to_creation_time_not_zero(self) -> None:
        """last_successful_flush must default to time.time() at construction
        (same semantics as started_at), NOT 0.0.

        A 0.0 default would make every brand-new worker read as 'last flushed
        in 1970' (falsely ancient); defaulting to creation time means 'no flush
        has happened yet, but the worker is fresh.'
        """
        before = time.time()
        worker = SessionWorker(
            session_id="test-lsf",
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        after = time.time()

        # Field must exist and be bracketed by the timestamps taken around construction.
        assert before <= worker.last_successful_flush <= after
        # Must be close to started_at (both use default_factory=time.time).
        assert abs(worker.last_successful_flush - worker.started_at) < 0.1


# ---------------------------------------------------------------------------
# Task 2 (Phase 2, #278): _flush_barrier stamps last_successful_flush
# ---------------------------------------------------------------------------


class TestFlushBarrierStampsLiveness:
    """_flush_barrier stamps worker.last_successful_flush after a successful flush."""

    async def test_flush_barrier_advances_last_successful_flush(self) -> None:
        """_flush_barrier must stamp worker.last_successful_flush immediately
        after the awaited flush succeeds.

        Fails before the fix because last_successful_flush stays at the forced
        0.0 value; passes after because the stamp updates it to >= before.
        """
        registry = SessionRegistry()
        worker = SessionWorker(
            session_id="test-barrier-liveness",
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        # Replace the graph service with an AsyncMock so flush() succeeds instantly.
        worker.services.graph = AsyncMock()  # type: ignore[assignment]
        # Force to a sentinel value so we can detect any stamp.
        worker.last_successful_flush = 0.0

        before = time.time()
        await registry._flush_barrier(worker)

        worker.services.graph.flush.assert_awaited_once()
        assert worker.last_successful_flush >= before


# ---------------------------------------------------------------------------
# Task 3 (Phase 2, #278): orphaned_sessions() predicate
# ---------------------------------------------------------------------------


def _make_worker(sid: str) -> SessionWorker:
    """Minimal SessionWorker for orphan-detection tests."""
    return SessionWorker(
        session_id=sid,
        workspace="/ws",
        services=HookStateService(workspace="/ws"),
    )


class TestOrphanedSessions:
    """SessionRegistry.orphaned_sessions() returns workers whose drain task
    has completed but which are still registered."""

    async def test_completed_task_worker_is_orphaned(self) -> None:
        """A worker whose asyncio task has finished is reported as orphaned."""
        registry = SessionRegistry()
        worker = _make_worker("orphan-1")
        # Create a task that completes immediately and await it so .done() → True
        worker.task = asyncio.create_task(asyncio.sleep(0))
        await worker.task  # drive the event loop until the task is done
        registry._register_for_test(worker)

        orphans = registry.orphaned_sessions()

        assert worker in orphans
        assert [w.session_id for w in orphans] == ["orphan-1"]

    async def test_live_task_worker_is_not_orphaned(self) -> None:
        """A worker whose asyncio task is still running is NOT orphaned."""
        registry = SessionRegistry()
        worker = _make_worker("live-1")
        worker.task = asyncio.create_task(asyncio.sleep(60))
        registry._register_for_test(worker)

        try:
            assert registry.orphaned_sessions() == []
        finally:
            worker.task.cancel()

    async def test_no_task_worker_is_not_orphaned(self) -> None:
        """A worker with task=None (never started) is NOT orphaned."""
        registry = SessionRegistry()
        worker = _make_worker("notask-1")
        worker.task = None
        registry._register_for_test(worker)

        assert registry.orphaned_sessions() == []


class TestDrainerSpawnedLog:
    """Observability: get_or_create must emit an INFO milestone when it spawns
    a new drainer for a freshly-created worker."""

    @pytest.mark.asyncio
    async def test_drainer_spawned_logs_info_with_session_id(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        reg = SessionRegistry()
        sid = "sess-spawn"

        with caplog.at_level(logging.INFO, logger="context_intelligence_server"):
            worker = reg.get_or_create(sid, "/ws")

        # Clean up the real drain task started by get_or_create.
        if worker.task is not None:
            worker.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker.task

        assert any(
            r.levelno == logging.INFO
            and getattr(r, "session_id", None) == sid
            and "spawn" in r.getMessage().lower()
            for r in caplog.records
        )


class TestSessionFinalizedLog:
    """Task 5: _finalize_session must emit an INFO milestone so a finalized
    session is distinguishable from a stalled one."""

    @pytest.mark.asyncio
    async def test_session_finalized_logs_info_with_session_id(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        from unittest.mock import MagicMock

        reg = SessionRegistry()
        sid = "sess-final"
        worker = SessionWorker(
            session_id=sid,
            workspace="/ws",
            services=HookStateService(workspace="/ws"),
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)
        # Isolate from the real queue: no tail to drain, no real disk I/O.
        # (records=[] -- _finalize_session's tail loop now iterates Batch.records;
        # lines is a derived property, so an empty records is an empty tail.)
        reg.queue_manager.read_batch = AsyncMock(  # type: ignore[method-assign]
            return_value=MagicMock(records=[], lines=[])
        )
        reg.queue_manager.commit = AsyncMock()  # type: ignore[method-assign]
        reg.queue_manager.delete_drained = AsyncMock()  # type: ignore[method-assign]

        with caplog.at_level(logging.INFO, logger="context_intelligence_server"):
            await reg._finalize_session(worker, handlers=MagicMock())

        assert any(
            r.levelno == logging.INFO
            and getattr(r, "session_id", None) == sid
            and "finaliz" in r.getMessage().lower()
            for r in caplog.records
        )


# ---------------------------------------------------------------------------
# T20: get_or_create accepts created_by kwarg and binds it to the store
# ---------------------------------------------------------------------------


class TestGetOrCreateCreatedBy:
    """T20: get_or_create accepts created_by and binds it to the Neo4jGraphStore."""

    def test_get_or_create_accepts_created_by_kwarg(self) -> None:
        """T20: get_or_create does not raise when called with created_by kwarg."""
        from unittest.mock import MagicMock, patch

        from context_intelligence_server.registry import SessionRegistry

        reg = SessionRegistry()

        with (
            patch("context_intelligence_server.registry.Neo4jGraphStore") as MockStore,
            patch(
                "context_intelligence_server.registry.AsyncDiskBlobStore"
            ) as MockBlob,
            patch(
                "context_intelligence_server.registry.HookStateService"
            ) as MockService,
        ):
            MockStore.return_value = MagicMock()
            MockBlob.return_value = MagicMock()
            mock_svc = MagicMock()
            MockService.return_value = mock_svc
            # Prevent actual drain task from starting
            reg.start_drain = MagicMock()

            reg.get_or_create("test-session", "/ws", created_by="alice")

        # HookStateService must be called with created_by="alice"
        MockService.assert_called_once()
        kwargs = MockService.call_args.kwargs
        assert kwargs.get("created_by") == "alice"

    def test_get_or_create_default_created_by_is_none(self) -> None:
        """T20: get_or_create defaults created_by to None when not provided."""
        from unittest.mock import MagicMock, patch

        from context_intelligence_server.registry import SessionRegistry

        reg = SessionRegistry()

        with (
            patch("context_intelligence_server.registry.Neo4jGraphStore") as MockStore,
            patch(
                "context_intelligence_server.registry.AsyncDiskBlobStore"
            ) as MockBlob,
            patch(
                "context_intelligence_server.registry.HookStateService"
            ) as MockService,
        ):
            MockStore.return_value = MagicMock()
            MockBlob.return_value = MagicMock()
            mock_svc = MagicMock()
            MockService.return_value = mock_svc
            reg.start_drain = MagicMock()

            reg.get_or_create("test-session-2", "/ws")

        MockService.assert_called_once()
        kwargs = MockService.call_args.kwargs
        assert kwargs.get("created_by") is None


class TestSessionOwnershipInvariant:
    """T21: session-ownership invariant is observable on the get_or_create reuse path.

    Each session_id is owned by exactly one contributor.  The reuse path must:
      - log nothing at ERROR when the same (or None) created_by arrives;
      - log an ERROR and preserve the bound id when a different created_by arrives.

    Mocking strategy: patch Neo4jGraphStore / AsyncDiskBlobStore / HookStateService
    exactly as TestGetOrCreateCreatedBy does.  After the first get_or_create call
    (which stores a worker whose .services is the mock_svc MagicMock), we manually
    set mock_svc.graph.created_by = "alice" to simulate the bound state — the real
    HookStateService sets graph.created_by at construction time, but the mock does
    not, so we set it explicitly.
    """

    def test_get_or_create_reuse_keeps_bound_created_by(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Reuse with the SAME created_by emits no ERROR log (normal path)."""
        from unittest.mock import MagicMock, patch

        from context_intelligence_server.registry import SessionRegistry

        reg = SessionRegistry()

        with (
            caplog.at_level(logging.ERROR, logger="context_intelligence_server"),
            patch("context_intelligence_server.registry.Neo4jGraphStore") as MockStore,
            patch(
                "context_intelligence_server.registry.AsyncDiskBlobStore"
            ) as MockBlob,
            patch(
                "context_intelligence_server.registry.HookStateService"
            ) as MockService,
        ):
            MockStore.return_value = MagicMock()
            MockBlob.return_value = MagicMock()
            mock_svc = MagicMock()
            MockService.return_value = mock_svc
            reg.start_drain = MagicMock()

            # First call — creates the worker, binds "alice"
            reg.get_or_create("sess-same", "/ws", created_by="alice")
            # Simulate what the real HookStateService sets on graph_store
            mock_svc.graph.created_by = "alice"

            # Second call — same contributor, must be silent
            worker = reg.get_or_create("sess-same", "/ws", created_by="alice")

        error_records = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert error_records == [], (
            f"No ERROR expected for same-contributor reuse, got: {caplog.text}"
        )
        assert worker is not None

    def test_get_or_create_reuse_ignores_new_created_by_no_error(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Reuse with created_by=None (common post_events path) emits no ERROR log."""
        from unittest.mock import MagicMock, patch

        from context_intelligence_server.registry import SessionRegistry

        reg = SessionRegistry()

        with (
            caplog.at_level(logging.ERROR, logger="context_intelligence_server"),
            patch("context_intelligence_server.registry.Neo4jGraphStore") as MockStore,
            patch(
                "context_intelligence_server.registry.AsyncDiskBlobStore"
            ) as MockBlob,
            patch(
                "context_intelligence_server.registry.HookStateService"
            ) as MockService,
        ):
            MockStore.return_value = MagicMock()
            MockBlob.return_value = MagicMock()
            mock_svc = MagicMock()
            MockService.return_value = mock_svc
            reg.start_drain = MagicMock()

            # First call — creates the worker bound to "alice"
            reg.get_or_create("sess-none", "/ws", created_by="alice")
            mock_svc.graph.created_by = "alice"

            # Second call — created_by=None must never trigger the guard
            worker = reg.get_or_create("sess-none", "/ws", created_by=None)

        error_records = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert error_records == [], (
            f"No ERROR expected when incoming created_by is None, got: {caplog.text}"
        )
        assert worker is not None

    def test_invariant_violation_is_observed_and_not_overwritten(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Conflicting created_by: ERROR logged, bound id preserved, no exception."""
        from unittest.mock import MagicMock, patch

        from context_intelligence_server.registry import SessionRegistry

        reg = SessionRegistry()

        with (
            caplog.at_level(logging.ERROR, logger="context_intelligence_server"),
            patch("context_intelligence_server.registry.Neo4jGraphStore") as MockStore,
            patch(
                "context_intelligence_server.registry.AsyncDiskBlobStore"
            ) as MockBlob,
            patch(
                "context_intelligence_server.registry.HookStateService"
            ) as MockService,
        ):
            MockStore.return_value = MagicMock()
            MockBlob.return_value = MagicMock()
            mock_svc = MagicMock()
            MockService.return_value = mock_svc
            reg.start_drain = MagicMock()

            # First call — creates the worker bound to "alice"
            reg.get_or_create("sess-conflict", "/ws", created_by="alice")
            mock_svc.graph.created_by = "alice"

            # Second call — conflicting contributor "bob" arrives
            worker = reg.get_or_create("sess-conflict", "/ws", created_by="bob")

        # 1. An ERROR record must have been emitted
        error_records = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(error_records) == 1, (
            f"Expected exactly 1 ERROR record, got {len(error_records)}: {caplog.text}"
        )
        msg = error_records[0].getMessage()
        assert "session_ownership_invariant_violation" in msg, (
            f"Expected greppable token in ERROR message, got: {msg!r}"
        )
        assert "alice" in msg, f"Expected bound id 'alice' in message, got: {msg!r}"
        assert "bob" in msg, f"Expected incoming id 'bob' in message, got: {msg!r}"

        # 2. Bound id must NOT be overwritten
        assert mock_svc.graph.created_by == "alice", (
            f"Bound id must be preserved; got: {mock_svc.graph.created_by!r}"
        )

        # 3. Worker is returned — no exception raised
        assert worker is not None


class TestParseLineWorkingDir:
    """_parse_line reads working_dir off the DURABLE queue line.

    This is the load-bearing property of working-dir attribution: the value is
    persisted with the event by post_events (which stores the raw request body
    verbatim), so it is still there for a worker respawned by crash recovery or
    dead-letter replay — neither of which ever sees the original HTTP request.
    """

    def test_parse_line_reads_top_level_working_dir(self) -> None:
        from context_intelligence_server.registry import SessionRegistry

        raw = json.dumps(
            {
                "event": "tool:pre",
                "workspace": "-ws",
                "working_dir": "/home/user/project",
                "data": {"session_id": "s1"},
            }
        ).encode("utf-8")
        event, workspace, working_dir, data, event_identity = (
            SessionRegistry._parse_line(raw)
        )
        assert event == "tool:pre"
        assert workspace == "-ws"
        assert working_dir == "/home/user/project"
        assert data == {"session_id": "s1"}
        assert event_identity is None

    def test_parse_line_working_dir_absent_is_none(self) -> None:
        """A line with no working_dir yields None, not "" — absent != blank."""
        from context_intelligence_server.registry import SessionRegistry

        raw = json.dumps(
            {"event": "tool:pre", "workspace": "-ws", "data": {"session_id": "s1"}}
        ).encode("utf-8")
        _event, _ws, working_dir, _data, _identity = SessionRegistry._parse_line(raw)
        assert working_dir is None

    def test_parse_line_working_dir_empty_string_is_none(self) -> None:
        """An empty working_dir normalizes to None so it cannot satisfy the
        populate-if-missing guard and block the real value later."""
        from context_intelligence_server.registry import SessionRegistry

        raw = json.dumps(
            {
                "event": "tool:pre",
                "workspace": "-ws",
                "working_dir": "",
                "data": {"session_id": "s1"},
            }
        ).encode("utf-8")
        _event, _ws, working_dir, _data, _identity = SessionRegistry._parse_line(raw)
        assert working_dir is None


class TestTransientInfraFailuresAreNeverDeadLettered:
    """A dependency outage must never be charged to the payload.

    INCIDENT 2026-09-09 (production, team-shared). ``GET /status`` on the
    shared instance reported ``dead_letter_total: 82,880`` against
    ``written_total: 116,954``. 78,422 of those dead letters carried the
    single error string::

        failed to obtain a connection from the pool within 30.0s (timeout)

    Those were healthy events. The Neo4j connection pool was briefly
    exhausted, the batch burned ``max_delivery_attempts``, and
    ``_handle_exhausted_batch`` dead-lettered every line AND committed the
    offset past it -- so they were never retried and never replayed on boot.
    The clients had already been told ``202``.

    The defect was policy, not mechanics: ONE retry budget served two
    incompatible jobs -- quarantining a poison PAYLOAD and surviving an
    unavailable DEPENDENCY. Retrying cannot fix a malformed payload, and no
    payload change can make a dead socket answer.

    These tests pin the split. They assert on the SPECIFIC forbidden
    outcome -- data destroyed -- not on liveness.
    """

    @staticmethod
    def _pool_timeout() -> Exception:
        """The exact driver exception the production spool recorded."""
        from neo4j.exceptions import ConnectionAcquisitionTimeoutError

        return ConnectionAcquisitionTimeoutError(
            "failed to obtain a connection from the pool within 30.0s (timeout)"
        )

    @pytest.mark.parametrize(
        "error_type",
        [
            registry_module.UnsafeMetadataDirectory,
            RuntimeError,
            OSError,
            sqlite3.OperationalError,
        ],
    )
    async def test_dispatch_logging_only_sanitizes_classified_expiry(
        self, monkeypatch, caplog, error_type
    ):
        """Keep unexpected exception context; never stringify the expiry marker."""
        from context_intelligence_server.pipeline import setup_handlers
        from context_intelligence_server.status import EventRingBuffer

        detail = "synthetic-private-storage-text-/private/fixture.sqlite3"
        if error_type is registry_module.UnsafeMetadataDirectory:

            class NoStringExpiry(registry_module.UnsafeMetadataDirectory):
                def __str__(self):
                    raise AssertionError("classified expiry must not be stringified")

            exc = NoStringExpiry(detail)
        else:
            exc = error_type(detail)
        root = RuntimeError("synthetic-private-root-cause")

        async def fail(*args, **kwargs):
            raise exc from root

        worker = SessionWorker(
            "logging-fixture", "/ws", HookStateService(workspace="/ws")
        )
        monkeypatch.setattr(worker.services, "ensure_session_node", fail)
        ring = EventRingBuffer()
        monkeypatch.setattr(registry_module, "ring_buffer", ring)
        reg = SessionRegistry()
        caplog.set_level(logging.DEBUG)
        with pytest.raises(error_type) as caught:
            await reg._process_one(
                worker,
                "tool:post",
                {"session_id": worker.session_id},
                setup_handlers(worker.services),
            )
        assert caught.value is exc and caught.value.__cause__ is root
        assert worker.error_count == 1 and worker.events_processed == 0
        assert ring.recent()[0].result == "error"
        if error_type is registry_module.UnsafeMetadataDirectory:
            assert caplog.records == []
            assert "expiry" in ring.recent()[0].error.lower()
            assert detail not in ring.recent()[0].error
        else:
            assert len(caplog.records) == 2
            assert all(
                record.exc_info and record.exc_info[1] is exc
                for record in caplog.records
            )
            assert detail in caplog.text and str(root) in caplog.text
            assert ring.recent()[0].error == str(exc)

    @pytest.mark.parametrize("start_in_isolation", [False, True])
    async def test_classified_expiry_retry_sampling_and_isolation(
        self, reg_qm, monkeypatch, caplog, start_in_isolation
    ):
        """A raw marker/cause must not leak through either retry warning path."""
        from context_intelligence_server.status import EventRingBuffer

        reg, qm = reg_qm
        sid = "expiry-isolation-fixture"
        worker = SessionWorker(sid, "/ws", HookStateService(workspace="/ws"))
        ring = EventRingBuffer(maxlen=100)
        monkeypatch.setattr(registry_module, "ring_buffer", ring)
        monkeypatch.setattr(registry_module, "_TRANSIENT_BACKOFF_BASE", 0)
        monkeypatch.setattr(registry_module, "_TRANSIENT_BACKOFF_CAP", 0)
        reg._max_delivery_attempts = 1
        reg._register_for_test(worker)
        if start_in_isolation:
            monkeypatch.setattr(
                worker.services.graph,
                "flush",
                AsyncMock(side_effect=[RuntimeError("force isolation"), None]),
            )
            monkeypatch.setattr(worker.services.graph, "close", AsyncMock())

        detail = "synthetic-private-expiry-text-/private/fixture.sqlite3"
        root_detail = "synthetic-private-sqlite-cause"
        held, repaired, committed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        failures = 0
        dispatches = 0

        async def ensure(*args, **kwargs):
            nonlocal failures, dispatches
            dispatches += 1
            if start_in_isolation and dispatches == 1:
                return  # Fail the flush, then meet the expiry outage in isolation.
            if failures == 41:
                await repaired.wait()
                return
            failures += 1
            if failures == 41:
                held.set()
            try:
                raise sqlite3.OperationalError(root_detail)
            except sqlite3.OperationalError as cause:
                raise registry_module.UnsafeMetadataDirectory(detail) from cause

        monkeypatch.setattr(worker.services, "ensure_session_node", ensure)
        monkeypatch.setattr(qm, "commit", AsyncMock(wraps=qm.commit))
        monkeypatch.setattr(qm, "dead_letter", AsyncMock(wraps=qm.dead_letter))
        reg.on_batch_written = lambda *_: committed.set()
        await qm.append(
            sid,
            _line(
                "tool:post", "/ws",
                {"session_id": sid, "timestamp": "2026-01-01T00:00:00Z"},
            ),
        )
        reg.record_accepted()
        caplog.set_level(logging.DEBUG)
        task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=60))
        try:
            await asyncio.wait_for(held.wait(), 5)
            assert await qm.pending_count(sid) == 1
            qm.commit.assert_not_awaited()
            qm.dead_letter.assert_not_awaited()
            retries = [
                record for record in caplog.records
                if "drain_batch_transient_retry" in record.getMessage()
            ]
            assert [record.args[1] for record in retries] == [1, 20, 40]
            assert all(record.exc_info is None for record in retries)
            assert detail not in caplog.text and root_detail not in caplog.text
            assert all(detail not in record.error for record in ring.recent())
            assert all(
                "expiry" in record.error.lower()
                for record in ring.recent()
                if record.result == "error"
            )
            # Only the deliberate, unrelated flush failure keeps its traceback.
            tracebacks = [record for record in caplog.records if record.exc_info]
            assert len(tracebacks) == int(start_in_isolation)
            if start_in_isolation:
                assert str(tracebacks[0].exc_info[1]) == "force isolation"
            assert worker.error_count == 41
            assert reg.pipeline_counters()["written_total"] == 0
            repaired.set()
            await asyncio.wait_for(committed.wait(), 5)
        finally:
            repaired.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        qm.commit.assert_awaited_once()
        qm.dead_letter.assert_not_awaited()
        assert await qm.pending_count(sid) == 0
        assert reg.pipeline_counters() == dict(
            accepted_total=1, written_total=1, replayed_total=0, write_retries_total=41
        )
        assert detail not in caplog.text and root_detail not in caplog.text

    @pytest.mark.parametrize("tail_site", ["initial", "late"])
    @pytest.mark.parametrize("outcome", ["repair", "cancel"])
    async def test_terminal_tail_expiry_retry(
        self, reg_qm, monkeypatch, caplog, tail_site, outcome
    ):
        """Hold both finalizer tails through a long outage; repair needs no new event."""
        reg, qm = reg_qm
        sid = "expiry-tail-fixture"
        graph = SimpleNamespace(flush=AsyncMock(), close=AsyncMock())
        worker = SessionWorker(sid, "/ws", SimpleNamespace(graph=graph))
        reg._register_for_test(worker)
        reg.drain_batch_size = 1
        monkeypatch.setattr(registry_module, "setup_handlers", lambda _: {})
        monkeypatch.setattr(qm, "commit", AsyncMock(wraps=qm.commit))
        monkeypatch.setattr(qm, "dead_letter", AsyncMock(wraps=qm.dead_letter))
        first_event = "session:end" if tail_site == "initial" else "tool:pre"
        failures_left = {first_event: 1101, "tool:post": 1}
        terminal_dispatches = 0
        detail = "synthetic-private-expiry-/private/tail.sqlite3"
        root_detail = "synthetic-private-tail-cause"

        async def dispatch(_worker, event, *_args, **_kwargs):
            nonlocal terminal_dispatches
            if event == "session:end":
                terminal_dispatches += 1
                if terminal_dispatches == 1 or tail_site == "late":
                    return  # Enter the real finalizer before the outage begins.
            if failures_left[event]:
                failures_left[event] -= 1
                raise registry_module.UnsafeMetadataDirectory(detail) from (
                    sqlite3.OperationalError(root_detail)
                )

        monkeypatch.setattr(registry_module, "process_event", dispatch)
        real_delete = qm.delete_drained
        delete_calls = 0

        async def delete_drained(key):
            nonlocal delete_calls
            delete_calls += 1
            if tail_site == "late" and delete_calls == 1:
                # Simulate an append winning the drain/delete race, not repair traffic.
                for event in ("tool:pre", "tool:post"):
                    await qm.append(key, _line(event, "/ws", {"session_id": key}))
                    reg.record_accepted()
            return await real_delete(key)

        monkeypatch.setattr(qm, "delete_drained", delete_drained)
        await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
        reg.record_accepted()
        if tail_site == "initial":
            await qm.append(sid, _line("tool:post", "/ws", {"session_id": sid}))
            reg.record_accepted()

        held, repaired = asyncio.Event(), asyncio.Event()
        delays = []
        real_sleep = asyncio.sleep

        async def backoff(delay):
            delays.append(delay)
            if len(delays) == 1101:
                held.set()
                await repaired.wait()
            else:
                await real_sleep(0)

        monkeypatch.setattr(registry_module.asyncio, "sleep", backoff)
        caplog.set_level(logging.DEBUG)
        reg.start_drain(worker)
        task = worker.task
        waiter = asyncio.create_task(held.wait())
        try:
            await asyncio.wait_for(
                asyncio.wait((task, waiter), return_when=asyncio.FIRST_COMPLETED), 5
            )
            assert held.is_set(), "expiry tail became an orphan instead of retrying"
            assert not task.done() and reg.orphaned_sessions() == []
            assert not worker.store_closed
            graph.close.assert_not_awaited()
            qm.dead_letter.assert_not_awaited()
            assert qm.commit.await_count == (1 if tail_site == "initial" else 2)
            fresh = QueueManager(qm._dir)
            assert await fresh.pending_count(sid) == 2
            assert reg.pipeline_counters()["write_retries_total"] == 1101
            retries = [
                r for r in caplog.records
                if "drain_batch_transient_retry" in r.getMessage()
            ]
            sampled = [1, *range(20, 1102, 20)]
            assert [r.args[1] for r in retries] == sampled
            assert all(r.args[3] == "Expiry lookup unavailable" for r in retries)
            early = [min(0.05 * 2**i, 30.0) for i in range(64)]
            assert delays[:64] == early
            assert delays[64:] == [30.0] * (1101 - 64)
            if outcome == "cancel":
                task.cancel()
            else:
                repaired.set()
            await asyncio.wait_for(asyncio.shield(task), 5)
            assert worker.store_closed and reg.active_count() == 0
            graph.close.assert_awaited_once()
            qm.dead_letter.assert_not_awaited()
            assert await QueueManager(qm._dir).pending_count(sid) == (
                2 if outcome == "cancel" else 0
            )
            assert await fresh.read_dead_letters(sid) == []
            if outcome == "repair":
                assert not qm._log_path(sid).exists()
                assert len(reg.completed_sessions()) == 1
                assert reg.pipeline_counters()["written_total"] == (
                    2 if tail_site == "initial" else 3
                )
                assert reg.pipeline_counters()["write_retries_total"] == 1102
                # A successful batch resets both backoff and warning sampling.
                assert delays[-1] == 0.05
                retries = [
                    r for r in caplog.records
                    if "drain_batch_transient_retry" in r.getMessage()
                ]
                assert [r.args[1] for r in retries] == [*sampled, 1]
            assert detail not in caplog.text and root_detail not in caplog.text
            assert all(r.exc_info is None for r in caplog.records)
            assert "finalize_orphan" not in caplog.text
        finally:
            waiter.cancel()
            if not task.done():
                task.cancel()
            await asyncio.wait_for(
                asyncio.gather(task, waiter, return_exceptions=True), 5
            )

    @pytest.mark.parametrize("start_in_isolation", [False, True])
    @pytest.mark.parametrize(
        ("base", "cap"),
        [
            pytest.param(0.05, 30.0, id="default"),
            pytest.param(0.001, 16.0, id="later-cap"),
            pytest.param(0.125, 0.5, id="early-cap"),
            pytest.param(1.0, 0.25, id="base-above-cap"),
            pytest.param(0.0, 30.0, id="zero-base"),
            pytest.param(0.05, 0.0, id="zero-cap"),
        ],
    )
    async def test_prolonged_transient_backoff_is_bounded(
        self,
        reg_qm: tuple[SessionRegistry, Any],
        monkeypatch: pytest.MonkeyPatch,
        start_in_isolation: bool,
        base: float,
        cap: float,
    ) -> None:
        """Keep the schedule past the old overflow, including isolation resets."""
        reg, qm = reg_qm
        sid = "s-prolonged-transient"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        reg._register_for_test(worker)
        reg._max_delivery_attempts = 1
        monkeypatch.setattr(registry_module, "_TRANSIENT_BACKOFF_BASE", base)
        monkeypatch.setattr(registry_module, "_TRANSIENT_BACKOFF_CAP", cap)
        monkeypatch.setattr(registry_module, "process_event", AsyncMock())
        monkeypatch.setattr(qm, "commit", AsyncMock(wraps=qm.commit))
        monkeypatch.setattr(qm, "dead_letter", AsyncMock(wraps=qm.dead_letter))

        failures: list[Exception] = []
        if start_in_isolation:
            failures.append(RuntimeError("isolate the batch"))
        failures.extend(ConnectionError("storage unavailable") for _ in range(1100))
        # A deterministic failure resets the schedule; the transient failure
        # during real line isolation starts it again, then normal retries double.
        failures.append(RuntimeError("isolate the batch again"))
        failures.extend(ConnectionError("storage unavailable") for _ in range(4))
        monkeypatch.setattr(
            worker.services.graph, "flush", AsyncMock(side_effect=[*failures, None])
        )
        monkeypatch.setattr(worker.services.graph, "close", AsyncMock())
        monkeypatch.setattr(worker.services.graph, "discard_buffer", MagicMock())

        delays: list[float] = []

        async def record_sleep(delay: float) -> None:
            qm.commit.assert_not_awaited()
            qm.dead_letter.assert_not_awaited()
            delays.append(delay)

        # Advance every attempt immediately, without wall-clock backoff.
        monkeypatch.setattr(registry_module.asyncio, "sleep", record_sleep)
        committed = asyncio.Event()
        reg.on_batch_written = lambda *_: committed.set()
        await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
        task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=60.0))
        waiter = asyncio.create_task(committed.wait())
        try:
            await asyncio.wait_for(
                asyncio.wait((task, waiter), return_when=asyncio.FIRST_COMPLETED), 5
            )
            if task.done():
                task.result()  # Surface overflow immediately, not as a wait timeout.
            assert committed.is_set()
        finally:
            task.cancel()
            waiter.cancel()
            await asyncio.gather(task, waiter, return_exceptions=True)

        # Use the original arithmetic only for small, safe exponents.
        early = [min(base * (2**exponent), cap) for exponent in range(64)]
        assert delays[:64] == early
        assert delays[64:1100] == [early[-1]] * (1100 - 64)
        assert delays[1100:] == early[:4]
        qm.commit.assert_awaited_once()
        qm.dead_letter.assert_not_awaited()
        assert await qm.pending_count(sid) == 0
        assert reg.pipeline_counters()["written_total"] == 1

    @pytest.mark.asyncio
    async def test_pool_timeout_holds_the_event_and_recovers_it(
        self, reg_qm: tuple[SessionRegistry, Any], caplog: pytest.LogCaptureFixture
    ) -> None:
        """The 2026-09-09 loss, reproduced: outage then recovery, nothing lost.

        Flush fails with a pool timeout more times than the poison budget
        allows, then succeeds. Pre-fix, the budget was spent and the line was
        dead-lettered + committed past. Post-fix it is held in the queue and
        written when the pool recovers.
        """
        reg, qm = reg_qm
        sid = "s-pool-timeout"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )

        # Fail well past max_delivery_attempts, then recover.
        fail_times = reg._max_delivery_attempts + 3
        calls = {"n": 0}

        async def flaky_flush(*_a: Any, **_kw: Any) -> None:
            calls["n"] += 1
            if calls["n"] <= fail_times:
                raise TestTransientInfraFailuresAreNeverDeadLettered._pool_timeout()

        worker.services.graph.flush = flaky_flush  # type: ignore[method-assign]
        reg._register_for_test(worker)

        dead: list[tuple[str, bytes, str]] = []

        async def record_dead(key: str, raw: bytes, err: str) -> None:
            dead.append((key, raw, err))

        qm.dead_letter = record_dead  # type: ignore[method-assign]

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            with caplog.at_level(logging.WARNING, logger="context_intelligence_server"):
                task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
                for _ in range(400):
                    await asyncio.sleep(0.02)
                    if calls["n"] > fail_times:
                        break
                await asyncio.sleep(0.15)  # let the successful commit land
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        assert dead == [], (
            f"a transient pool timeout dead-lettered {len(dead)} healthy "
            f"event(s) -- this is the 2026-09-09 mechanism that destroyed "
            f"78,422 events: {dead[:2]}"
        )
        assert any(
            "drain_batch_transient_retry" in r.getMessage() for r in caplog.records
        ), "a transient retry must be visible to an operator"
        # The event survived the outage and was ultimately written.
        assert calls["n"] > fail_times

    @pytest.mark.asyncio
    async def test_pool_timeout_does_not_advance_the_committed_offset(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """The offset is what makes the loss PERMANENT -- it must not move.

        Dead-lettering alone is recoverable (the bytes are in .dead.jsonl).
        Committing past them is what guarantees they are never retried and
        never picked up by boot recovery.
        """
        reg, qm = reg_qm
        sid = "s-offset-hold"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock(  # type: ignore[method-assign]
            side_effect=TestTransientInfraFailuresAreNeverDeadLettered._pool_timeout()
        )
        reg._register_for_test(worker)

        committed: list[int] = []
        real_commit = qm.commit

        async def spy_commit(key: str, offset: int) -> None:
            committed.append(offset)
            await real_commit(key, offset)

        qm.commit = spy_commit  # type: ignore[method-assign]
        dead: list[Any] = []

        async def record_dead(key: str, raw: bytes, err: str) -> None:
            dead.append((key, raw, err))

        qm.dead_letter = record_dead  # type: ignore[method-assign]

        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("tool:pre", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=0.05))
            # Far longer than the 5 x 50ms it used to take to exhaust the budget.
            await asyncio.sleep(1.5)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        assert dead == [], "transient failure must not dead-letter"
        assert committed == [], (
            f"offset advanced to {committed} while the database was "
            f"unreachable -- the event can never be retried or recovered"
        )
        # The line is still on the log, still uncommitted, still replayable.
        batch = await qm.read_batch(sid, max_items=10)
        assert len(batch.records) == 1

    @pytest.mark.asyncio
    async def test_outage_starting_mid_isolation_aborts_without_dead_lettering(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """Line isolation is the second place the same loss can happen.

        A batch can fail for a genuinely poison reason, enter
        ``_handle_exhausted_batch``, and THEN meet an outage while isolating.
        Pre-fix, every remaining healthy record in that batch was
        dead-lettered against a database that simply was not there.
        """
        reg, qm = reg_qm
        sid = "s-isolation-abort"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock(  # type: ignore[method-assign]
            side_effect=TestTransientInfraFailuresAreNeverDeadLettered._pool_timeout()
        )
        reg._register_for_test(worker)
        qm.dead_letter = AsyncMock()  # type: ignore[method-assign]
        qm.commit = AsyncMock()  # type: ignore[method-assign]

        healthy = MagicMock()
        healthy.records = [
            Record(_line("tool:pre", "/ws", {"session_id": sid}) + b"\n", 0, 80)
        ]

        with (
            patch(
                "context_intelligence_server.registry.process_event",
                new_callable=AsyncMock,
            ),
            pytest.raises(registry_module._TransientInfraFailure),
        ):
            await reg._handle_exhausted_batch(worker, healthy, handlers=MagicMock())

        qm.dead_letter.assert_not_awaited()
        qm.commit.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_genuine_poison_is_still_dead_lettered(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """Guard against over-correction.

        The fix must not turn the dead-letter queue off. A deterministic
        per-record failure -- the kind no retry can fix -- must still be
        quarantined, or one bad line stalls its session forever.
        """
        reg, qm = reg_qm
        sid = "s-real-poison"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        reg._register_for_test(worker)
        qm.dead_letter = AsyncMock()  # type: ignore[method-assign]
        qm.commit = AsyncMock()  # type: ignore[method-assign]

        # Unparseable bytes: _parse_line raises, which is not transient.
        poison = MagicMock()
        poison.records = [Record(b"{ not valid json", 0, 17)]

        await reg._handle_exhausted_batch(worker, poison, handlers=MagicMock())

        qm.dead_letter.assert_awaited()
        qm.commit.assert_awaited()

    def test_classifier_separates_infra_from_payload(self) -> None:
        """The allow-list itself, pinned.

        A type nobody has classified must fall through to the poison path
        (the pre-existing behaviour), because the failure modes are
        asymmetric: transient-as-poison destroys data silently, whereas
        poison-as-transient only stalls one session loudly.
        """
        from neo4j.exceptions import (
            ClientError,
            ConnectionAcquisitionTimeoutError,
            ServiceUnavailable,
            SessionExpired,
            TransientError,
        )

        is_transient = registry_module._is_transient_infra_error

        # Infrastructure -- retry forever, never dead-letter.
        assert is_transient(ConnectionAcquisitionTimeoutError("pool"))
        assert is_transient(ServiceUnavailable("down"))
        assert is_transient(SessionExpired("failover"))
        assert is_transient(TransientError("deadlock"))
        assert is_transient(asyncio.TimeoutError())
        assert is_transient(OSError("connection reset"))
        assert is_transient(sqlite3.OperationalError("database is locked"))

        # Deterministic -- dead-letterable.
        assert not is_transient(
            ValueError("Invalid Neo4j label identifier: 'X-yEvent'")
        )
        assert not is_transient(ClientError("bad cypher"))
        assert not is_transient(json.JSONDecodeError("boom", "{", 0))
        assert not is_transient(RuntimeError("handler bug"))

    def test_over_budget_worker_key_value_error_is_not_transient(self) -> None:
        """QueueManager._validate_session_id's over-length rejection MUST be
        classified as poison (dead-letterable), never as transient infra.

        If this were misclassified as transient (e.g. if it were an OSError
        instead of a ValueError), a permanently-oversized worker key would
        retry forever and never dead-letter -- a silent, permanent stall
        strictly worse than the crash-loop it replaces. See
        queue_manager.py's ``_validate_session_id`` for the raise site this
        pins.
        """
        from context_intelligence_server.queue_manager import (
            _MAX_KEY_BYTES,
            QueueManager,
        )

        is_transient = registry_module._is_transient_infra_error

        too_long = "x" * (_MAX_KEY_BYTES + 1)
        with pytest.raises(ValueError, match="too long") as excinfo:
            QueueManager._validate_session_id(too_long)

        assert not is_transient(excinfo.value)


class TestRecoveryFlushEligibilityCoversDispatchedBatch:
    """Eligibility is judged on every dispatched record, not only the acked prefix.

    ``drain_worker`` acknowledges only ``records[:safe_count]`` of a batch that
    reaches ``session:end``, but the terminal record has already been dispatched
    into the graph buffer.  The recovery eligibility hook must therefore see the
    whole dispatched batch or a quarantined terminal-only batch would flush.
    """

    @staticmethod
    def _recovery_worker(
        reg: SessionRegistry, sid: str
    ) -> tuple[SessionWorker, list[list[Any]]]:
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.close = AsyncMock()  # type: ignore[method-assign]
        worker.services.graph.discard_buffer = MagicMock()  # type: ignore[method-assign]
        reg._register_for_test(worker)
        seen: list[list[Any]] = []

        def refuse(_worker: Any, records: list[Any]) -> None:
            seen.append(list(records))
            _worker.services.graph.discard_buffer()
            raise RuntimeError("recovery record was terminalized before graph flush")

        reg.is_recovery = True
        reg.before_recovery_flush = refuse
        return worker, seen

    async def test_terminal_only_batch_is_checked_and_not_flushed(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        reg, qm = reg_qm
        sid = "elig-terminal-only"
        worker, seen = self._recovery_worker(reg, sid)
        with patch(
            "context_intelligence_server.registry.process_event",
            new_callable=AsyncMock,
        ):
            await qm.append(sid, _line("session:end", "/ws", {"session_id": sid}))
            task = asyncio.create_task(reg.drain_worker(worker, flush_timeout=10.0))
            await asyncio.sleep(0.3)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        assert seen, "eligibility hook never saw the terminal-only batch"
        assert all(len(call) == 1 for call in seen)
        cast(AsyncMock, worker.services.graph.flush).assert_not_awaited()
        cast(MagicMock, worker.services.graph.discard_buffer).assert_called()

    async def test_mixed_batch_hook_sees_terminal_record_but_commit_unchanged(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        reg, qm = reg_qm
        sid = "elig-mixed"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg.is_recovery = True
        seen: list[list[bytes]] = []
        reg.before_recovery_flush = lambda _w, records: seen.append(
            [r.raw for r in records]
        )
        batch_lines = [
            _line("tool:pre", "/ws", {"session_id": sid}),
            _line("session:end", "/ws", {"session_id": sid}),
        ]
        for raw in batch_lines:
            await qm.append(sid, raw)
        batch = await qm.read_batch(sid, max_items=10)
        committed: list[int] = []
        real_commit = qm.commit

        async def spy_commit(session_id: str, offset: int) -> Any:
            committed.append(offset)
            return await real_commit(session_id, offset)

        qm.commit = spy_commit  # type: ignore[method-assign]
        await reg._flush_and_commit(
            worker,
            batch.records[:1],
            batch.records[1].start,
            eligibility_records=batch.records,
        )

        assert seen == [batch_lines]  # full dispatched batch, terminal included
        assert committed == [batch.records[1].start]  # ack still stops before it

    async def test_default_eligibility_is_the_committed_records(
        self, reg_qm: tuple[SessionRegistry, Any]
    ) -> None:
        """Other callers pass only the full list and keep their behavior."""
        reg, qm = reg_qm
        sid = "elig-default"
        worker = SessionWorker(
            session_id=sid, workspace="/ws", services=HookStateService(workspace="/ws")
        )
        worker.services.graph.flush = AsyncMock()  # type: ignore[method-assign]
        reg.is_recovery = True
        seen: list[list[bytes]] = []
        reg.before_recovery_flush = lambda _w, records: seen.append(
            [r.raw for r in records]
        )
        raw = _line("tool:pre", "/ws", {"session_id": sid})
        await qm.append(sid, raw)
        batch = await qm.read_batch(sid, max_items=10)
        await reg._flush_and_commit(worker, batch.records, batch.end_offset)
        assert seen == [[raw]]
