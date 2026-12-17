"""RET-2 on disposable local disk: default jobs and real process restart recovery."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import contextmanager

import pytest

from context_intelligence_server import blob_retention as r
from context_intelligence_server import preview_inventory as pi
from context_intelligence_server import retention_inventory as ri
from context_intelligence_server import retention_service as rs
from context_intelligence_server.blob_store import AsyncDiskBlobStore
from context_intelligence_server.config import Settings
from tests.test_online_retention import finish, payload, ready, until


def durable(root):
    with sqlite3.connect(root / r.METADATA / ri.DATABASE) as db:
        return json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])


def mutate(root, change):
    with sqlite3.connect(root / r.METADATA / ri.DATABASE) as db:
        saved = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        change(saved, db)
        db.execute("UPDATE state SET body=? WHERE id=1", (json.dumps(saved),))


def test_sealed_jobs_need_no_operator_configuration():
    assert "retention_resume" not in Settings.model_fields
    assert rs.NEW_PREVIEW_PROTOCOL == ri.PROTOCOL


async def test_sealed_scope_replacement_and_observational_replay(tmp_path, monkeypatch):
    original = payload(tmp_path, "original")
    replaced = payload(tmp_path, "replaced")
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        sealed = durable(tmp_path)
        assert sealed["sealed"] and sealed["done"] and sealed["candidate_count"] == 2
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            with pytest.raises(sqlite3.IntegrityError, match="sealed"):
                db.execute(
                    "INSERT INTO candidates VALUES (x'31', '[]', 1, 1, 'pending')"
                )
        # Same logical slot with backdated mtime is still a different generation.
        replaced.unlink()
        payload(tmp_path, "replaced").write_text('{"replacement":true}')
        unapproved = payload(tmp_path, "new-after-seal")
        monkeypatch.setattr(r, "scan_window", lambda *a, **k: pytest.fail("apply rescanned"))
        monkeypatch.setattr(r, "recovery_page", lambda *a, **k: pytest.fail("legacy recovery"))
        started = await service.start(identity, "prune")
        assert started["confirmed"] and durable(tmp_path)["approval"]["id"] == identity
        task = service.task
        assert (await service.start(identity, "prune"))["id"] == identity
        assert service.task is task
        await finish(service)
        result = service.status()
        assert result["state"] == "completed", result
        assert result["report"]["deleted"] == 1
        assert result["report"]["changed"] == 1
        assert not original.exists() and replaced.exists() and unapproved.exists()
        before = durable(tmp_path)
        assert await service.start(identity, "prune") == result
        assert durable(tmp_path) == before
    finally:
        await service.close()
    reopened = await rs.RetentionService.open(tmp_path)
    try:
        assert reopened.status() == result
        assert reopened.task is None
    finally:
        await reopened.close()


async def test_deleted_manifest_row_never_claims_complete(tmp_path):
    blob = payload(tmp_path)
    crash(tmp_path, "after_approval")
    mutate(tmp_path, lambda state, db: db.execute("DELETE FROM candidates"))
    service = await rs.RetentionService.open(tmp_path)
    try:
        await finish(service)
        with pytest.raises(rs.JobUnavailable):
            service.status()
        assert durable(tmp_path)["job"]["state"] == "running"
        assert blob.exists()
    finally:
        await service.close()


# Instrument actual runtime transactions, not a toy protocol. os._exit leaves
# genuine SQLite rollback journals and drops locks with no shutdown checkpoint.
RUNNER = r'''
import asyncio, json, os, sys
from contextlib import contextmanager
from context_intelligence_server import blob_retention as r
from context_intelligence_server import retention_inventory as ri
from context_intelligence_server import retention_service as rs
root, cut = sys.argv[1:]
confirmed_cancel = "confirmed_cancellation" in cut
cut = cut.replace("_confirmed", "")
flag = None
initial_deleted = 0
original_save = ri.Inventory.save
original_open = ri.Inventory.open
original_unlink = os.unlink
original_window = rs.RetentionService._inventory_window

def die():
    os._exit(83)

def save(self, state):
    global flag
    event = None
    job = state.get("job", {})
    if job.get("state") == "ready":
        event = "seal"
    if state.get("approval") is not None:
        event = "approval"
        if self.db.execute("SELECT 1 FROM candidates WHERE status='intent' LIMIT 1").fetchone():
            event = "intent"
        if state.get("apply_report", {}).get("deleted", 0) > initial_deleted:
            event = "settlement"
    if job.get("state") == "cancelled":
        event = "cancellation"
    if event and cut == "before_" + event:
        die()
    original_save(self, state)
    flag = event

@classmethod
@contextmanager
def opening(cls, *args, **kwargs):
    global flag, initial_deleted
    flag = None
    with original_open(*args, **kwargs) as inventory:
        exists = inventory.db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='state'"
        ).fetchone()
        saved = inventory.db.execute("SELECT body FROM state WHERE id=1").fetchone() if exists else None
        initial_deleted = json.loads(saved[0]).get("apply_report", {}).get("deleted", 0) if saved else 0
        yield inventory
    event, flag = flag, None
    if event and cut == "after_" + event:
        die()

def unlink(name, *args, **kwargs):
    if str(name).endswith(".json") and "dir_fd" in kwargs and cut == "before_unlink":
        die()
    result = original_unlink(name, *args, **kwargs)
    if str(name).endswith(".json") and "dir_fd" in kwargs and cut == "after_unlink":
        die()
    return result

def window(self):
    result = original_window(self)
    if cut == "preview_window" and self.report.files > 0:
        die()
    return result

ri.Inventory.save = save
ri.Inventory.open = opening
rs.RetentionService._inventory_window = window
os.unlink = unlink

async def main():
    service = await rs.RetentionService.open(root, resume=not confirmed_cancel)
    if service.job is None:
        await service.preview("30d")
    if service.job["state"] == "previewing":
        await service.task
    identity = service.status()["id"]
    if cut.endswith("cancellation"):
        await service.cancel(identity)
    elif service.job["state"] == "ready":
        await service.start(identity, "prune")
    if service.task is not None:
        await service.task
    print(json.dumps(service.status()), flush=True)
    await service.close()

asyncio.run(main())
'''


def crash(root, cut):
    completed = subprocess.run(
        [sys.executable, "-c", RUNNER, str(root), cut],
        capture_output=True, text=True, timeout=12,
    )
    assert completed.returncode == 83, (completed.stdout, completed.stderr, cut)


HANDOFF_RUNNER = r'''
import asyncio, os, sys
from context_intelligence_server import retention_inventory as ri
from context_intelligence_server import retention_service as rs
root, cut = sys.argv[1:]

async def main():
    service = await rs.RetentionService.open(root)
    assert service.status()["state"] in rs.TERMINAL
    save, publish = ri.Inventory.save, rs.RetentionService._save_preview
    def staged(self, state):
        save(self, state)
        if state.get("admission") and cut == "before_commit":
            os._exit(83)
    def published(self, *args):
        if cut == "after_commit":
            os._exit(83)
        publish(self, *args)
        if cut == "after_anchor":
            os._exit(83)
    async def admitted(self):
        if cut == "after_publish":
            os._exit(83)
    ri.Inventory.save = staged
    rs.RetentionService._save_preview = published
    rs.RetentionService._preview = admitted
    await service.preview("31d")
    await service.task
    raise AssertionError("crash boundary not reached")
asyncio.run(main())
'''


async def predecessor(root, decision, monkeypatch):
    """A owns real candidates; cancellation retains approved but unrun work."""
    blob = payload(root, "predecessor")
    service = await rs.RetentionService.open(root)
    try:
        identity = await ready(service)
        if decision == "cancelled":
            async def idle(self):
                pass
            with monkeypatch.context() as patch:
                patch.setattr(rs.RetentionService, "_apply_ret2", idle)
                await service.start(identity, "prune")
                await finish(service)
                await service.cancel(identity)
        else:
            await service.start(identity, "prune")
            await finish(service)
        assert service.status()["state"] == decision
        state = durable(root)
        assert state["candidate_count"] == 1
        assert blob.exists() is (decision == "cancelled")
        return state
    finally:
        await service.close()


def handoff_crash(root, cut):
    result = subprocess.run(
        [sys.executable, "-c", HANDOFF_RUNNER, str(root), cut],
        capture_output=True, text=True, timeout=12,
    )
    assert result.returncode == 83, (result.stdout, result.stderr, cut)


@pytest.mark.parametrize("decision", ["completed", "cancelled"])
@pytest.mark.parametrize("cut", ["before_commit", "after_commit", "after_anchor", "after_publish"])
async def test_successor_real_crash_preserves_terminal_and_recovers(
    tmp_path, monkeypatch, decision, cut,
):
    prior = await predecessor(tmp_path, decision, monkeypatch)
    before = (tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes()
    new_blob = payload(tmp_path, "successor")
    handoff_crash(tmp_path, cut)
    staged = durable(tmp_path)
    if cut == "before_commit":
        assert staged == prior  # Reclamation committed, but NOT B's replacement.
    else:
        assert staged["job"]["id"] != prior["job"]["id"]
        assert not staged["job"]["confirmed"]
        if cut != "after_publish":
            receipt = staged["admission"]["predecessor"]
            assert receipt["state"] == decision and receipt["confirmed"]
            assert receipt["id"] == prior["job"]["id"]
            assert receipt["report"]["deleted"] == prior["apply_report"]["deleted"]
            assert len(json.dumps(staged)) < 16_384
        if cut == "after_commit":
            assert (tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes() == before
    service = await rs.RetentionService.open(tmp_path)
    try:
        if cut == "before_commit":
            assert service.status()["state"] == decision and service.task is None
            assert service.status()["report"] == prior["apply_report"]
            await service.preview("31d")
        else:
            assert service.status()["id"] == staged["job"]["id"]
        await finish(service)
        assert service.status()["state"] == "ready"
        assert service.status()["confirmed"] is False
        assert durable(tmp_path)["approval"] is None and "admission" not in durable(tmp_path)
        assert new_blob.exists()
        await service.cancel(service.status()["id"])
        # Another successor on the SAME owner must also work after recovery.
        third = await ready(service)
        assert third != staged["job"]["id"]
        await service.cancel(third)
    finally:
        await service.close()


@pytest.mark.parametrize("decision", ["completed", "cancelled"])
@pytest.mark.parametrize("point", ["before_anchor", "after_anchor"])
async def test_successor_admission_eio_reopen(tmp_path, monkeypatch, decision, point):
    prior = await predecessor(tmp_path, decision, monkeypatch)
    blob = payload(tmp_path, "successor")
    service = await rs.RetentionService.open(tmp_path)
    original = service._save_preview

    def fail(*args):
        if point == "after_anchor":
            original(*args)
        raise OSError(errno.EIO, "disposable admission fault")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(service, "_save_preview", fail)
            with pytest.raises(rs.JobUnavailable, match="admission checkpoint uncertain"):
                await service.preview("31d")
        staged = durable(tmp_path)
        assert staged["admission"]["predecessor"]["state"] == decision
        assert staged["admission"]["predecessor"]["id"] == prior["job"]["id"]
        with pytest.raises(rs.JobUnavailable):
            await service.preview("32d")
        assert durable(tmp_path) == staged
        assert blob.exists()
    finally:
        await service.close()
    reopened = await rs.RetentionService.open(tmp_path)
    try:
        await finish(reopened)
        assert reopened.status()["id"] == staged["job"]["id"]
        assert reopened.status()["state"] == "ready" and not reopened.status()["confirmed"]
        await reopened.cancel(staged["job"]["id"])
        await ready(reopened)
    finally:
        await reopened.close()


@pytest.mark.parametrize("damage", [
    "missing_receipt", "wrong_hash", "wrong_predecessor", "nonterminal_predecessor",
    "wrong_successor", "expanded_inventory", "unsupported_anchor",
])
async def test_successor_handoff_invalid_mismatch_fails_closed(tmp_path, monkeypatch, damage):
    await predecessor(tmp_path, "cancelled", monkeypatch)
    blob = payload(tmp_path, "successor")
    handoff_crash(tmp_path, "after_commit")

    def change(state, db):
        admission = state["admission"]
        if damage == "missing_receipt":
            state.pop("admission")
        elif damage == "wrong_hash":
            admission["previous_anchor_sha256"] = "0" * 64
        elif damage == "wrong_predecessor":
            admission["predecessor"]["id"] = "unrelated"
        elif damage == "nonterminal_predecessor":
            admission["predecessor"]["state"] = "running"
        elif damage == "wrong_successor":
            admission["anchor"]["inventory_generation"] = "unrelated"
        elif damage == "expanded_inventory":
            db.execute("INSERT INTO names VALUES (x'61',x'',1)")
        elif damage == "unsupported_anchor":
            admission["anchor"]["version"] = 99
    mutate(tmp_path, change)
    before = durable(tmp_path)
    anchor = (tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes()
    service = await rs.RetentionService.open(tmp_path, defer_load=True)
    try:
        service.start_recovery()
        await service._recovery_task
        with pytest.raises(rs.JobUnavailable):
            service.status()
        assert service.task is None and blob.exists()
        assert durable(tmp_path) == before
        assert (tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes() == anchor
        assert await AsyncDiskBlobStore(tmp_path).write("live", "key", {"safe": True})
    finally:
        await service.close()


async def test_successor_reclaims_candidates_and_session_markers_in_bounded_units(
    tmp_path, monkeypatch,
):
    for index in range(1025):
        payload(tmp_path, f"blob-{index}")
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        await service.cancel(identity)
        prior = durable(tmp_path)
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            original_markers = db.execute("SELECT count(*) FROM names").fetchone()[0]
        # Completed empty-session markers are independently numerous and must
        # not sneak through one unbounded DELETE during initialize().
        mutate(tmp_path, lambda state, db: db.executemany(
            "INSERT INTO names VALUES (?,x'',1)",
            [(f"empty-{index}".encode(),) for index in range(1025)],
        ))
        original = ri.Inventory.reclaim
        units = []

        def reclaim(self, state):
            assert state["job"] == prior["job"]
            assert state["approval"] is None
            before = [self.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                      for table in ("candidates", "names")]
            more = original(self, state)
            after = [self.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                     for table in ("candidates", "names")]
            removed = sum(b - a for b, a in zip(before, after))
            assert 0 <= removed <= pi.CLEANUP_BATCH
            assert more is (removed > 0)
            units.append(removed)
            return more

        with monkeypatch.context() as patch:
            patch.setattr(ri.Inventory, "reclaim", reclaim)
            admission = asyncio.create_task(service.preview("31d"))
            await until(lambda: bool(units))
            assert not admission.done()
            store = AsyncDiskBlobStore(tmp_path)
            uri = await store.write("foreground", "live", {"unblocked": True})
            assert await store.read(uri) == {"unblocked": True}
            await admission
        assert units.count(pi.CLEANUP_BATCH) == 4 and units[-1] == 0
        assert sum(units) == 2050 + original_markers
        await finish(service)
        assert service.status()["state"] == "ready"
        assert service.status()["report"]["files"] == 1025
    finally:
        await service.close()


async def test_partial_session_cleanup_restarts_with_terminal_decision(tmp_path, monkeypatch):
    for n in range(65):
        payload(tmp_path, f"blob-{n}")
    service = await rs.RetentionService.open(tmp_path)
    original = r.scan_window

    def limited(*args, **kwargs):
        return original(*args, **kwargs, max_candidates=8)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(r, "scan_window", limited)
            identity = (await service.preview("30d"))["id"]
            await until(lambda: service.report.files > 0)
            await service.cancel(identity)
    finally:
        await service.close()
    # Reopen each retirement transaction, as a process replacement would. Stop
    # with partially cleaned discovery names, not merely candidate retirement.
    monkeypatch.setattr(pi, "CLEANUP_BATCH", 2)
    before = durable(tmp_path)
    while True:
        with r.Root(tmp_path) as root, ri.Inventory.open(root) as inventory:
            state = inventory.load(before["job"])
            assert inventory.reclaim(state)
        if durable(tmp_path)["cleaning"] is not None:
            break
    with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
        assert db.execute("SELECT count(*) FROM names WHERE session=x''").fetchone()[0] > 0
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["id"] == identity and service.status()["state"] == "cancelled"
        assert durable(tmp_path)["approval"] is None
        assert await ready(service) != identity
        assert service.status()["report"]["files"] == 65
    finally:
        await service.close()


@pytest.mark.parametrize("cut", [
    "preview_window", "before_seal", "after_seal",
    "before_approval", "after_approval",
    "before_intent", "after_intent", "before_unlink", "after_unlink",
    "before_settlement", "after_settlement",
])
async def test_real_process_crash_boundaries(tmp_path, cut):
    blob = payload(tmp_path)
    crash(tmp_path, cut)
    before = durable(tmp_path)
    identity = before["identity"]["id"]
    service = await rs.RetentionService.open(tmp_path)
    try:
        if service.job["state"] == "previewing":
            await finish(service)
        if not before["job"]["confirmed"]:
            assert blob.exists()
            assert service.status()["state"] == "ready"
            assert durable(tmp_path)["approval"] is None
            await service.start(identity, "prune")
        if service.task is not None:
            await finish(service)
        result = service.status()
        assert result["id"] == identity
        uncertain = cut in {"after_unlink", "before_settlement"}
        assert result["state"] == ("interrupted" if uncertain else "completed"), result
        assert result["report"]["deleted"] == (0 if uncertain else 1)
        assert result["unresolved"] == int(uncertain)
        assert not blob.exists()
        assert durable(tmp_path)["apply_report"] == result["report"]
    finally:
        await service.close()


async def test_repeated_process_lifetimes_accumulate_settlement(tmp_path):
    for n in range(8):
        payload(tmp_path, f"blob-{n}")
    # Each process dies immediately after its first durable settlement. None
    # can complete the job; the eighth restart has no approved work remaining.
    identity = None
    for n in range(8):
        crash(tmp_path, "after_settlement")
        state = durable(tmp_path)
        identity = identity or state["job"]["id"]
        assert state["job"]["id"] == identity
        assert state["apply_report"]["deleted"] == n + 1
        assert state["job"]["resume_count"] == n
    service = await rs.RetentionService.open(tmp_path)
    try:
        await finish(service)
        assert service.status()["id"] == identity
        assert service.status()["state"] == "completed"
        assert service.status()["report"]["deleted"] == 8
        assert service.status()["resume_count"] == 8
        assert service.status()["report"]["logical_bytes"] == 8 * len('{"value":1}')
    finally:
        await service.close()


@pytest.mark.parametrize("cut", ["before_cancellation", "after_cancellation"])
async def test_durable_preview_cancellation_boundary(tmp_path, cut):
    blob = payload(tmp_path)
    crash(tmp_path, cut)
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["state"] == (
            "ready" if cut == "before_cancellation" else "cancelled"
        )
        assert service.task is None
        assert blob.exists() and not service.status()["confirmed"]
    finally:
        await service.close()


async def test_durable_confirmed_cancellation_and_no_resurrection(tmp_path):
    blob = payload(tmp_path)
    crash(tmp_path, "after_intent")
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        cancelled = await service.cancel(service.status()["id"])
        assert cancelled["state"] == "cancelled" and blob.exists()
        assert durable(tmp_path)["job"]["state"] == "cancelled"
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status() == cancelled
        assert service.task is None and blob.exists()
    finally:
        await service.close()


@pytest.mark.parametrize("boundary", ["before", "after"])
async def test_real_process_confirmed_cancellation(tmp_path, boundary):
    blob = payload(tmp_path)
    crash(tmp_path, "after_intent")
    crash(tmp_path, f"{boundary}_confirmed_cancellation")
    before = durable(tmp_path)
    assert before["job"]["confirmed"]
    service = await rs.RetentionService.open(tmp_path)
    try:
        if boundary == "before":
            assert before["job"]["state"] == "running"
            await finish(service)
            assert service.status()["state"] == "completed" and not blob.exists()
        else:
            assert before["job"]["state"] == "cancelled"
            assert service.status()["state"] == "cancelled" and blob.exists()
            assert service.task is None
    finally:
        await service.close()


async def test_cancellation_waits_for_admitted_unlink_then_fences(tmp_path, monkeypatch):
    for index in range(4):
        payload(tmp_path, f"blob-{index}")
    service = await rs.RetentionService.open(tmp_path)
    entered, release = threading.Event(), threading.Event()
    original = os.unlink

    def blocked(name, *args, **kwargs):
        if str(name).endswith(".json") and "dir_fd" in kwargs:
            entered.set()
            assert release.wait(15)
        return original(name, *args, **kwargs)

    try:
        identity = await ready(service)
        with monkeypatch.context() as patch:
            patch.setattr(os, "unlink", blocked)
            await service.start(identity, "prune")
            try:
                await until(entered.is_set)
                cancellation = asyncio.create_task(service.cancel(identity))
                await until(service.cancel_requested.is_set)
                assert not cancellation.done()
                assert durable(tmp_path)["job"]["state"] == "running"
            finally:
                release.set()
            result = await cancellation
            assert result["state"] == "cancelled" and result["report"]["deleted"] == 1
        await finish(service)
        assert len(list(tmp_path.glob("*/blobs/*.json"))) == 3
    finally:
        release.set()
        await service.close()
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status() == result and service.task is None
    finally:
        await service.close()


@pytest.mark.parametrize("gap,allowed", [
    (pi.RECOVERY_NS, True), (pi.RECOVERY_NS + 1, False), (-1, False),
])
async def test_exact_rolling_window(tmp_path, monkeypatch, gap, allowed):
    blob = payload(tmp_path)
    crash(tmp_path, "after_approval")
    previous = durable(tmp_path)
    now = previous["last_active_at"] + gap
    monkeypatch.setattr(rs.time, "time_ns", lambda: now)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        saved = durable(tmp_path)
        assert service.status()["state"] == ("running" if allowed else "interrupted")
        assert saved["last_active_at"] == (now if allowed else previous["last_active_at"])
        assert service.status()["resume_count"] == int(allowed)
        assert blob.exists()
    finally:
        await service.close()


async def test_successive_six_day_recoveries_not_job_age(tmp_path, monkeypatch):
    payload(tmp_path)
    crash(tmp_path, "after_approval")
    state = durable(tmp_path)
    original = state["approval"]
    for count in range(1, 5):
        now = state["last_active_at"] + 144 * 3600 * 10**9
        monkeypatch.setattr(rs.time, "time_ns", lambda: now)
        service = await rs.RetentionService.open(tmp_path, resume=False)
        try:
            state = durable(tmp_path)
            assert state["last_active_at"] == now
            assert state["job"]["resume_count"] == count
            assert state["approval"] == original
        finally:
            await service.close()


@pytest.mark.parametrize("days,expected", [(6, "completed"), (12, "interrupted")])
async def test_missing_generation_does_not_refresh_activity(tmp_path, monkeypatch, days, expected):
    blob = payload(tmp_path)
    crash(tmp_path, "after_approval")
    before = durable(tmp_path)
    anchor = before["last_active_at"]
    monkeypatch.setattr(rs.time, "time_ns", lambda: anchor + 6 * 86400 * 10**9)
    def unavailable(*args):
        raise r.RetentionError("No birth-time generation")
    with monkeypatch.context() as patch:
        patch.setattr(ri, "birth_ns", unavailable)
        reader = await rs.RetentionService.open(tmp_path, defer_load=True)
        try:
            reader.start_recovery()
            await reader._recovery_task
            with pytest.raises(rs.JobUnavailable):
                reader.status()
            assert durable(tmp_path) == before
        finally:
            await reader.close()
    monkeypatch.setattr(rs.time, "time_ns", lambda: anchor + days * 86400 * 10**9)
    service = await rs.RetentionService.open(tmp_path)
    try:
        if service.task is not None:
            await finish(service)
        result = service.status()
        assert result["id"] == before["job"]["id"] and result["state"] == expected
        assert result["resume_count"] == int(days == 6)
        assert durable(tmp_path)["approval"] == before["approval"]
        assert blob.exists() is (days == 12)
    finally:
        await service.close()


@pytest.mark.parametrize("damage", [
    "missing_generation", "volume", "birth", "schema", "protocol", "approval", "superseded",
])
async def test_incompatible_state_preserved_and_maintenance_only(tmp_path, monkeypatch, damage):
    blob = payload(tmp_path)
    crash(tmp_path, "after_approval")
    if damage == "schema":
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            db.execute("PRAGMA user_version=99")
    elif damage == "protocol":
        anchor = tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT
        saved = json.loads(anchor.read_text())
        saved["version"] = 99
        anchor.write_text(json.dumps(saved))
    elif damage == "approval":
        mutate(tmp_path, lambda state, db: state.update(approval=None))
    elif damage == "superseded":
        # An intervening old server's different confirmation must fence v4.
        old = {"version": 1}  # Malformed also blocks; never overwrite it.
        target = tmp_path / r.METADATA / rs.SNAPSHOT
        target.write_text(json.dumps(old))
        target.chmod(0o600)
    if damage in {"volume", "birth"}:
        anchor = tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT
        saved = json.loads(anchor.read_text())
        field = "root_inode" if damage == "volume" else "root_birth_ns"
        saved["storage_identity"][field] += 1
        anchor.write_text(json.dumps(saved))
    if damage == "missing_generation":
        def unavailable(*args):
            raise r.RetentionError("No birth-time generation")
        monkeypatch.setattr(ri, "birth_ns", unavailable)
    before = {p.name: p.read_bytes() for p in (tmp_path / r.METADATA).iterdir()}
    service = await rs.RetentionService.open(
        tmp_path, defer_load=True,
    )
    try:
        service.start_recovery()
        await service._recovery_task
        with pytest.raises(rs.JobUnavailable):
            service.status()
        assert blob.exists()
        after = {p.name: p.read_bytes() for p in (tmp_path / r.METADATA).iterdir()}
        assert before == after
        # Fault is prune-only; an unrelated ordinary write remains functional.
        store = AsyncDiskBlobStore(tmp_path)
        assert await store.write("foreground", "new", {"safe": True})
    finally:
        await service.close()


async def test_legacy_confirmed_job_not_upgraded(tmp_path, monkeypatch):
    blob = payload(tmp_path)
    legacy = await rs.RetentionService.open(tmp_path)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(rs, "NEW_PREVIEW_PROTOCOL", rs.PREVIEW_VERSION)
            identity = await ready(legacy)
        # Freeze immediately after durable v1 approval and before any work.
        async def no_work():
            return
        legacy._apply = no_work
        await legacy.start(identity, "prune")
        await finish(legacy)
    finally:
        await legacy.close()
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["state"] == "interrupted"
        assert service.status()["id"] == identity and blob.exists()
        assert service.task is None
        assert not (tmp_path / r.METADATA / ri.DATABASE).exists()
    finally:
        await service.close()


async def test_enospc_approval_never_authorizes_or_deletes(tmp_path, monkeypatch):
    blob = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        def full(self):
            raise OSError(errno.ENOSPC, "fixture full")
        monkeypatch.setattr(ri.Inventory, "headroom", full)
        with pytest.raises(rs.JobUnavailable):
            await service.start(identity, "prune")
        assert durable(tmp_path)["approval"] is None and blob.exists()
    finally:
        await service.close()


async def test_enospc_settlement_rolls_back_credit_and_preserves_intent(tmp_path, monkeypatch):
    blob = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    original = ri.Inventory.settle

    def fail_after_update(self, state, row, outcome):
        original(self, state, row, outcome)
        if outcome == "deleted":
            raise OSError(errno.ENOSPC, "fixture full at settlement")

    try:
        identity = await ready(service)
        with monkeypatch.context() as patch:
            patch.setattr(ri.Inventory, "settle", fail_after_update)
            await service.start(identity, "prune")
            await finish(service)
            with pytest.raises(rs.JobUnavailable):
                service.status()
        assert durable(tmp_path)["apply_report"]["deleted"] == 0 and not blob.exists()
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            assert db.execute("SELECT status FROM candidates").fetchone()[0] == "intent"
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path)
    try:
        await finish(service)
        result = service.status()
        assert result["state"] == "interrupted" and result["unresolved"] == 1
        assert result["report"]["logical_bytes"] == result["report"]["deleted"] == 0
    finally:
        await service.close()


@pytest.mark.parametrize("decision", ["cancelled", "failed"])
@pytest.mark.parametrize("reopen", [False, True])
async def test_mid_session_terminal_preview_allows_successor(tmp_path, monkeypatch, decision, reopen):
    for n in range(65):
        payload(tmp_path, f"blob-{n}")
    service = await rs.RetentionService.open(tmp_path)
    original = r.scan_window

    def limited(*args, **kwargs):
        return original(*args, **kwargs, max_candidates=8)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(r, "scan_window", limited)
            identity = (await service.preview("30d"))["id"]
            await until(lambda: service.report.files > 0)
            assert service._cursor.session is not None and not service._cursor.done
            if decision == "cancelled":
                await service.cancel(identity)
            else:
                service._scan_deadline = 0
            await finish(service)
        assert service.status()["state"] == decision
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            assert db.execute("SELECT 1 FROM names WHERE name=x'' AND done=0").fetchone()
        if reopen:
            await service.close()
            service = await rs.RetentionService.open(tmp_path)
        successor = await ready(service)
        assert successor != identity
        assert service.status()["report"]["files"] == 65
        assert durable(tmp_path)["approval"] is None
    finally:
        await service.close()


@pytest.mark.parametrize("cut", [
    "preview_window", "after_seal", "after_approval", "before_unlink", "completed", "cancelled",
])
async def test_remount_device_change_keeps_authority_and_candidate_generations(
    tmp_path, monkeypatch, cut,
):
    if cut in {"completed", "cancelled"}:
        await predecessor(tmp_path, cut, monkeypatch)
    else:
        blob = payload(tmp_path)
        replacement = payload(tmp_path, "replacement")
        crash(tmp_path, cut)
    before = durable(tmp_path)
    # A real restart has discarded descriptors/cookies. Simulate only the
    # mount-local device renumbering in root observations and payload stats.
    volume, fingerprint = ri.volume_identity, r.fingerprint

    def remounted(root):
        return {**volume(root), "root_device": volume(root)["root_device"] + 1}

    def remounted_file(st):
        fp = fingerprint(st)
        return (fp[0] + 1, *fp[1:])

    monkeypatch.setattr(ri, "volume_identity", remounted)
    monkeypatch.setattr(r, "fingerprint", remounted_file)
    if cut not in {"completed", "cancelled", "preview_window"}:
        replacement.unlink()
        replacement = payload(tmp_path, "replacement")
    service = await rs.RetentionService.open(tmp_path)
    try:
        if service.task is not None:
            await finish(service)
        result = service.status()
        assert result["id"] == before["job"]["id"]
        assert durable(tmp_path)["approval"] == before["approval"]
        if cut in {"completed", "cancelled"}:
            assert result["state"] == cut and service.task is None
            assert await ready(service) != result["id"]
        elif not before["job"]["confirmed"]:
            assert result["state"] == "ready" and blob.exists()
            await service.start(result["id"], "prune")
            await finish(service)
            assert service.status()["report"]["deleted"] == (2 if cut == "preview_window" else 1)
            assert service.status()["report"]["changed"] == int(cut == "after_seal")
        else:
            assert result["state"] == "completed", result
            assert result["report"]["deleted"] == 1 and result["report"]["changed"] == 1
            assert not blob.exists() and replacement.exists()
    finally:
        await service.close()


@pytest.mark.parametrize("independent_moves", [False, True])
async def test_repeated_remount_capture_preserves_device_provenance(
    tmp_path, monkeypatch, independent_moves,
):
    blobs = [payload(tmp_path, str(n)) for n in range(3)]
    volume, fingerprint, scan = ri.volume_identity, r.fingerprint, r.scan_window
    mount = 0
    independent_inode = None

    def remounted(root):
        observed = volume(root)
        return {**observed, "root_device": observed["root_device"] + mount}

    def observed_file(st):
        fp = fingerprint(st)
        # On B the independent device has A's former device number. On C it
        # either stays independent or collides with the current root number.
        offset = mount
        if st.st_ino == independent_inode:
            offset = mount if independent_moves and mount == 2 else 0
        return (fp[0] + offset, *fp[1:])

    async def paused():
        pass

    monkeypatch.setattr(ri, "volume_identity", remounted)
    monkeypatch.setattr(r, "fingerprint", observed_file)
    service = await rs.RetentionService.open(tmp_path)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(service, "_preview", paused)
            identity = (await service.preview("30d"))["id"]
            await finish(service)
            patch.setattr(r, "scan_window", lambda *a, **k: scan(*a, **k, max_candidates=1))
            await service._work(service._inventory_window, exclusive=True)
        assert durable(tmp_path)["candidate_count"] == 1
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            captured = os.fsdecode(db.execute("SELECT uri FROM candidates").fetchone()[0])
        independent = next(blob for blob in blobs if r.exact_address(captured).filename != blob.name)
        independent_inode = independent.stat().st_ino
    finally:
        await service.close()
    mount = 1
    service = await rs.RetentionService.open(tmp_path)
    try:
        await finish(service)
        assert service.status()["state"] == "ready"
        assert durable(tmp_path)["candidate_count"] == 3
        assert durable(tmp_path)["approval"] is None
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            for uri, raw in db.execute("SELECT uri,fp FROM candidates"):
                saved = json.loads(raw)
                if r.exact_address(os.fsdecode(uri)).filename == independent.name:
                    assert saved[0] == independent.stat().st_dev and saved[5] == "device"
                else:
                    assert saved[0] == 0 and saved[5] == "root"
        with monkeypatch.context() as patch:
            patch.setattr(service, "_apply_ret2", paused)
            await service.start(identity, "prune")
            await finish(service)
        approval = durable(tmp_path)["approval"]
        assert all(blob.exists() for blob in blobs)
    finally:
        await service.close()
    mount = 2
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["id"] == identity
        await finish(service)
        result = service.status()
        assert result["state"] == "completed", result
        assert result["report"]["deleted"] == 3 - int(independent_moves)
        assert result["report"]["changed"] == int(independent_moves)
        assert [blob.exists() for blob in blobs] == [
            bool(independent_moves and blob == independent) for blob in blobs
        ]
        assert durable(tmp_path)["approval"] == approval
    finally:
        await service.close()


async def test_legacy_candidate_fingerprint_survives_remount(tmp_path, monkeypatch):
    blob = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
    finally:
        await service.close()
    # Model persisted five-number rows from before provenance tagging.
    with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
        uri, raw = db.execute("SELECT uri,fp FROM candidates").fetchone()
        fp = json.loads(raw)[:5]
        fp[0] = durable(tmp_path)["storage_identity"]["root_device"]
        db.execute("DROP TRIGGER immutable_candidate")
        db.execute("UPDATE candidates SET fp=? WHERE uri=?", (json.dumps(fp), uri))
    volume, fingerprint = ri.volume_identity, r.fingerprint

    def remounted(root):
        observed = volume(root)
        return {**observed, "root_device": observed["root_device"] + 1}

    def remounted_file(st):
        fp = fingerprint(st)
        return (fp[0] + 1, *fp[1:])

    monkeypatch.setattr(ri, "volume_identity", remounted)
    monkeypatch.setattr(r, "fingerprint", remounted_file)
    service = await rs.RetentionService.open(tmp_path)
    try:
        await service.start(identity, "prune")
        await finish(service)
        assert service.status()["state"] == "completed"
        assert service.status()["report"]["deleted"] == 1 and not blob.exists()
    finally:
        await service.close()


@pytest.mark.parametrize("stage", ["reopen", "stat", "birth"])
@pytest.mark.parametrize("error", [errno.EACCES, errno.ENOENT, errno.EAGAIN])
async def test_candidate_capture_access_failure_has_exact_durable_counters(
    tmp_path, monkeypatch, stage, error,
):
    bad = payload(tmp_path, "bad", session="bad")
    healthy = [payload(tmp_path, str(n), session="healthy") for n in range(2)]
    add, opening, stating, birth = ri.Inventory.add, os.open, os.stat, ri.birth_ns
    capturing = False
    injected = 0

    def fail():
        nonlocal injected
        if not injected:
            injected += 1
            if error == errno.ENOENT:
                bad.unlink()
            raise OSError(error, "fixture candidate access")

    def adding(self, item, *args, **kwargs):
        nonlocal capturing
        capturing = item.uri == r.address_from_filename("bad", bad.name).uri
        try:
            return add(self, item, *args, **kwargs)
        finally:
            capturing = False

    def opened(name, *args, **kwargs):
        if capturing and stage == "reopen" and name == "bad":
            fail()
        return opening(name, *args, **kwargs)

    def stated(name, *args, **kwargs):
        if capturing and stage == "stat" and name == bad.name:
            fail()
        return stating(name, *args, **kwargs)

    def born(fd, name=""):
        if capturing and stage == "birth" and name == bad.name:
            fail()
        return birth(fd, name)

    monkeypatch.setattr(ri.Inventory, "add", adding)
    monkeypatch.setattr(os, "open", opened)
    monkeypatch.setattr(os, "stat", stated)
    monkeypatch.setattr(ri, "birth_ns", born)
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        state = durable(tmp_path)
        report = service.status()["report"]
        count = 3 if error == errno.EAGAIN else 2
        assert injected == 1
        assert state["candidate_count"] == report["files"] == count
        assert state["candidate_bytes"] == report["logical_bytes"] == sum(
            blob.stat().st_size for blob in healthy + ([bad] if count == 3 else [])
        )
        assert state["candidate_allocated"] == report["allocated_bytes"]
        assert report["errors"] == int(error == errno.EACCES)
        # Discovery also counts the RET-2 owner lock as a non-session entry.
        assert report["skipped"] == 1 + int(error == errno.ENOENT)
        assert count == 3 or r.address_from_filename("bad", bad.name).uri not in report["samples"]
        assert state["report"] == report and state["approval"] is None
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["id"] == identity and service.status()["report"] == report
        await service.start(identity, "prune")
        await finish(service)
        assert service.status()["report"]["deleted"] == count
        assert bad.exists() is (error == errno.EACCES)
        assert all(not blob.exists() for blob in healthy)
    finally:
        await service.close()


@pytest.mark.parametrize("failure", ["unsupported_birth", "root_guard", "inventory"])
async def test_candidate_capture_does_not_count_guard_failures(tmp_path, monkeypatch, failure):
    blob = payload(tmp_path)
    add, birth, check = ri.Inventory.add, ri.birth_ns, r.Root.check
    capturing = False

    def adding(self, item, *args, **kwargs):
        nonlocal capturing
        capturing = True
        try:
            if failure == "inventory":
                raise sqlite3.OperationalError("fixture inventory write failure")
            return add(self, item, *args, **kwargs)
        finally:
            capturing = False

    def born(fd, name=""):
        if capturing and name and failure == "unsupported_birth":
            raise r.RetentionError("Storage does not supply a birth-time generation")
        return birth(fd, name)

    def checked(self):
        if capturing and failure == "root_guard":
            raise PermissionError(errno.EACCES, "fixture root guard")
        return check(self)

    monkeypatch.setattr(ri.Inventory, "add", adding)
    monkeypatch.setattr(ri, "birth_ns", born)
    monkeypatch.setattr(r.Root, "check", checked)
    service = await rs.RetentionService.open(tmp_path)
    try:
        await service.preview("30d")
        await finish(service)
        assert service.status()["state"] == "failed"
        assert durable(tmp_path)["candidate_count"] == 0
        assert durable(tmp_path)["approval"] is None and blob.exists()
    finally:
        await service.close()


async def test_live_device_change_still_fences_mutation(tmp_path, monkeypatch):
    blob = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        before = durable(tmp_path)
        original = ri.volume_identity

        def changed(root):
            observed = original(root)
            return {**observed, "root_device": observed["root_device"] + 1}

        monkeypatch.setattr(ri, "volume_identity", changed)
        with pytest.raises(rs.JobUnavailable):
            await service.start(identity, "prune")
        assert durable(tmp_path) == before and blob.exists()
    finally:
        await service.close()


@pytest.mark.parametrize("decision", ["completed", "cancelled"])
async def test_terminal_history_does_not_pin_root_generation(tmp_path, monkeypatch, decision):
    await predecessor(tmp_path, decision, monkeypatch)
    previous = durable(tmp_path)
    original = ri.volume_identity

    def changed(root):
        observed = original(root)
        return {**observed, "root_inode": observed["root_inode"] + 1,
                "root_birth_ns": observed["root_birth_ns"] + 1}

    monkeypatch.setattr(ri, "volume_identity", changed)
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["state"] == decision and service.task is None
        assert durable(tmp_path) == previous
        assert await ready(service) != previous["job"]["id"]
        assert durable(tmp_path)["approval"] is None
    finally:
        await service.close()


@pytest.mark.parametrize("confirmed", [False, True])
async def test_cancel_ack_waits_for_worker_and_allows_immediate_successor(
    tmp_path, monkeypatch, confirmed,
):
    payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    unwinding, release = asyncio.Event(), asyncio.Event()
    original = service._apply_ret2 if confirmed else service._preview

    async def worker():
        if confirmed:
            await until(service.cancel_requested.is_set)
        await original()
        unwinding.set()
        await release.wait()

    try:
        if confirmed:
            identity = await ready(service)
            with monkeypatch.context() as patch:
                patch.setattr(service, "_apply_ret2", worker)
                await service.start(identity, "prune")
        else:
            with monkeypatch.context() as patch:
                patch.setattr(service, "_preview", worker)
                identity = (await service.preview("30d"))["id"]
        cancellation = asyncio.create_task(service.cancel(identity))
        try:
            await until(unwinding.is_set)
            await until(lambda: service.job["state"] == "cancelled")
            assert durable(tmp_path)["job"]["state"] == "cancelled"
            assert not cancellation.done(), "cancel acknowledged a still-owned worker"
        finally:
            release.set()
            await cancellation
        assert service.task.done()
        assert await ready(service) != identity
    finally:
        release.set()
        await service.close()


@pytest.mark.parametrize("replacement", [False, True])
async def test_tombstone_orphan_requires_fresh_approval_and_preserves_replacement(
    tmp_path, replacement,
):
    blob = payload(tmp_path)
    crash(tmp_path, "before_unlink")  # Real durable tombstone, original file still present.
    original = durable(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await service.cancel(original["job"]["id"])
    finally:
        await service.close()
    if replacement:
        blob.unlink()
        blob = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    try:
        assert service.status()["state"] == "cancelled" and blob.exists()
        identity = await ready(service)
        assert identity != original["job"]["id"] and blob.exists()
        assert durable(tmp_path)["approval"] is None
        assert service.status()["report"]["files"] == 1
        await service.start(identity, "prune")
        await finish(service)
        result = service.status()
        assert result["state"] == "completed", result
        assert result["report"]["deleted"] == int(not replacement)
        assert blob.exists() is replacement
        assert durable(tmp_path)["approval"]["id"] == identity
    finally:
        await service.close()


async def test_deletion_yields_to_real_foreground_io(tmp_path):
    for n in range(96):
        payload(tmp_path, f"blob-{n}")
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        await service.start(identity, "prune")
        await until(lambda: service.report.deleted > 0)
        store = AsyncDiskBlobStore(tmp_path)
        progress = []
        async def lane(n):
            for i in range(12):
                uri = await asyncio.wait_for(store.write(f"live-{n}", str(i), {"i": i}), 3)
                progress.append(service.report.deleted)
                assert await asyncio.wait_for(store.read(uri), 3) == {"i": i}
        # Per-operation bounds test foreground responsiveness. Total maintenance
        # throughput depends on fsync latency and is not a foreground deadline.
        await asyncio.gather(*(lane(n) for n in range(4)))
        assert any(0 < deleted < 96 for deleted in progress)
        await finish(service)
        assert service.status()["state"] == "completed"
        assert service.status()["report"]["deleted"] == 96
        assert len(list(tmp_path.glob("live-*/blobs/*.json"))) == 48
    finally:
        await service.close()


async def test_replacement_of_pending_intent_is_preserved(tmp_path):
    old = payload(tmp_path)
    crash(tmp_path, "after_intent")
    old.unlink()
    replacement = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    try:
        await finish(service)
        result = service.status()
        assert result["state"] == "completed"
        assert result["report"]["changed"] == 1
        assert result["report"]["deleted"] == 0 and replacement.exists()
    finally:
        await service.close()


async def test_ready_expiry_is_only_initial_approval(tmp_path, monkeypatch):
    blob = payload(tmp_path)
    service = await rs.RetentionService.open(tmp_path)
    try:
        identity = await ready(service)
        expires = service.job["expires_ns"]
        with monkeypatch.context() as patch:
            patch.setattr(rs.time, "time_ns", lambda: expires)
            with pytest.raises(rs.JobConflict):
                await service.start(identity, "prune")
        assert durable(tmp_path)["approval"] is None and blob.exists()
    finally:
        await service.close()
    # A confirmed job recovers after READY expiry without renewed approval.
    root = tmp_path / "confirmed"
    blob = payload(root)
    crash(root, "after_approval")
    previous = durable(root)
    monkeypatch.setattr(rs.time, "time_ns", lambda: previous["job"]["expires_ns"] + 1)
    service = await rs.RetentionService.open(root)
    try:
        await finish(service)
        assert service.status()["state"] == "completed" and not blob.exists()
        assert durable(root)["approval"] == previous["approval"]
    finally:
        await service.close()


async def test_second_process_cannot_own_v4_maintenance(tmp_path):
    service = await rs.RetentionService.open(tmp_path)
    try:
        await ready(service)
        # Different process: the in-process canonical-root coordinator is not
        # sufficient ownership evidence during a replica replacement.
        result = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", RUNNER, str(tmp_path), "none"],
            capture_output=True, text=True, timeout=12,
        )
        assert result.returncode != 0
        assert durable(tmp_path)["job"]["state"] == "ready"
        assert await AsyncDiskBlobStore(tmp_path).write("live", "key", {"safe": True})
    finally:
        await service.close()


@pytest.mark.raw_identity_factory
async def test_app_default_defers_generation_checks_to_maintenance(tmp_path, monkeypatch):
    from tests import test_retention_foreground as fg

    root = tmp_path / "blobs"
    blob = payload(root)
    calls = []

    def unavailable(*args):
        calls.append(threading.get_ident())
        raise r.RetentionError("No birth-time generation")

    monkeypatch.setattr(ri, "birth_ns", unavailable)
    async with fg.serving(root, tmp_path / "state", monkeypatch) as trial:
        client, service, registry, _ = trial
        await service._recovery_task
        assert not calls and service.job is None
        with pytest.raises(rs.JobUnavailable, match="generation unavailable"):
            await service.preview("30d")
        assert calls and all(thread != threading.get_ident() for thread in calls)
        assert service.job is None and blob.exists()
        assert not (root / r.METADATA / ri.DATABASE).exists()
        await fg.foreground(client, registry, clients=1, rounds=1)


@pytest.mark.raw_identity_factory
@pytest.mark.parametrize("damage", ["missing_generation", "changed_generation", "unsafe_owner"])
async def test_app_default_unsafe_recovery_does_not_break_startup(
    tmp_path, monkeypatch, damage,
):
    from tests import test_retention_foreground as fg

    root = tmp_path / "blobs"
    blob = payload(root)
    crash(root, "after_approval")
    before = durable(root)
    if damage == "unsafe_owner":
        (root / ri.OWNER).unlink()
        (root / ri.OWNER).symlink_to(blob)
    else:
        original = ri.birth_ns

        def changed(fd, name=""):
            if damage == "missing_generation":
                raise r.RetentionError("No birth-time generation")
            return original(fd, name) + 1

        monkeypatch.setattr(ri, "birth_ns", changed)
    async with fg.serving(root, tmp_path / "state", monkeypatch) as trial:
        client, service, registry, _ = trial
        await service._recovery_task
        with pytest.raises(rs.JobUnavailable):
            service.status()
        assert (await client.get(
            f"/admin/blobs/prune/{before['job']['id']}", headers=fg.ADMIN_HEADERS,
        )).status_code == 503
        assert service.task is None and blob.exists()
        assert durable(root) == before
        await fg.foreground(client, registry, clients=1, rounds=1)


@pytest.mark.raw_identity_factory
async def test_app_default_resumes_same_approved_job(tmp_path, monkeypatch):
    from tests import test_retention_foreground as fg

    root = tmp_path / "blobs"
    blob = payload(root)
    crash(root, "after_approval")
    before = durable(root)
    async with fg.serving(root, tmp_path / "state", monkeypatch) as trial:
        client, service, _, _ = trial
        await service._recovery_task
        await finish(service)
        result = await client.get(
            f"/admin/blobs/prune/{before['job']['id']}", headers=fg.ADMIN_HEADERS,
        )
        assert result.status_code == 200
        current = result.json()
        assert current["id"] == before["job"]["id"]
        assert current["cutoff_ns"] == before["job"]["cutoff_ns"]
        assert current["inventory_generation"] == before["generation"]
        assert current["state"] == "completed" and current["resume_count"] == 1
        assert durable(root)["approval"] == before["approval"]
        assert not blob.exists()


@pytest.mark.raw_identity_factory
async def test_blocked_ret2_read_does_not_gate_foreground(tmp_path, monkeypatch):
    from tests import test_retention_foreground as fg

    root = tmp_path / "blobs"
    payload(root)
    crash(root, "after_approval")
    entered, release = threading.Event(), threading.Event()
    original = rs.RetentionService._read_snapshot

    def blocked(ledger, name, limit):
        body = original(ledger, name, limit)
        if name == rs.PREVIEW_SNAPSHOT:
            entered.set()
            assert release.wait(15)
        return body

    with monkeypatch.context() as patch:
        patch.setattr(rs.RetentionService, "_read_snapshot", staticmethod(blocked))
        async with fg.serving(root, tmp_path / "state", monkeypatch) as trial:
            client, service, registry, _ = trial
            try:
                await until(entered.is_set)
                assert (await client.get(
                    f"/admin/blobs/prune/{durable(root)['job']['id']}",
                    headers=fg.ADMIN_HEADERS,
                )).status_code == 503
                await fg.foreground(client, registry)
                assert not release.is_set() and not service._recovery_task.done()
            finally:
                release.set()
            await service._recovery_task
            await finish(service)
            assert service.status()["state"] == "completed"


@pytest.mark.raw_identity_factory
async def test_active_ret2_recovery_foreground_comparison(tmp_path, monkeypatch, record_property):
    from tests import test_retention_foreground as fg

    measurements = []
    for repeat in range(fg.PAIRS):
        pair = {}
        for recovering in ((False, True) if repeat % 2 == 0 else (True, False)):
            name = "recovery" if recovering else "baseline"
            root = tmp_path / f"{repeat}-{name}" / "blobs"
            await asyncio.to_thread(fg.tree, root, 320)
            if recovering:
                await asyncio.to_thread(crash, root, "after_approval")
            committed = []
            original = rs.RetentionService._ret2_batch

            def batch(self):
                value = original(self)
                committed.append((threading.get_ident(), self.report.deleted))
                return value

            with monkeypatch.context() as patch:
                patch.setattr(rs.RetentionService, "_ret2_batch", batch)
                async with fg.serving(
                    root, root.parent / "state", monkeypatch,
                ) as trial:
                    client, service, registry, startup_ms = trial
                    await service._recovery_task
                    if recovering:
                        await until(lambda: bool(committed))
                    before = service.report.deleted if recovering else 0
                    result = await fg.foreground(client, registry, rounds=12)
                    result["startup_ms"] = startup_ms
                    if recovering:
                        public = service.status()
                        assert public["resume_count"] == 1 and public["confirmed"]
                        assert service.report.deleted > before
                        assert service.task is not None and not service.task.done()
                        assert len({thread for thread, _ in committed}) == 1
                        result["settled_during_load"] = service.report.deleted - before
                    else:
                        assert not committed and service.task is None
                    pair[name] = result
            if recovering:
                assert durable(root)["apply_report"]["deleted"] >= public["report"]["deleted"]
        measurements.append(pair)
        print("RET2_LOAD " + json.dumps({"pair": repeat, **pair}, sort_keys=True))
    record_property("ret2_load_measurements", json.dumps(measurements, sort_keys=True))
    print("RET2_LOAD_PAIRED " + json.dumps(fg.paired_comparison(measurements), sort_keys=True))