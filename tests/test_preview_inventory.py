"""Inventory-backed preview recovery on disposable SQLite/filesystem volumes."""

from __future__ import annotations

import asyncio
import copy
import errno
import hashlib
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import asdict
from itertools import pairwise
from types import SimpleNamespace

import pytest

from context_intelligence_server import blob_retention as r
from context_intelligence_server import preview_inventory as pi
from context_intelligence_server import retention_inventory as ri
from context_intelligence_server import retention_service as rs
from context_intelligence_server.blob_keys import MAX_KEY_BYTES
from context_intelligence_server.utils import fold_name

DAY = 86400 * 10**9


@pytest.fixture(autouse=True)
def legacy_preview_protocol(monkeypatch, request):
    """Keep exercising state written by the previously shipped v3 server."""
    if "default_preview_protocol" not in request.fixturenames:
        monkeypatch.setattr(rs, "NEW_PREVIEW_PROTOCOL", rs.PREVIEW_VERSION)


@pytest.fixture
def default_preview_protocol():
    """Exercise the real new-job default, not the legacy autouse override."""
    assert rs.NEW_PREVIEW_PROTOCOL == ri.PROTOCOL


@pytest.fixture
def ordered_entries(monkeypatch):
    @contextmanager
    def ordered(fd, cookie):
        names = sorted(os.listdir(fd))
        yield iter((name, i + 1) for i, name in enumerate(names) if i >= cookie)

    monkeypatch.setattr(r, "_directory_entries", ordered)
    return ordered


def tree(root, sessions=1, files=83):
    result = {}
    old = time.time_ns() - 90 * DAY
    for session in range(sessions):
        directory = root / f"s{session:03}" / "blobs"
        directory.mkdir(parents=True)
        for number in range(files):
            path = directory / f"f{number:03}.json"
            path.write_bytes(b'{"value":1}')
            os.utime(path, ns=(old, old))
            result[path] = path.read_bytes()
    return result


async def seed(root):
    service = await rs.RetentionService.open(root)

    async def parked():
        pass

    # Admit a real durable preview without allowing its worker to start scanning.
    service._preview = parked
    try:
        job = await service.preview("30d")
        assert service.task is not None
        await service.task
        return job
    finally:
        await service.close()


def state(root):
    with sqlite3.connect(root / r.METADATA / pi.DATABASE) as db:
        return json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])


def snapshot(root):
    return json.loads((root / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes())


def frozen(job):
    return pi.Inventory.identity(job)


async def complete(service):
    service.resume_preview()
    await asyncio.wait_for(service.task, timeout=10)
    assert service.status()["state"] == "ready", service.status()


@pytest.mark.usefixtures("default_preview_protocol")
@pytest.mark.parametrize("error", [errno.EACCES, errno.EIO])
@pytest.mark.parametrize(
    "location,expected_files",
    [("session_open", 6), ("file_stat", 8), ("session_iter", 7)],
)
async def test_default_preview_counts_access_errors_and_continues_after_restart(
    tmp_path, monkeypatch, ordered_entries, location, expected_files, error
):
    original = tree(tmp_path, sessions=3, files=3)
    bad_session = r._identity((tmp_path / "s001").stat())
    bad_blobs = r._identity((tmp_path / "s001" / "blobs").stat())
    open_file, entry_stat = os.open, r._root_entry_stat
    failures = []

    def fail():
        failures.append(location)
        raise OSError(error, "private fixture access failure")

    def denied_open(name, flags, mode=0o777, *, dir_fd=None):
        if (
            location == "session_open" and name == "blobs"
            and dir_fd is not None and r._identity(os.fstat(dir_fd)) == bad_session
        ):
            fail()
        return open_file(name, flags, mode, dir_fd=dir_fd)

    def denied_stat(fd, name, *, preview):
        identity = r._identity(os.fstat(fd))
        if location == "file_stat" and identity == bad_blobs and name == "f001.json":
            fail()
        return entry_stat(fd, name, preview=preview)

    @contextmanager
    def denied_entries(fd, cookie):
        if location == "session_iter" and r._identity(os.fstat(fd)) == bad_blobs:
            def entries():
                yield "f000.json", 1
                fail()

            yield entries()
        else:
            with ordered_entries(fd, cookie) as entries:
                yield entries

    admitted = await seed(tmp_path)
    assert admitted["protocol_version"] == ri.PROTOCOL
    monkeypatch.setattr(os, "open", denied_open)
    monkeypatch.setattr(r, "_root_entry_stat", denied_stat)
    monkeypatch.setattr(r, "_directory_entries", denied_entries)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        for _ in range(12):
            await service._work(service._inventory_window, exclusive=True)
            if service.status()["report"]["errors"]:
                break
        partial = service.status()
        assert partial["state"] == "previewing" and not service._cursor.done
        assert partial["report"]["errors"] == 1 and failures == [location]
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        assert service.status()["report"] == partial["report"]
        await complete(service)
        final = service.status()
        assert failures == [location]
        assert final["report"]["errors"] == 1
        assert final["report"]["files"] == expected_files
        assert final["report"]["logical_bytes"] == expected_files * len(next(iter(original.values())))
        assert final["report"]["deleted"] == 0 and not final["confirmed"]
        with sqlite3.connect(tmp_path / r.METADATA / ri.DATABASE) as db:
            saved = json.loads(db.execute("SELECT body FROM state").fetchone()[0])
            assert saved["sealed"] and saved["candidate_count"] == expected_files
            assert db.execute("SELECT count(*) FROM candidates").fetchone()[0] == expected_files
            assert db.execute("SELECT count(*) FROM names WHERE done=0").fetchone()[0] == 0
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        assert service.status()["report"] == final["report"]
        assert failures == [location]  # Completed/error markers are not recounted.
        assert all(path.read_bytes() == body for path, body in original.items())
    finally:
        await service.close()


@pytest.mark.usefixtures("default_preview_protocol")
@pytest.mark.parametrize("method", ["contains", "mark", "finish", "session_mark"])
@pytest.mark.parametrize("error", [errno.EACCES, errno.ENOSPC, errno.ENOENT])
async def test_default_scan_inventory_errors_rollback_not_counted(
    tmp_path, monkeypatch, ordered_entries, method, error
):
    tree(tmp_path, files=3)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    operation_name = "mark" if method == "session_mark" else method
    operation = getattr(pi.Inventory, operation_name)
    calls = []

    def failed(self, *args, **kwargs):
        result = operation(self, *args, **kwargs)
        # Fail inside the session, where a broad per-session catch would hide it.
        if method in ("finish", "session_mark") or len(args) > 1:
            calls.append(method)
            raise OSError(error, "private inventory failure")
        return result

    try:
        before, cursor = service.status(), asdict(service._cursor)
        path = tmp_path / r.METADATA / ri.DATABASE
        disk_before = path.read_bytes()
        with monkeypatch.context() as patch:
            patch.setattr(pi.Inventory, operation_name, failed)
            with pytest.raises(OSError) as exc:
                await service._work(service._inventory_window, exclusive=True)
            assert exc.value.errno == error
        assert calls == [method]
        assert service.status() == before and asdict(service._cursor) == cursor
        assert path.read_bytes() == disk_before
        await complete(service)
        assert service.status()["report"]["files"] == 3
        assert service.status()["report"]["errors"] == 0
    finally:
        await service.close()


@pytest.mark.usefixtures("default_preview_protocol")
async def test_default_scan_session_eagain_retries_after_rollback(
    tmp_path, monkeypatch, ordered_entries
):
    tree(tmp_path, files=3)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    blobs = r._identity((tmp_path / "s000" / "blobs").stat())
    attempts = []

    @contextmanager
    def transient(fd, cookie):
        if r._identity(os.fstat(fd)) == blobs:
            attempts.append(cookie)

            def entries():
                yield "f000.json", 1
                if len(attempts) < pi.ATTEMPTS:
                    raise BlockingIOError(errno.EAGAIN, "private enumeration failure")
                yield "f001.json", 2
                yield "f002.json", 3

            yield entries()
        else:
            with ordered_entries(fd, cookie) as entries:
                yield entries

    try:
        with monkeypatch.context() as patch:
            patch.setattr(r, "_directory_entries", transient)
            await service._work(service._inventory_window, exclusive=True)
        assert attempts == [0] * pi.ATTEMPTS
        assert service.status()["windows"] == 1
        await complete(service)
        assert service.status()["report"]["files"] == 3
        assert service.status()["report"]["errors"] == 0
    finally:
        await service.close()


@pytest.mark.usefixtures("default_preview_protocol")
@pytest.mark.parametrize("error", [errno.EACCES, None])
async def test_default_scan_root_guard_failure_is_not_session_error(
    tmp_path, monkeypatch, ordered_entries, error
):
    tree(tmp_path, files=3)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    check = r.Root.check
    failures = []

    def unsafe(root):
        # Fail only at the root guard inside the scan's Root.blobs(), not at
        # inventory open/load, proving the session catch cannot hide it.
        if sys._getframe(1).f_code.co_name == "blobs":
            failures.append(True)
            if error is not None:
                raise OSError(error, "private root validation failure")
            raise r.RetentionError("Blob root changed during operation")
        return check(root)

    try:
        before = service.status()
        with monkeypatch.context() as patch:
            patch.setattr(r.Root, "check", unsafe)
            with pytest.raises(OSError if error is not None else r.RetentionError):
                await service._work(service._inventory_window, exclusive=True)
        assert failures == [True]
        assert service.status() == before
    finally:
        await service.close()


@pytest.mark.usefixtures("default_preview_protocol")
async def test_default_preview_never_follows_session_blobs_or_file_symlinks(
    tmp_path, ordered_entries
):
    root, outside = tmp_path / "root", tmp_path / "outside"
    original = tree(root, sessions=2, files=3)
    target = tree(outside, files=1)
    (root / "session-link").symlink_to(outside / "s000", target_is_directory=True)
    (root / "blobs-link").mkdir()
    (root / "blobs-link" / "blobs").symlink_to(
        outside / "s000" / "blobs", target_is_directory=True,
    )
    (root / "s000" / "blobs" / "linked.json").symlink_to(next(iter(target)))
    service = await rs.RetentionService.open(root)
    try:
        await service.preview("30d")
        await asyncio.wait_for(service.task, 10)
        assert service.status()["state"] == "ready", service.status()
        assert service.status()["report"]["files"] == 6
        assert service.status()["report"]["skipped"] >= 3
        assert service.status()["report"]["errors"] == 0
        assert all(path.read_bytes() == body for path, body in {**original, **target}.items())
    finally:
        await service.close()


@pytest.mark.parametrize("sessions,files", [(1, 83), (17, 5)])
async def test_short_reordered_replicas_accumulate_exactly_once(
    tmp_path, monkeypatch, sessions, files
):
    original = tree(tmp_path, sessions, files)
    admitted = await seed(tmp_path)
    scan = r.scan_window
    monkeypatch.setattr(r, "PREVIEW_SESSION_LIMIT", 1)
    lifetime = [0]
    first = {}

    @contextmanager
    def reordered(fd, cookie):
        # Real names, deliberately different fake cookies on every replacement.
        # Rotation supplies the fair unseen-name discovery assumed by the model.
        names = sorted(os.listdir(fd))
        shift = (lifetime[0] * 3) % len(names) if names else 0
        names = names[shift:] + names[:shift]
        first.setdefault((lifetime[0], os.fstat(fd).st_ino), cookie)
        yield iter((name, index + 1) for index, name in enumerate(names) if index >= cookie)

    def bounded(*args, **kwargs):
        return scan(
            *args, **kwargs, max_entries=12, max_candidates=3, budget_ns=10**10
        )

    monkeypatch.setattr(r, "_directory_entries", reordered)
    monkeypatch.setattr(r, "scan_window", bounded)
    counts = []
    for number in range(180):
        lifetime[0] = number
        service = await rs.RetentionService.open(tmp_path, resume=False)
        try:
            assert frozen(service.status()) == frozen(admitted)
            assert service._cursor.root_cookie == service._cursor.session_cookie == 0
            # A lifetime can classify at most 30 of 83+ files, but can finish
            # enumerating already-accounted names to commit EOF. Requiring a
            # crash before every possible EOF is not a liveness assumption.
            for _ in range(10):
                if service._cursor.done:
                    break
                await service._work(service._inventory_window, exclusive=True)
            counts.append(service.status()["report"]["files"])
            if service._cursor.done:
                await complete(service)
                final = service.status()
                break
        finally:
            await service.close()
    else:
        pytest.fail("Fair reordered discovery did not finish within the fixture budget")
    assert len(counts) > 2
    assert counts == sorted(counts)
    assert all(b - a <= 30 for a, b in zip([0, *counts], counts))
    assert final["report"]["files"] == sessions * files
    assert final["report"]["logical_bytes"] == sum(map(len, original.values()))
    assert final["report"]["deleted"] == final["report"]["errors"] == 0
    assert frozen(final) == frozen(admitted)
    assert all(cookie == 0 for cookie in first.values())
    assert all(path.read_bytes() == body for path, body in original.items())
    assert not (tmp_path / r.METADATA / r.DATABASE).exists()


async def test_window_names_report_eof_and_activity_rollback_together(tmp_path, monkeypatch):
    original = tree(tmp_path, files=9)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    before = state(tmp_path)
    public = service.status()
    cursor = asdict(service._cursor)
    save = pi.Inventory.save

    def no_space(self, value):
        save(self, value)
        # Simulate ENOSPC after names/counters/EOF have been written but before COMMIT.
        raise OSError(errno.ENOSPC, "fixture: do not expose this private path")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(pi.Inventory, "save", no_space)
            with pytest.raises(OSError) as exc:
                await service._work(service._inventory_window, exclusive=True)
            assert exc.value.errno == errno.ENOSPC
        assert service.status() == public
        assert asdict(service._cursor) == cursor
        assert state(tmp_path) == before
        with sqlite3.connect(tmp_path / r.METADATA / pi.DATABASE) as db:
            assert db.execute("SELECT count(*) FROM names").fetchone()[0] == 0
        await complete(service)
        assert service.status()["report"]["files"] == 9
        assert all(path.read_bytes() == body for path, body in original.items())
    finally:
        await service.close()


@pytest.mark.parametrize("fault", ["eagain", "busy"])
async def test_transient_unit_retries_only_after_rollback(tmp_path, monkeypatch, fault):
    tree(tmp_path, files=9)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    save = pi.Inventory.save
    calls = []

    def flaky(self, value):
        save(self, value)
        calls.append(value["report"]["files"])
        if len(calls) < pi.ATTEMPTS:
            if fault == "eagain":
                raise BlockingIOError(errno.EAGAIN, "private fixture path")
            exc = sqlite3.OperationalError("fixture database is busy")
            exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise exc

    try:
        with monkeypatch.context() as patch:
            patch.setattr(pi.Inventory, "save", flaky)
            await service._work(service._inventory_window, exclusive=True)
        assert calls == [9] * pi.ATTEMPTS
        assert service.status()["report"]["files"] == 9
        assert state(tmp_path)["report"]["files"] == 9
        assert service.status()["windows"] == state(tmp_path)["windows"] == 1
        with sqlite3.connect(tmp_path / r.METADATA / pi.DATABASE) as db:
            assert db.execute("SELECT count(*) FROM names WHERE name!=x''").fetchone()[0] == 9
    finally:
        await service.close()


async def test_post_commit_eagain_is_not_replayed(tmp_path, monkeypatch):
    tree(tmp_path, files=9)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    fsync = os.fsync
    calls = []

    def uncertain(fd):
        fsync(fd)
        calls.append(fd)
        raise BlockingIOError(errno.EAGAIN, "private post-commit fixture")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", uncertain)
            with pytest.raises(BlockingIOError):
                await service._work(service._inventory_window, exclusive=True)
        assert len(calls) == 1
        assert service.status()["report"]["files"] == 0
        assert state(tmp_path)["report"]["files"] == 9
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await complete(service)
        assert service.status()["report"]["files"] == 9
    finally:
        await service.close()


async def test_commit_before_publication_recovers_inventory_not_stale_json(tmp_path, monkeypatch):
    tree(tmp_path, files=71)
    admitted = await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    opened = pi.Inventory.open

    @contextmanager
    def uncertain(*args, **kwargs):
        with opened(*args, **kwargs) as inventory:
            yield inventory
        raise OSError(errno.EIO, "fixture post-commit failure")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(pi.Inventory, "open", uncertain)
            with pytest.raises(OSError):
                await service._work(service._inventory_window, exclusive=True)
        assert service.status()["report"]["files"] == 0
        assert state(tmp_path)["report"]["files"] == 32
        assert snapshot(tmp_path)["report"]["files"] == 0
    finally:
        await service.close()
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        assert frozen(service.status()) == frozen(admitted)
        assert service.status()["report"]["files"] == 32
        await complete(service)
        assert service.status()["report"]["files"] == 71
    finally:
        await service.close()


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit", "eof", "ready"])
async def test_process_death_at_inventory_and_ready_boundaries(tmp_path, boundary):
    original = tree(tmp_path, files=71)
    admitted = await seed(tmp_path)
    code = r"""
import asyncio, os, sys
from contextlib import contextmanager
from context_intelligence_server import preview_inventory as pi
from context_intelligence_server.retention_service import RetentionService
from context_intelligence_server import retention_service as rs
rs.NEW_PREVIEW_PROTOCOL = rs.PREVIEW_VERSION

async def run():
    service = await RetentionService.open(sys.argv[1], resume=False)
    boundary = sys.argv[2]
    if boundary == "before_commit":
        save = pi.Inventory.save
        def killed(self, state):
            save(self, state)
            os._exit(73)
        pi.Inventory.save = killed
    elif boundary in ("after_commit", "eof"):
        opened = pi.Inventory.open
        @contextmanager
        def killed(*args, **kwargs):
            with opened(*args, **kwargs) as inventory:
                yield inventory
                done = inventory.load(service.job)["done"]
            if boundary == "after_commit" or done:
                os._exit(73)
        pi.Inventory.open = killed
    if boundary == "ready":
        service.resume_preview()
        await service.task
        assert service.status()["state"] == "ready"
        os._exit(73)
    while not service._cursor.done:
        await service._work(service._inventory_window, exclusive=True)
    raise AssertionError("crash hook was not reached")

asyncio.run(run())
"""
    child = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", code, str(tmp_path), boundary],
        check=False, capture_output=True, text=True, timeout=15,
    )
    assert child.returncode == 73, child.stderr
    saved = snapshot(tmp_path)
    if boundary == "ready":
        assert saved["state"] == "ready"
    else:
        assert saved["report"]["files"] == saved["windows"] == 0
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        if boundary == "before_commit":
            assert service.status()["report"]["files"] == 0
        elif boundary == "after_commit":
            assert service.status()["report"]["files"] == 32
        else:
            assert service.status()["report"]["files"] == 71
        if boundary != "ready":
            await complete(service)
        else:
            assert service.status()["expires_ns"] == saved["expires_ns"]
        final = service.status()
        assert frozen(final) == frozen(admitted)
        assert final["report"]["files"] == 71
        assert final["report"]["deleted"] == 0 and not final["confirmed"]
        assert all(path.read_bytes() == body for path, body in original.items())
        assert not (tmp_path / r.METADATA / r.DATABASE).exists()
    finally:
        await service.close()


@pytest.mark.parametrize("sessions,files", [(1, 83), (17, 5)])
async def test_successive_sigkill_replacements_no_lifetime_can_classify_all(
    tmp_path, sessions, files
):
    original = tree(tmp_path, sessions, files)
    admitted = await seed(tmp_path)
    code = r"""
import asyncio, os, signal, sys
from contextlib import contextmanager
from context_intelligence_server import blob_retention as r
from context_intelligence_server import retention_service as rs

generation = int(sys.argv[2])
rs.NEW_PREVIEW_PROTOCOL = rs.PREVIEW_VERSION
rs.RetentionService._mount_token = staticmethod(lambda fd: f"replacement-{generation}")
@contextmanager
def reordered(fd, cookie):
    names = sorted(os.listdir(fd))
    shift = generation * 3 % len(names) if names else 0
    names = names[shift:] + names[:shift]
    yield iter((name, i + 1) for i, name in enumerate(names) if i >= cookie)
r._directory_entries = reordered
scan = r.scan_window
def bounded(*args, **kwargs):
    return scan(*args, **kwargs, max_entries=12, max_candidates=3, budget_ns=10**10)
r.scan_window = bounded

async def run():
    service = await rs.RetentionService.open(sys.argv[1], resume=False)
    assert service._cursor.root_cookie == service._cursor.session_cookie == 0
    for _ in range(10):
        if service._cursor.done:
            break
        await service._work(service._inventory_window, exclusive=True)
    os.kill(os.getpid(), signal.SIGKILL)
asyncio.run(run())
"""
    counts = [0]
    for generation in range(40):
        child = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", code, str(tmp_path), str(generation)],
            check=False, capture_output=True, text=True, timeout=15,
        )
        assert child.returncode == -signal.SIGKILL, child.stderr
        saved = state(tmp_path)
        assert saved["identity"] == frozen(admitted)
        counts.append(saved["report"]["files"])
        if saved["done"]:
            break
    else:
        pytest.fail("Fair discovery did not finish within the fixture budget")
    assert len(counts) >= 4
    assert counts == sorted(counts)
    assert all(b - a <= 30 for a, b in pairwise(counts))
    assert counts[-1] == sessions * files
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await complete(service)
        final = service.status()
        assert frozen(final) == frozen(admitted)
        assert final["report"]["files"] == sessions * files
        assert final["report"]["logical_bytes"] == sum(map(len, original.values()))
        assert final["report"]["deleted"] == final["report"]["errors"] == 0
        assert all(path.read_bytes() == body for path, body in original.items())
    finally:
        await service.close()


@pytest.mark.parametrize(
    "active,started,now,expected",
    [
        (1, 1, 1 + pi.RECOVERY_NS, True),
        (1, 1, 2 + pi.RECOVERY_NS, False),
        (2, 1, 1, False),
        (1, 2, 2, False),
        (None, 1, 2, False),
        (1, None, 2, False),
        (True, 1, 2, False),
        (1.0, 1, 2, False),
        (-1, -1, 2, False),
    ],
)
def test_rolling_recovery_gate(active, started, now, expected):
    assert pi.eligible(active, started, now) is expected


async def test_successive_six_day_recoveries_refresh_only_successful_anchor(tmp_path, monkeypatch):
    tree(tmp_path, files=9)
    # Production scan budget is 96h. Enlarge this *test-only* budget to exercise
    # the independent 168h gate without the original deadline masking it.
    monkeypatch.setattr(rs, "PREVIEW_MAX_NS", 30 * DAY)
    admitted = await seed(tmp_path)
    initial = state(tmp_path)
    saved = initial
    now = [admitted["preview_started_ns"] + 6 * DAY]
    monkeypatch.setattr(time, "time_ns", lambda: now[0])
    for _ in range(2):
        service = await rs.RetentionService.open(tmp_path, resume=False)
        try:
            assert frozen(service.status()) == frozen(admitted)
            saved = state(tmp_path)
            assert saved["last_started_at"] == saved["last_active_at"] == now[0]
        finally:
            await service.close()
        now[0] += 6 * DAY
    anchor = copy.deepcopy(saved)
    # A failed boot at day 18 must not make a day-20 recovery eligible.
    opened = pi.Inventory.open

    @contextmanager
    def fail_before_recovery_commit(*args, **kwargs):
        with opened(*args, **kwargs) as inventory:
            yield inventory
            raise OSError(errno.EIO, "fixture failed recovery")

    with monkeypatch.context() as patch:
        patch.setattr(pi.Inventory, "open", fail_before_recovery_commit)
        with pytest.raises(OSError):
            await rs.RetentionService.open(tmp_path, resume=False)
    assert state(tmp_path) == anchor
    now[0] = anchor["last_active_at"] + pi.RECOVERY_NS + 1
    with pytest.raises(r.RetentionError, match="168h"):
        await rs.RetentionService.open(tmp_path, resume=False)
    assert state(tmp_path) == anchor
    assert initial["last_active_at"] == admitted["preview_started_ns"]


@pytest.mark.parametrize("delta,accepted", [(pi.RECOVERY_NS, True), (pi.RECOVERY_NS + 1, False)])
async def test_recovery_commit_exact_seven_day_boundary(tmp_path, monkeypatch, delta, accepted):
    tree(tmp_path, files=1)
    monkeypatch.setattr(rs, "PREVIEW_MAX_NS", 30 * DAY)
    admitted = await seed(tmp_path)
    before = state(tmp_path)
    monkeypatch.setattr(time, "time_ns", lambda: admitted["preview_started_ns"] + delta)
    if not accepted:
        with pytest.raises(r.RetentionError, match="168h"):
            await rs.RetentionService.open(tmp_path, resume=False)
        assert state(tmp_path) == before
    else:
        service = await rs.RetentionService.open(tmp_path, resume=False)
        try:
            assert state(tmp_path)["last_started_at"] == admitted["preview_started_ns"] + delta
            assert frozen(service.status()) == frozen(admitted)
        finally:
            await service.close()


@pytest.mark.parametrize("damage", ["protocol", "future", "missing", "identity", "regression"])
async def test_invalid_inventory_never_refreshes_or_rewrites_checkpoint(tmp_path, damage):
    tree(tmp_path, files=1)
    await seed(tmp_path)
    path = tmp_path / r.METADATA / pi.DATABASE
    value = state(tmp_path)
    with sqlite3.connect(path) as db:
        if damage == "protocol":
            db.execute("PRAGMA user_version=999")
        else:
            if damage == "future":
                value["last_active_at"] = time.time_ns() + DAY
            elif damage == "missing":
                del value["last_started_at"]
            elif damage == "identity":
                value["identity"]["id"] = "different job"
            else:
                value["last_started_at"] = value["last_active_at"] = 1
            db.execute("UPDATE state SET body=? WHERE id=1", (json.dumps(value),))
    before = path.read_bytes()
    checkpoint = (tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes()
    with pytest.raises(r.RetentionError):
        await rs.RetentionService.open(tmp_path, resume=False)
    assert path.read_bytes() == before
    assert (tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT).read_bytes() == checkpoint


async def test_inventory_limit_and_headroom_fail_without_advancing(tmp_path, monkeypatch):
    tree(tmp_path, files=9)
    await seed(tmp_path)
    before = state(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    baseline = state(tmp_path)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(pi, "LIMIT", (tmp_path / r.METADATA / pi.DATABASE).stat().st_size)
            with (
                pytest.raises(sqlite3.OperationalError, match="full"),
                r.Root(tmp_path) as root, pi.Inventory.open(root) as inventory,
            ):
                inventory.mark("s000", done=False)
                for number in range(2000):
                    inventory.mark("s000", f"not-a-real-name-{number:06}" + "x" * 100)
                inventory.save({**baseline, "windows": 999})
        assert state(tmp_path) == baseline
        with monkeypatch.context() as patch:
            def no_space(self):
                raise OSError(errno.ENOSPC, "fixture no checkpoint headroom")

            patch.setattr(pi.Inventory, "headroom", no_space)
            with pytest.raises(OSError):
                await service._work(service._inventory_window, exclusive=True)
        assert state(tmp_path) == baseline
        assert service.status()["windows"] == before["windows"] == 0
    finally:
        await service.close()


def inventory_counts(root):
    with sqlite3.connect(root / r.METADATA / pi.DATABASE) as db:
        return (
            db.execute("SELECT count(*) FROM names WHERE session=x''").fetchone()[0],
            db.execute("SELECT count(*) FROM names WHERE name=x'' AND done=1").fetchone()[0],
            db.execute("SELECT count(*) FROM names WHERE name=x'' AND done=0").fetchone()[0],
        )


async def run_to_cleanup(service):
    for _ in range(1000):
        if state(service.path)["cleaning"] is not None:
            return
        await service._work(service._inventory_window, exclusive=True)
    pytest.fail("Session did not reach durable EOF")


@pytest.mark.parametrize("boundary", ["partial_before", "partial_after", "final_before", "final_after"])
async def test_cleanup_kills_never_replay_discarded_keys(tmp_path, boundary):
    count = pi.CLEANUP_BATCH + 17
    original = tree(tmp_path, files=count)
    admitted = await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await run_to_cleanup(service)
        assert inventory_counts(tmp_path) == (count, 0, 1)
        if boundary.startswith("final"):
            await service._work(service._inventory_window, exclusive=True)
            assert inventory_counts(tmp_path) == (17, 0, 1)
        before = state(tmp_path)
    finally:
        await service.close()
    code = r"""
import asyncio, os, signal, sys
from contextlib import contextmanager
from context_intelligence_server import blob_retention as r
from context_intelligence_server import preview_inventory as pi
from context_intelligence_server import retention_service as rs

async def run():
    rs.NEW_PREVIEW_PROTOCOL = rs.PREVIEW_VERSION
    service = await rs.RetentionService.open(sys.argv[1], resume=False)
    assert service._cursor.root_cookie == service._cursor.session_cookie == 0
    def forbidden(*args, **kwargs):
        raise AssertionError("Recovery enumerated a partly discarded session")
    r.scan_window = forbidden
    boundary = sys.argv[2]
    if boundary.endswith("before"):
        save = pi.Inventory.save
        def killed(self, state):
            save(self, state)
            os.kill(os.getpid(), signal.SIGKILL)
        pi.Inventory.save = killed
    else:
        opened = pi.Inventory.open
        @contextmanager
        def killed(*args, **kwargs):
            with opened(*args, **kwargs) as inventory:
                yield inventory
            os.kill(os.getpid(), signal.SIGKILL)
        pi.Inventory.open = killed
    await service._work(service._inventory_window, exclusive=True)
    raise AssertionError("Did not reach crash cut")
asyncio.run(run())
"""
    child = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", code, str(tmp_path), boundary],
        check=False, capture_output=True, text=True, timeout=15,
    )
    assert child.returncode == -signal.SIGKILL, child.stderr
    remaining = count if boundary == "partial_before" else 17
    if boundary == "final_after":
        assert inventory_counts(tmp_path) == (0, 1, 0)
        assert state(tmp_path)["cleaning"] is None
    else:
        assert inventory_counts(tmp_path) == (remaining, 0, 1)
        assert state(tmp_path)["cleaning"] == "s000"
    assert state(tmp_path)["report"] == before["report"]

    # Force another remount and prohibit payload classification. Recovery may
    # continue EOF cleanup or skip a completed session; neither can recount it.
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        with pytest.MonkeyPatch.context() as patch:
            def forbidden(fd, name, *, preview):
                if name.endswith(".json"):
                    pytest.fail("A discarded accounted file was classified twice")
                return os.stat(name, dir_fd=fd, follow_symlinks=False)

            patch.setattr(r, "_root_entry_stat", forbidden)
            await complete(service)
        final = service.status()
        assert frozen(final) == frozen(admitted)
        assert final["report"]["files"] == count
        assert inventory_counts(tmp_path) == (0, 1, 0)
        assert all(path.read_bytes() == body for path, body in original.items())
    finally:
        await service.close()


async def test_completed_sessions_release_rows_before_reordered_remount_replay(tmp_path, monkeypatch):
    count = 3 * pi.CLEANUP_BATCH + 13
    original = tree(tmp_path, sessions=3, files=count)
    admitted = await seed(tmp_path)
    generation = [0]
    monkeypatch.setattr(rs.RetentionService, "_mount_token", staticmethod(lambda fd: str(generation[0])))
    directories = r._directory_entries
    scan = r.scan_window
    # Deterministic root order, real libc enumeration and cookies inside sessions.
    @contextmanager
    def root_order(fd, cookie):
        if os.fstat(fd).st_ino == tmp_path.stat().st_ino:
            names = ["s000", "s001", "s002"] if generation[0] == 0 else ["s002", "s001", "s000"]
            yield iter((name, i + 1) for i, name in enumerate(names) if i >= cookie)
        else:
            with directories(fd, cookie) as entries:
                yield entries

    def bounded(*args, **kwargs):
        return scan(*args, **kwargs, max_entries=512, max_candidates=32, budget_ns=10**10)

    monkeypatch.setattr(r, "_directory_entries", root_order)
    monkeypatch.setattr(r, "scan_window", bounded)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await run_to_cleanup(service)
        assert inventory_counts(tmp_path) == (count, 0, 1)
        while state(tmp_path)["cleaning"] is not None:
            await service._work(service._inventory_window, exclusive=True)
        assert inventory_counts(tmp_path) == (0, 1, 0)
        # Account only part of the next session before replacing the mount.
        for _ in range(4):
            await service._work(service._inventory_window, exclusive=True)
        assert inventory_counts(tmp_path) == (128, 1, 1)
    finally:
        await service.close()
    generation[0] += 1
    service = await rs.RetentionService.open(tmp_path, resume=False)
    seen = []
    stat = r._root_entry_stat

    def no_completed_stat(fd, name, *, preview):
        # s000 itself and all its blobs must be skipped from the durable marker.
        assert name != "s000"
        if name.endswith(".json"):
            seen.append((os.fstat(fd).st_ino, name))
        return stat(fd, name, preview=preview)

    try:
        monkeypatch.setattr(r, "_root_entry_stat", no_completed_stat)
        for _ in range(1000):
            if service._cursor.done:
                break
            await service._work(service._inventory_window, exclusive=True)
            files, done, pending = inventory_counts(tmp_path)
            assert files <= count
            assert pending <= 1
            if state(tmp_path)["cleaning"] is None and pending == 0:
                assert files == 0
        else:
            pytest.fail("Remount replay did not complete")
        await complete(service)
        final = service.status()
        assert frozen(final) == frozen(admitted)
        assert final["report"]["files"] == 3 * count
        assert len(seen) == 2 * count - 128
        assert len(set(seen)) == len(seen)
        assert inventory_counts(tmp_path) == (0, 3, 0)
        assert all(path.read_bytes() == body for path, body in original.items())
    finally:
        await service.close()


async def test_cleanup_rollback_and_exact_journal_headroom(tmp_path, monkeypatch):
    tree(tmp_path, files=pi.CLEANUP_BATCH + 17)
    await seed(tmp_path)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await run_to_cleanup(service)
        before = state(tmp_path)
        counts = inventory_counts(tmp_path)
        public = service.status()
        save = pi.Inventory.save

        def no_space(self, value):
            save(self, value)
            raise OSError(errno.ENOSPC, "fixture checkpoint write after cleanup")

        with monkeypatch.context() as patch:
            patch.setattr(pi.Inventory, "save", no_space)
            with pytest.raises(OSError):
                await service._work(service._inventory_window, exclusive=True)
        assert state(tmp_path) == before
        assert inventory_counts(tmp_path) == counts
        assert service.status() == public
        with r.Root(tmp_path) as root, pi.Inventory.open(root) as inventory:
            size = inventory.db.execute("PRAGMA page_count").fetchone()[0] * inventory.db.execute(
                "PRAGMA page_size"
            ).fetchone()[0]
            with monkeypatch.context() as patch:
                patch.setattr(os, "fstatvfs", lambda fd: SimpleNamespace(
                    f_bavail=size + pi.HEADROOM - 1, f_frsize=1,
                ))
                with pytest.raises(OSError) as exc:
                    inventory.headroom()
                assert exc.value.errno == errno.ENOSPC
                patch.setattr(os, "fstatvfs", lambda fd: SimpleNamespace(
                    f_bavail=size + pi.HEADROOM, f_frsize=1,
                ))
                inventory.headroom()
        await complete(service)
        assert inventory_counts(tmp_path) == (0, 1, 0)
    finally:
        await service.close()


def realistic_filename(number):
    """Physical names from the actual writer: mapped, ordinary and folded."""
    digest = hashlib.sha256(str(number).encode()).hexdigest()
    if number % 3 == 0:
        return f"~ci-key-v1~{digest}.blob"
    if number % 3 == 1:
        return f"{digest[:8]}-{digest[8:12]}-{digest[12:16]}-{digest[16:20]}-{digest[20:32]}_tool_result.json"
    return fold_name("provider-response-" + digest * 5, MAX_KEY_BYTES) + ".json"


@pytest.mark.timeout(600)
async def test_three_million_realistic_names_fit_replay_cleanup_and_reuse(tmp_path, capsys):
    # This is a real on-disk SQLite sizing/replay test, not three million payload
    # files or provider-mount qualification. Bulk fixture creation is deliberately
    # separate from the bounded production commit/cleanup path measured below.
    count = 3_000_000
    admitted = await seed(tmp_path)
    session = "6cbdc67e-9e81-4cc6-ad28-a4f5425099bb"
    started = time.monotonic()
    with r.Root(tmp_path) as root, pi.Inventory.open(root) as inventory:
        value = inventory.load(admitted)
        inventory.mark(session, done=False)
        inventory.db.executemany(
            "INSERT INTO names VALUES (x'', ?, 1)",
            ((os.fsencode(realistic_filename(i)),) for i in range(count)),
        )
        value["report"]["files"] = count
        value["windows"] += 1
        inventory.save(value)
    path = tmp_path / r.METADATA / pi.DATABASE
    highwater = path.stat().st_size
    # At least 2x database-cap margin for this conservative mix, including
    # full-length folded names; reserve journal/checkpoint space separately.
    assert highwater < pi.LIMIT // 2
    with r.Root(tmp_path) as root, pi.Inventory.open(root) as inventory:
        statements, steps = [], [0]
        inventory.db.set_trace_callback(statements.append)

        def step():
            steps[0] += 1
            return 0

        inventory.db.set_progress_handler(step, 1)
        value = inventory.load(admitted)
        # A remounted reader starts with no cursor; already-seen names use PK
        # seeks, never COUNT/OFFSET or a filtered scan of the accumulated rows.
        for number in range(count - 1, count - 513, -1):
            assert inventory.contains(session, realistic_filename(number))
        replay_steps = steps[0]
        assert replay_steps < 15_000
        assert not any("OFFSET" in sql.upper() or "COUNT(" in sql.upper() for sql in statements)
        inventory.db.set_progress_handler(None, 0)
        plans = []
        for sql, args in [
            ("SELECT done FROM names WHERE session=? AND name=?", (b"", b"probe.json")),
            ("SELECT name FROM names WHERE session=x'' ORDER BY name LIMIT ?", (512,)),
            ("DELETE FROM names WHERE session=x'' AND name>=? AND name<=?", (b"a", b"z")),
        ]:
            plans.append(" ".join(str(row) for row in inventory.db.execute("EXPLAIN QUERY PLAN " + sql, args)))
        assert all("SEARCH names USING PRIMARY KEY" in plan for plan in plans)
        pending_plan = " ".join(str(row) for row in inventory.db.execute(
            "EXPLAIN QUERY PLAN SELECT session FROM names "
            "WHERE name=x'' AND done=0 ORDER BY session LIMIT 2"
        ))
        assert "pending_sessions" in pending_plan
        inventory.finish(session)
        value["cleaning"] = inventory.cleaning
        inventory.save(value)
    cleanup_units = 0
    max_steps = 0
    while True:
        with r.Root(tmp_path) as root, pi.Inventory.open(root) as inventory:
            value = inventory.load(admitted)
            if inventory.cleaning is None:
                assert inventory.contains(session)
                assert not inventory._has_files()
                pages = inventory.db.execute("PRAGMA page_count").fetchone()[0]
                free = inventory.db.execute("PRAGMA freelist_count").fetchone()[0]
                assert free > pages * 0.99
                break
            steps = [0]
            inventory.db.set_progress_handler(step, 1)
            inventory.cleanup()
            inventory.db.set_progress_handler(None, 0)
            max_steps = max(max_steps, steps[0])
            assert steps[0] < 40_000
            value["cleaning"] = inventory.cleaning
            value["windows"] += 1
            inventory.save(value)
        cleanup_units += 1
    assert cleanup_units == (count + pi.CLEANUP_BATCH - 1) // pi.CLEANUP_BATCH
    assert inventory_counts(tmp_path) == (0, 1, 0)
    assert state(tmp_path)["report"]["files"] == count
    # Reclaimed pages are reusable, not necessarily returned to the filesystem.
    with r.Root(tmp_path) as root, pi.Inventory.open(root) as inventory:
        value = inventory.load(admitted)
        inventory.mark("next-session", done=False)
        inventory.db.executemany(
            "INSERT INTO names VALUES (x'', ?, 1)",
            ((os.fsencode(realistic_filename(i)),) for i in range(65_536)),
        )
        inventory.save(value)
    assert path.stat().st_size <= highwater
    assert inventory_counts(tmp_path) == (65_536, 1, 1)
    with capsys.disabled():
        print(
            f"\npreview-scale names={count} database_bytes={highwater} cap_bytes={pi.LIMIT} "
            f"journal_and_json_preflight_bytes={highwater + pi.HEADROOM} "
            f"replay_512_vm_steps={replay_steps} cleanup_units={cleanup_units} "
            f"max_cleanup_vm_steps={max_steps} elapsed_seconds={time.monotonic() - started:.2f}"
        )


async def test_legacy_preview_remains_protocol_two_and_does_not_open_inventory(tmp_path, monkeypatch):
    tree(tmp_path, files=9)
    await seed(tmp_path)
    path = tmp_path / r.METADATA / rs.PREVIEW_SNAPSHOT
    saved = snapshot(tmp_path)
    saved["version"] = rs.LEGACY_PREVIEW_VERSION
    path.write_text(json.dumps(saved))

    @contextmanager
    def forbidden(*args, **kwargs):
        pytest.fail("Legacy preview must not use the new inventory")
        yield

    monkeypatch.setattr(pi.Inventory, "open", forbidden)
    service = await rs.RetentionService.open(tmp_path, resume=False)
    try:
        await complete(service)
        assert service.status()["report"]["files"] == 9
        assert snapshot(tmp_path)["version"] == rs.LEGACY_PREVIEW_VERSION
    finally:
        await service.close()