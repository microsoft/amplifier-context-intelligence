"""Online retention against real threads, scratch files/SQLite and external flock."""

from __future__ import annotations

import asyncio
import ctypes
import errno
import hashlib
import json
import logging
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import asdict
from itertools import pairwise
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from fastapi import FastAPI

from context_intelligence_server import blob_retention as r
from context_intelligence_server import retention_service
from context_intelligence_server.auth import BearerTokenMiddleware
from context_intelligence_server.blob_coordination import (
    Coordinator,
    coordinator_for,
    filesystem,
    wait_filesystem,
)
from context_intelligence_server.blob_store import AsyncDiskBlobStore
from context_intelligence_server.retention_client import ClientError, RetentionClient
from context_intelligence_server.retention_scheduler import run_scheduled
from context_intelligence_server.retention_service import (
    PREVIEW_SNAPSHOT,
    SNAPSHOT,
    TERMINAL,
    JobConflict,
    JobNotFound,
    JobUnavailable,
    RetentionService,
)
from context_intelligence_server.routers.admin import require_admin, router


@pytest.fixture(autouse=True)
def legacy_preview_protocol(monkeypatch):
    """Retain v2/v3 and legacy confirmation coverage after the v4 default."""
    monkeypatch.setattr(
        retention_service, "NEW_PREVIEW_PROTOCOL", retention_service.PREVIEW_VERSION
    )


def payload(root: Path, key: str = "old", session: str = "session") -> Path:
    file = root / session / "blobs" / f"{key}.json"
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text('{"value":1}')
    old = time.time_ns() - 90 * 86400 * 10**9
    os.utime(file, ns=(old, old))
    return file


async def until(predicate, timeout=5):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.002)


async def ready(service: RetentionService) -> str:
    job = await service.preview("30d")
    await finish(service)
    assert service.status()["state"] == "ready", service.status()
    return job["id"]


async def finish(service: RetentionService) -> None:
    """Await the service's current job task."""
    task = service.task
    assert task is not None
    await task


def external_lock(root):
    code = """
import sys
from context_intelligence_server.blob_retention import RootLock, RetentionError
try:
    with RootLock(sys.argv[1], exclusive=True):
        pass
except RetentionError:
    sys.exit(7)
"""
    return subprocess.run(
        [sys.executable, "-c", code, str(root)], check=False, timeout=5
    ).returncode


def test_fifo_cohorts_under_shared_and_exclusive_load():
    coord = Coordinator()
    entered, release = threading.Event(), threading.Event()
    order = []
    threads = []

    def hold():
        with coord.lease():
            entered.set()
            assert release.wait(5)

    initial = threading.Thread(target=hold)
    initial.start()
    assert entered.wait(5)
    # Force queue order while actual admissions use the real coordinator.
    for i, exclusive in enumerate([True, False, False, True, False, True]):

        def run(index=i, write=exclusive):
            with coord.lease(exclusive=write):
                order.append(index)
                time.sleep(0.002)

        thread = threading.Thread(target=run)
        thread.start()
        threads.append(thread)
        deadline = time.monotonic() + 5
        with coord.condition:
            while len(coord.queue) != i + 1:
                assert time.monotonic() < deadline
                coord.condition.wait(0.002)
    release.set()
    initial.join(5)
    for thread in threads:
        thread.join(5)
        assert not thread.is_alive()
    assert order[0] == 0 and set(order[1:3]) == {1, 2} and order[3:] == [3, 4, 5]
    assert not coord.queue and not coord.readers and not coord.writer


@pytest.mark.parametrize(
    "operation", ["write", "read", "list", "size", "dump", "delete_session"]
)
async def test_all_operations_automatically_coordinate_aliases(tmp_path, operation):
    root = tmp_path / "root"
    root.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(root, target_is_directory=True)
    payload(root)
    store = AsyncDiskBlobStore(alias)
    coord = await asyncio.to_thread(coordinator_for, root)
    entered, release = threading.Event(), threading.Event()

    def exclusive():
        with coord.lease(exclusive=True):
            entered.set()
            assert release.wait(5)

    holder = asyncio.create_task(asyncio.to_thread(exclusive))
    await until(entered.is_set)
    calls = {
        "write": lambda: store.write("session", "new", {}),
        "read": lambda: store.read("ci-blob://session/old"),
        "list": lambda: store.list("session"),
        "size": lambda: store.size("ci-blob://session/old"),
        "dump": lambda: store.dump("ci-blob://session/old", tmp_path / "dump"),
        "delete_session": lambda: store.delete_session("session"),
    }
    task = asyncio.create_task(calls[operation]())
    try:
        await until(lambda: len(coord.queue) == 1)
        assert not task.done()
        assert coord.queue[0][1] == (operation == "delete_session")
    finally:
        release.set()
        await holder
    await task


async def test_cancel_waiting_and_running_io_and_shutdown_external_exclusion(tmp_path):
    service = await RetentionService.open(tmp_path)
    coord = service._coordinator
    assert coord is not None
    held, release = threading.Event(), threading.Event()
    touched = []

    def blocking():
        held.set()
        assert release.wait(5)
        touched.append("finished")

    task = asyncio.create_task(filesystem(tmp_path, blocking))
    await until(held.is_set)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    waiting = asyncio.create_task(
        filesystem(tmp_path, lambda: touched.append("must-not-run"), exclusive=True)
    )
    await until(lambda: len(coord.queue) == 1)
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    closing = asyncio.create_task(service.close())
    try:
        await asyncio.sleep(0.06)
        assert not closing.done()
        assert await asyncio.to_thread(external_lock, tmp_path) == 7
    finally:
        release.set()
        await closing
    assert touched == ["finished"]
    assert await asyncio.to_thread(external_lock, tmp_path) == 0
    assert not coord.queue and coord.readers == 0


@pytest.mark.skipif(
    sys.implementation.name != "cpython"
    or sys.platform != "linux"
    or ctypes.sizeof(ctypes.c_void_p) != 8,
    reason="Real ctypes pointer-cache regression requires CPython on Linux LP64",
)
def test_scan_windows_do_not_grow_ctypes_pointer_cache(tmp_path):
    """A fresh ctypes structure per reopened window leaks through POINTER's cache."""
    for session in range(16):
        for key in range(4):
            payload(tmp_path, f"key{key}", f"session{session}")
    expected = {
        f"ci-blob://session{session}/key{key}"
        for session in range(16)
        for key in range(4)
    }

    def traverse() -> int:
        cursor = r.ScanCursor()
        report = r.Report(str(tmp_path), time.time_ns())
        started = time.time_ns()
        uris = []
        for windows in range(1, 2001):
            uris.extend(
                item.uri
                for item in r.scan_window(
                    tmp_path,
                    cursor,
                    report,
                    started,
                    max_entries=3,
                    budget_ns=10**9,
                    max_candidates=1,
                )
            )
            if cursor.done:
                assert windows > 50
                assert len(uris) == len(set(uris)) == report.files == 64
                assert set(uris) == expected
                return windows
        pytest.fail("Real bounded scan did not terminate within 2000 windows")

    def dirent_types():
        # Ignore unrelated lazy ctypes consumers, but catch both the original
        # local class and its fixed private module-level replacement.
        cache = dict(cast(Any, ctypes)._pointer_type_cache)
        return {
            key: value
            for key, value in cache.items()
            if getattr(key, "__module__", None) == r.__name__
            and getattr(key, "__name__", None) in {"Dirent", "_Dirent"}
        }

    traverse()
    baseline = dirent_types()
    assert baseline
    windows = 0
    for _ in range(2):
        windows += traverse()
        current = dirent_types()
        assert current.keys() == baseline.keys(), (
            "Directory windows retained new ctypes classes"
        )
        assert all(current[key] is value for key, value in baseline.items())
    assert windows > 50


@pytest.mark.skipif(
    sys.platform != "linux" or ctypes.sizeof(ctypes.c_void_p) != 8,
    reason="Directory ABI and opaque cookie qualification requires Linux LP64",
)
def test_dirent_abi_and_cookie_roundtrip_preserve_raw_names(tmp_path):
    """The shared FFI type must preserve native layout and surrogateescape names."""
    assert r._Dirent._fields_ == [
        ("ino", ctypes.c_ulong),
        ("off", ctypes.c_long),
        ("reclen", ctypes.c_ushort),
        ("type", ctypes.c_ubyte),
        ("name", ctypes.c_char * 256),
    ]
    assert [
        (getattr(r._Dirent, field[0]).offset, ctypes.sizeof(field[1]))
        for field in r._Dirent._fields_
    ] == [
        (0, 8),
        (8, 8),
        (16, 2),
        (18, 1),
        (19, 256),
    ]
    assert ctypes.sizeof(r._Dirent) == 280
    assert ctypes.alignment(r._Dirent) == 8
    assert cast(Any, r._DirentPointer)._type_ is r._Dirent
    raw = b"raw-\xff"
    names = ["ordinary", "unicode-\u00e9", os.fsdecode(raw)]
    for name in names:
        (tmp_path / name).touch()
    fd = os.open(tmp_path, r._DIR)
    try:
        with r._directory_entries(fd, 0) as entries:
            sequence = list(entries)
        assert all(
            isinstance(name, str) and isinstance(cookie, int)
            for name, cookie in sequence
        )
        assert set(names).issubset(name for name, _ in sequence)
        assert raw in [os.fsencode(name) for name, _ in sequence]
        middle = len(sequence) // 2
        with r._directory_entries(fd, sequence[middle][1]) as entries:
            assert list(entries) == sequence[middle + 1 :]
        os.fstat(fd)  # The stream owns a separate descriptor, not the caller's.
    finally:
        os.close(fd)
    with pytest.raises(OSError):
        os.fstat(fd)


@pytest.mark.parametrize(
    "platform,pointer_size", [("darwin", 8), ("win32", 8), ("linux", 4)]
)
def test_online_directory_guard_precedes_libc(monkeypatch, platform, pointer_size):
    real_sizeof = ctypes.sizeof

    def forbidden(*args, **kwargs):
        pytest.fail("Unsupported ABI acquired libc or a descriptor")

    with monkeypatch.context() as patch:
        patch.setattr(r, "sys", SimpleNamespace(platform=platform))
        patch.setattr(
            ctypes,
            "sizeof",
            lambda kind: pointer_size if kind is ctypes.c_void_p else real_sizeof(kind),
        )
        patch.setattr(ctypes, "CDLL", forbidden)
        patch.setattr(os, "open", forbidden)
        with (
            pytest.raises(r.RetentionError, match="require 64-bit Linux"),
            r._directory_entries(-1, 0),
        ):
            pytest.fail("Unsupported ABI accepted")


def test_retention_import_does_not_acquire_libc():
    code = """
import ctypes, importlib, sys
from context_intelligence_server import blob_retention as r
def forbidden(*args, **kwargs):
    raise AssertionError("Import acquired libc")
ctypes.CDLL = forbidden
sys.platform = "darwin"
importlib.reload(r)
assert r.duration_ns("1d") == 86400 * 10**9
try:
    with r._directory_entries(-1, 0):
        raise AssertionError("Unsupported ABI accepted")
except r.RetentionError as exc:
    assert "require 64-bit Linux" in str(exc)
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_scan_windows_close_descriptors_and_static_multi_directory_coverage(
    tmp_path, monkeypatch
):
    for i in range(1100):
        payload(tmp_path, f"{i:04}", f"s{i // 550}")
    cutoff, started = time.time_ns() - 30 * 86400 * 10**9, time.time_ns()
    cursor, report = r.ScanCursor(), r.Report(str(tmp_path), cutoff)

    def root_descriptors():
        descriptors = []
        for number in os.listdir("/proc/self/fd"):
            try:
                target = os.readlink("/proc/self/fd/" + number)
            except FileNotFoundError:
                continue
            if target.startswith(str(tmp_path)):
                descriptors.append(target)
        return descriptors

    assert not root_descriptors()
    all_items = []
    stat_count = 0
    original = os.stat

    def counted(*args, **kwargs):
        nonlocal stat_count
        stat_count += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(os, "stat", counted)
    while not cursor.done:
        stat_count = 0
        items = r.scan_window(
            tmp_path, cursor, report, started, max_entries=19, budget_ns=10**9
        )
        assert len(items) <= 19 and stat_count < 40
        assert not root_descriptors()
        all_items.extend(items)
    assert len(all_items) == len({item.uri for item in all_items}) == 1100
    assert report.files == 1100 and len(report.samples) == 5
    assert not (tmp_path / r.METADATA).exists()


def test_scan_cookie_survives_consumed_entry_deletion_and_directory_replacement(
    tmp_path,
):
    for i in range(60):
        payload(tmp_path, f"{i:04}")
    report = r.Report(str(tmp_path), time.time_ns())
    started, cursor = time.time_ns(), r.ScanCursor()
    first = r.scan_window(
        tmp_path, cursor, report, started, max_entries=10, budget_ns=10**9
    )
    assert first
    for item in first:
        session, key = r.parse_uri(item.uri)
        (tmp_path / session / "blobs" / f"{key}.json").unlink()
    all_items = list(first)
    while not cursor.done:
        all_items.extend(
            r.scan_window(
                tmp_path, cursor, report, started, max_entries=10, budget_ns=10**9
            )
        )
    assert len({item.uri for item in all_items}) == 60
    cursor = r.ScanCursor()
    r.scan_window(tmp_path, cursor, report, started, max_entries=10, budget_ns=10**9)
    blobs = tmp_path / "session" / "blobs"
    blobs.rename(blobs.with_name("old-blobs"))
    blobs.mkdir()
    payload(tmp_path, "replacement")
    previous = report.changed
    assert not r.scan_window(
        tmp_path, cursor, report, started, max_entries=10, budget_ns=10**9
    )
    assert report.changed == previous + 1


@pytest.mark.parametrize("fault", ["mode", "owner", "identity", "mkdir-denied", "read-denied"])
async def test_refused_first_preview_does_not_poison_ingestion(
    tmp_path, monkeypatch, caplog, fault
):
    from context_intelligence_server.blob_processor import process_event_data

    store = AsyncDiskBlobStore(tmp_path)
    service = await RetentionService.open(tmp_path)
    observed = []
    forbidden_calls = []
    expected_detail = {}
    private_error = "fixture-private-error-" + "x" * 4096
    stat = os.stat
    mkdir = os.mkdir
    caplog.set_level(logging.WARNING, logger=retention_service.__name__)

    def projected_mkdir(name, mode=0o777, *, dir_fd=None):
        if dir_fd is not None and mode == 0o700 and fault == "mkdir-denied":
            observed.append(name)
            expected_detail.update(reason="filesystem", errno=str(errno.EACCES))
            raise PermissionError(errno.EACCES, private_error, name)
        mkdir(name, mode, dir_fd=dir_fd)
        if dir_fd is not None and mode == 0o700:
            observed.append(name)
            if fault == "mode":
                os.chmod(name, 0o755, dir_fd=dir_fd)

    def projected_stat(name, *args, **kwargs):
        st = stat(name, *args, **kwargs)
        if kwargs.get("dir_fd") is not None and name in observed:
            if fault == "mode":
                expected_detail.update(
                    reason="permissions", forbidden_bits="0077",
                    path_mode="0755", fd_mode="0755",
                )
            else:
                fields = list(st)
                index = 4 if fault == "owner" else 1  # st_uid or st_ino
                fields[index] += 1
                if fault == "owner":
                    expected_detail.update(
                        reason="owner", expected_uid=str(os.geteuid()),
                        path_uid=str(fields[4]), fd_uid=str(st.st_uid),
                    )
                else:
                    expected_detail.update(
                        reason="identity", path_dev=str(st.st_dev),
                        path_ino=str(fields[1]), fd_dev=str(st.st_dev),
                        fd_ino=str(st.st_ino),
                    )
                return os.stat_result(fields)
        return st

    def forbidden(*args, **kwargs):
        forbidden_calls.append(True)
        raise AssertionError("Refused first preview started maintenance work")

    try:
        with monkeypatch.context() as patch:
            if fault == "read-denied":
                def deny_checkpoint_read(ledger, name, limit):
                    assert name == SNAPSHOT
                    observed.append(name)
                    expected_detail.update(reason="filesystem", errno=str(errno.EACCES))
                    raise PermissionError(errno.EACCES, private_error, name)
                patch.setattr(service, "_read_snapshot", deny_checkpoint_read)
            patch.setattr(os, "mkdir", projected_mkdir)
            patch.setattr(os, "stat", projected_stat)
            patch.setattr(r, "scan_window", forbidden)
            patch.setattr(r, "apply_batch", forbidden)
            patch.setattr(r, "recovery_page", forbidden)
            app = FastAPI()
            app.state.retention_service = service
            app.include_router(router)
            app.dependency_overrides[require_admin] = lambda: None
            base = "/admin/blobs/prune"
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(base, json={"older_than": "60d"})
                assert response.status_code == 503
                reason = (
                    "Access denied to retention metadata" if fault.endswith("-denied")
                    else "private expiry metadata directory"
                )
                assert reason in response.text
                assert "id" not in response.json()
                # A failed FIRST admission is not failed startup recovery. Neither
                # GET nor /recover may submit I/O, create a UUID, or start a task.
                with monkeypatch.context() as no_work:
                    no_work.setattr(service, "_work", forbidden)
                    no_work.setattr(retention_service.uuid, "uuid4", forbidden)
                    missing = await client.get(base)
                    assert missing.status_code == 404
                    assert missing.json() == {
                        "detail": "No matching current blob-prune job"
                    }
                    assert (await client.post(f"{base}/recover")).status_code == 409
                    await asyncio.sleep(0)
                assert service._recovery_task is None
            assert observed and service.job is None and service.task is None
            assert not forbidden_calls
            assert not (tmp_path / r.METADATA).exists()
            event = {"raw": {"fixture": True}}
            await process_event_data(event, store, "session", "node")
            assert event["raw"] == {"$blob_ref": "ci-blob://session/node__raw"}
            assert await store.read(event["raw"]["$blob_ref"]) == {"fixture": True}
        refusal_records = [
            record for record in caplog.records
            if record.name == retention_service.__name__
            and record.getMessage().startswith("retention_preview_refused ")
        ]
        # Without the failed mount policy, first admission can be retried; a
        # successful admission must not produce another refusal diagnostic.
        assert await ready(service)
        assert [
            record for record in caplog.records
            if record.name == retention_service.__name__
            and record.getMessage().startswith("retention_preview_refused ")
        ] == refusal_records
        assert len(refusal_records) == 1
        checkpoint_records = [
            record
            for record in caplog.records
            if record.name == retention_service.__name__
            and record.getMessage().startswith("retention_checkpoint_io_failed ")
        ]
        # Inventory initialization precedes the JSON checkpoint writer. The
        # allowlisted admission diagnostic remains the refusal receipt.
        assert not checkpoint_records
        record = refusal_records[0]
        assert record.levelno == logging.WARNING
        assert record.exc_info is None and record.exc_text is None
        assert record.stack_info is None
        diagnostic = record.getMessage()
        # Reuse the guard's bounded reason/number vocabulary. Exact allowlisting
        # excludes paths, random stage names, payloads and raw exception text.
        expected = {
            "operation": "admit_preview",
            "step": "read_confirmed_checkpoint" if fault == "read-denied" else "write_initial_checkpoint",
            **expected_detail,
        }
        assert expected_detail
        tokens = diagnostic.split()
        assert len(tokens) == len(expected) + 1
        assert set(tokens) == {
            "retention_preview_refused",
            *(f"{key}={value}" for key, value in expected.items()),
        }
        assert len(diagnostic) < 384
        for forbidden_text in (
            str(tmp_path), r.METADATA, ".init-", "fixture", "Traceback", *observed,
        ):
            assert forbidden_text not in diagnostic
    finally:
        await service.close()


@pytest.mark.parametrize("temp_state", ["new", "preexisting", "identity-mismatch"])
async def test_rejected_checkpoint_temp_preserves_ledger(tmp_path, monkeypatch, temp_state):
    from context_intelligence_server.blob_processor import process_event_data

    await _completed_root(tmp_path)
    service = await RetentionService.open(tmp_path)
    store = AsyncDiskBlobStore(tmp_path)
    before = _metadata_state(tmp_path)
    path = tmp_path / r.METADATA / "current-preview.tmp"
    if temp_state == "preexisting":
        path.write_bytes(b"existing scratch")
    stat = os.stat

    def projected(name, *args, **kwargs):
        st = stat(name, *args, **kwargs)
        if name == path.name and kwargs.get("dir_fd") is not None:
            fields = list(st)
            fields[4] += 1  # foreign owner as reported by the mount
            if temp_state == "identity-mismatch":
                fields[1] += 1  # cannot establish ownership of this name
            return os.stat_result(fields)
        return st

    try:
        with monkeypatch.context() as patch:
            patch.setattr(os, "stat", projected)
            with pytest.raises(JobUnavailable):
                await service.preview("60d")
            data = {"result": {"fixture": True}}
            if temp_state == "new":
                assert not path.exists()
                await process_event_data(data, store, "session", "during")
                assert "$blob_ref" in data["result"]
            else:
                assert path.read_bytes() == (b"existing scratch" if temp_state == "preexisting" else b"")
                with pytest.raises(r.UnsafeMetadataDirectory):
                    await process_event_data(data, store, "session", "during")
                assert data["result"] == {"fixture": True}
        assert service.status()["state"] == "completed"  # no replacement UUID
        assert {
            k: v for k, v in _metadata_state(tmp_path).items()
            if k not in {path.name, "preview-inventory.sqlite3"}
        } == {k: v for k, v in before.items() if k != "preview-inventory.sqlite3"}
        assert await store.write("session", "old", {}) == "ci-blob://session/old"
        with pytest.raises(r.BlobExpiredError):
            await store.read("ci-blob://session/old")
        uri = await store.write("session", "after", {"fixture": True})
        assert await store.read(uri) == {"fixture": True}
    finally:
        await service.close()


def test_metadata_stage_collision_is_not_adopted_or_removed(tmp_path, monkeypatch):
    token = r.uuid.uuid4()
    existing = tmp_path / f"{r.METADATA}.init-{token.hex}"
    existing.mkdir()
    marker = existing / "keep"
    marker.touch()
    monkeypatch.setattr(r.uuid, "uuid4", lambda: token)
    with r.Root(tmp_path) as root, pytest.raises(FileExistsError):
        r._ensure_metadata(root)
    assert marker.is_file() and not (tmp_path / r.METADATA).exists()


def _preview_data_state(root: Path) -> dict:
    """Ignore checkpoint metadata, not changes to payloads, directories or lock."""
    return {
        str(p.relative_to(root)): (
            r.fingerprint(p.stat()),
            p.read_bytes() if p.is_file() else None,
        )
        for p in root.rglob("*")
        if p.relative_to(root).parts[0] != r.METADATA
    }


def _assert_preview_only_checkpoint(root: Path, before: dict) -> dict:
    assert _preview_data_state(root) == before
    directory = root / r.METADATA
    # No expiry DB, rollback journal, payload copies or leftover temporary file.
    assert {str(p.relative_to(directory)) for p in directory.rglob("*")} == {
        PREVIEW_SNAPSHOT, "preview-inventory.sqlite3"
    }
    checkpoint = directory / PREVIEW_SNAPSHOT
    assert checkpoint.stat().st_mode & 0o077 == 0
    saved = json.loads(checkpoint.read_text())
    assert saved["confirmed"] is False and saved["report"]["deleted"] == 0
    return saved


def _preview_identity(job: dict) -> dict:
    return {
        key: job[key]
        for key in (
            "id",
            "older_than",
            "cutoff_ns",
            "preview_started_ns",
            "preview_deadline_ns",
        )
    }


@pytest.fixture
def preview_tree(tmp_path):
    root = tmp_path / "root"
    for session in range(3):
        for key in range(25):
            payload(root, f"old-{key}", f"s{session}")
        for key in range(3):
            recent = payload(root, f"recent-{key}", f"s{session}")
            now = time.time_ns()
            os.utime(recent, ns=(now, now))
    # Service initialization owns creation of the lifetime lock, not preview.
    with r.RootLock(root):
        pass
    return root, _preview_data_state(root)


def _crash_preview_after_window(root: Path, *, completed_session: bool = False) -> dict:
    """Exit the real child only AFTER a nonempty scan window is checkpointed."""
    code = """
import asyncio, json, os, sys
from context_intelligence_server import blob_retention as r, retention_service as rs
rs.NEW_PREVIEW_PROTOCOL = rs.PREVIEW_VERSION

rs.PREVIEW_CHECKPOINT_SECONDS = 0
scan = r.scan_window
def bounded(*args, **kwargs):
    return scan(*args, **kwargs, max_entries=11, max_candidates=5, budget_ns=10**9)
r.scan_window = bounded
checkpoint = rs.RetentionService._checkpoint_preview
def crash(self):
    checkpoint(self)
    completed = sys.argv[2] != "completed" or (
        self._progress.completed and self.report.files > self._progress.report.files
    )
    if self.job["windows"] and self.report.files and not self._cursor.done and completed:
        os._exit(73)
rs.RetentionService._checkpoint_preview = crash

async def main():
    service = await rs.RetentionService.open(sys.argv[1])
    job = await service.preview("30d")
    print(json.dumps(job), flush=True)
    await service.task
    raise AssertionError("Preview completed without hitting the crash boundary")
asyncio.run(main())
"""
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            code,
            str(root),
            "completed" if completed_session else "window",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=8,
    )
    assert child.returncode == 73, child.stdout + child.stderr
    return json.loads(child.stdout)


@pytest.mark.parametrize("changed_mount", [False, True], ids=["same-mount", "new-mount"])
async def test_real_process_preview_crash_resumes_checkpoint(
    preview_tree, monkeypatch, changed_mount
):
    root, before = preview_tree
    admitted = await asyncio.to_thread(
        _crash_preview_after_window, root, completed_session=changed_mount
    )
    saved = _assert_preview_only_checkpoint(root, before)
    assert saved["state"] == "previewing" and saved["windows"] > 0
    assert 0 < saved["report"]["files"] < 75 and not saved["cursor"]["done"]
    assert saved["cursor"]["session_cookie"] == saved["cursor"]["root_cookie"] == 0
    assert saved["mount"] is not None
    assert _preview_identity(saved) == _preview_identity(admitted)

    if changed_mount:
        monkeypatch.setattr(
            RetentionService,
            "_mount_token",
            staticmethod(lambda fd: "fixture-replacement-mount"),
        )
    service = await RetentionService.open(root, resume=False)
    scans = []
    scan = r.scan_window

    def continued(path, cursor, report, started, **kwargs):
        scans.append((json.loads(json.dumps(asdict(cursor))), asdict(report), started))
        return scan(path, cursor, report, started, **kwargs)

    def forbidden(*args, **kwargs):
        pytest.fail("An unconfirmed recovered preview attempted deletion or recovery")

    monkeypatch.setattr(r, "scan_window", continued)
    monkeypatch.setattr(r, "apply_batch", forbidden)
    monkeypatch.setattr(r, "recovery_page", forbidden)
    try:
        restored = service.status(saved["id"])
        assert _preview_identity(restored) == _preview_identity(saved)
        assert service.task is None and restored["state"] == "previewing"
        expected_report = saved["report"]
        expected_cursor = json.loads(json.dumps(asdict(service._cursor)))
        assert expected_cursor["root_cookie"] == expected_cursor["session_cookie"] == 0
        assert restored["windows"] == saved["windows"]
        if changed_mount:
            completed = saved["progress"]["report"]["samples"][0].split("/")[2]
            blobs = r.Root.blobs

            def unvisited(self, session):
                assert session != completed, "A completed session was needlessly replayed"
                return blobs(self, session)

            monkeypatch.setattr(r.Root, "blobs", unvisited)
        assert restored["report"] == expected_report
        service.resume_preview()
        await finish(service)
        final = service.status(saved["id"])
        assert scans[0] == (
            expected_cursor,
            expected_report,
            saved["preview_started_ns"],
        )
        assert _preview_identity(final) == _preview_identity(saved)
        assert final["state"] == "ready" and final["confirmed"] is False
        assert final["windows"] > restored["windows"]
        assert final["report"]["files"] == 75 and final["report"]["retained"] == 9
        assert final["report"]["logical_bytes"] == 75 * len(b'{"value":1}')
        assert final["report"]["allocated_bytes"] == sum(
            p.stat().st_blocks * 512 for p in root.glob("*/blobs/old-*.json")
        )
        assert all(
            final["report"][key] == 0
            for key in ("deleted", "errors", "changed", "skipped")
        )
        assert final["recovery_rows"] == 0
        assert len(final["report"]["samples"]) == 5
        assert _assert_preview_only_checkpoint(root, before)["state"] == "ready"
    finally:
        await service.close()


async def test_preview_progress_cap_does_not_limit_scan(preview_tree, monkeypatch):
    root, before = preview_tree
    monkeypatch.setattr(r, "PREVIEW_SESSION_LIMIT", 1)
    service = await RetentionService.open(root)
    try:
        job = await ready(service)
        saved = _assert_preview_only_checkpoint(root, before)
        assert saved["report"]["files"] == 75 and saved["report"]["retained"] == 9
        assert saved["progress"]["report"]["files"] == 25
        assert saved["progress"]["baseline"] is None
        assert (root / r.METADATA / PREVIEW_SNAPSHOT).stat().st_size <= (
            retention_service.PREVIEW_SNAPSHOT_LIMIT
        )
    finally:
        await service.close()

    reopened = await RetentionService.open(root)
    try:
        assert reopened.status(job)["report"] == saved["report"]
        assert reopened.task is None
    finally:
        await reopened.close()


def test_preview_checkpoint_reuses_one_bounded_staging_file(tmp_path, monkeypatch):
    service = RetentionService(tmp_path)
    # This exercises the real writer and exact encoded-size check, independent
    # of the particular report fields in a valid checkpoint.
    cap = 1_048_576
    envelope = {"version": retention_service.PREVIEW_VERSION, "pad": ""}
    overhead = len(json.dumps(envelope, separators=(",", ":")).encode())
    envelope["pad"] = "a" * (cap - overhead)
    service._persist(envelope)
    metadata = tmp_path / r.METADATA
    current = metadata / PREVIEW_SNAPSHOT
    original = current.read_bytes()
    assert len(original) == cap

    def interrupted_replace(*args, **kwargs):
        raise OSError("fixture interruption before replacement")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", interrupted_replace)
        for fill in ("b", "c", "d"):
            envelope["pad"] = fill * (cap - overhead)
            with pytest.raises(OSError, match="before replacement"):
                service._persist(envelope)
            assert current.read_bytes() == original
            assert {p.name: p.stat().st_size for p in metadata.iterdir()} == {
                PREVIEW_SNAPSHOT: cap,
                "current-preview.tmp": cap,
            }

    staged = metadata / "current-preview.tmp"
    staged_bytes = staged.read_bytes()
    with pytest.raises(r.RetentionError, match="exceeds size limit"):
        service._persist({**envelope, "pad": envelope["pad"] + "!"})
    assert current.read_bytes() == original and staged.read_bytes() == staged_bytes
    service._persist(envelope)
    assert current.read_bytes() == staged_bytes and not staged.exists()


@pytest.mark.parametrize("action", ["shutdown", "cancel"])
async def test_preview_shutdown_handoff_or_explicit_cancel_is_durable(
    preview_tree, monkeypatch, action
):
    root, before = preview_tree
    service = await RetentionService.open(root)
    entered, release = threading.Event(), threading.Event()
    scan = r.scan_window

    def held(*args, **kwargs):
        items = scan(*args, **kwargs)
        if items and not entered.is_set():
            entered.set()
            assert release.wait(5)
        return items

    monkeypatch.setattr(r, "scan_window", held)
    stopping = None
    try:
        admitted = await service.preview("30d")
        await until(entered.is_set)
        stopping = asyncio.create_task(
            service.close() if action == "shutdown" else service.cancel(admitted["id"])
        )
        await until(
            lambda: not service.accepting
            if action == "shutdown"
            else service.cancel_requested.is_set()
        )
        assert not stopping.done(), (
            "An admitted window must finish before acknowledgement"
        )
        assert await asyncio.to_thread(external_lock, root) == 7
        release.set()
        await stopping
        await service.close()
    finally:
        release.set()
        if stopping is not None:
            await stopping
        await service.close()
    saved = _assert_preview_only_checkpoint(root, before)
    assert saved["state"] == ("previewing" if action == "shutdown" else "cancelled")
    if action == "shutdown":
        # Stopping must not start a checkpoint write. The first scan window
        # is not yet due for a periodic save, so restart uses initial state.
        assert saved["windows"] == saved["report"]["files"] == 0
    else:
        assert saved["windows"] > 0 and 0 < saved["report"]["files"] < 75
    assert _preview_identity(saved) == _preview_identity(admitted)
    assert "expires_ns" not in saved and not saved["cursor"]["done"]
    assert await asyncio.to_thread(external_lock, root) == 0

    reopened = await RetentionService.open(root)
    try:
        assert _preview_identity(reopened.status()) == _preview_identity(saved)
        if action == "shutdown":
            await finish(reopened)
            final = reopened.status(saved["id"])
            assert final["state"] == "ready"
            assert final["report"]["files"] == 75 and final["report"]["retained"] == 9
        else:
            assert reopened.task is None
            reopened.resume_preview()
            assert reopened.task is None
            final = reopened.status(saved["id"])
            assert final["state"] == "cancelled"
            assert final["windows"] == saved["windows"]
            assert final["report"] == saved["report"]
            with pytest.raises(JobConflict):
                await reopened.start(saved["id"], "prune")
        _assert_preview_only_checkpoint(root, before)
    finally:
        await reopened.close()


async def test_ready_preview_restart_keeps_expiry_and_cancel_does_not_resurrect(
    preview_tree,
):
    root, before = preview_tree
    service = await RetentionService.open(root)
    try:
        job = await ready(service)
        initial = service.status(job)
    finally:
        await service.close()
    checkpoint = (root / r.METADATA / PREVIEW_SNAPSHOT).read_bytes()

    reopened = await RetentionService.open(root)
    try:
        assert reopened.status(job) == initial
        assert reopened.task is None
        remaining = (initial["expires_ns"] - time.time_ns()) / 10**9
        assert 0 < reopened._ready_deadline - time.monotonic() <= remaining + 0.1
        assert (root / r.METADATA / PREVIEW_SNAPSHOT).read_bytes() == checkpoint
        with pytest.raises(JobConflict, match="confirmation"):
            await reopened.start(job, "yes")
        assert (await reopened.cancel(job))["state"] == "cancelled"
        assert _assert_preview_only_checkpoint(root, before)["state"] == "cancelled"
    finally:
        await reopened.close()
    cancelled = (root / r.METADATA / PREVIEW_SNAPSHOT).read_bytes()

    final_service = await RetentionService.open(root)
    try:
        final = final_service.status(job)
        assert final["state"] == "cancelled" and final_service.task is None
        assert _preview_identity(final) == _preview_identity(initial)
        assert final["expires_ns"] == initial["expires_ns"]
        with pytest.raises(JobConflict):
            await final_service.start(job, "prune")
        assert (root / r.METADATA / PREVIEW_SNAPSHOT).read_bytes() == cancelled
        _assert_preview_only_checkpoint(root, before)
    finally:
        await final_service.close()


@pytest.mark.parametrize("release_writes", [False, True])
async def test_preview_leaves_legacy_snapshot_unchanged(tmp_path, release_writes):
    await _completed_root(tmp_path)
    old = payload(tmp_path, "another")
    meta = tmp_path / r.METADATA
    legacy = meta / SNAPSHOT
    previous = legacy.read_bytes()
    previous_id = json.loads(previous)["id"]
    service = await RetentionService.open(tmp_path)
    try:
        job = await ready(service)
        status = service.status(job)
        saved = json.loads((meta / PREVIEW_SNAPSHOT).read_bytes())
        assert saved["confirmed_base_sha256"] == hashlib.sha256(previous).hexdigest()
        assert "confirmed_base_sha256" not in status
        assert legacy.read_bytes() == previous
    finally:
        await service.close()
    if release_writes:
        # Preserve the legacy schema/UUID but change its durable state.
        _rewrite_snapshot(tmp_path, state="interrupted")
    reopened = await RetentionService.open(tmp_path)
    try:
        if release_writes:
            assert reopened.status(previous_id)["state"] == "interrupted"
            with pytest.raises(JobNotFound):
                reopened.status(job)
        else:
            assert reopened.status(job) == status
            assert (await reopened.cancel(job))["state"] == "cancelled"
            assert legacy.read_bytes() == previous
        assert old.is_file()
        assert reopened.task is None
    finally:
        await reopened.close()


@pytest.mark.parametrize("conflict", [False, True])
async def test_prerelease_preview_migration(preview_tree, conflict):
    root, before = preview_tree
    service = await RetentionService.open(root)
    try:
        job = await ready(service)
        status = service.status(job)
    finally:
        await service.close()
    sidecar = root / r.METADATA / PREVIEW_SNAPSHOT
    legacy = sidecar.with_name(SNAPSHOT)
    saved = json.loads(sidecar.read_bytes())
    del saved["confirmed_base_sha256"]
    legacy.write_text(json.dumps(saved))
    legacy.chmod(0o600)
    original = legacy.read_bytes()
    if conflict:
        with pytest.raises(r.RetentionError, match="Conflicting retention checkpoints"):
            await RetentionService.open(root)
        assert legacy.read_bytes() == original and sidecar.is_file()
    else:
        sidecar.unlink()
        reopened = await RetentionService.open(root)
        try:
            assert reopened.status(job) == status
            assert reopened.task is None
            assert not legacy.exists()
            assert sidecar.read_bytes() == original
            _assert_preview_only_checkpoint(root, before)
        finally:
            await reopened.close()


@pytest.mark.parametrize("replaced", [False, True], ids=["before-replace", "after-replace"])
async def test_failed_confirmation_never_deletes_or_publishes_consent(tmp_path, monkeypatch, replaced):
    old = payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    app = FastAPI()
    app.state.retention_service = service
    app.include_router(router)
    app.dependency_overrides[require_admin] = lambda: None
    legacy = tmp_path / r.METADATA / SNAPSHOT
    preview = legacy.with_name(PREVIEW_SNAPSHOT)
    try:
        job = await ready(service)
        original = preview.read_bytes()
        replace = os.replace
        sync = os.fsync

        def uncertain_replace(src, dst, **kwargs):
            if dst == SNAPSHOT:
                raise OSError("injected before confirm replacement")
            replace(src, dst, **kwargs)

        def uncertain_sync(fd):
            if legacy.exists():
                raise OSError("injected after confirm replacement")
            sync(fd)

        with monkeypatch.context() as patch:
            if replaced:
                patch.setattr(os, "fsync", uncertain_sync)
            else:
                patch.setattr(os, "replace", uncertain_replace)
            url = f"/admin/blobs/prune/{job}"
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(f"{url}/start", json={"confirmation": "prune"})
                assert response.status_code == 503
                assert (await client.get(url)).status_code == 503
                assert (
                    await client.post("/admin/blobs/prune/recover")
                ).status_code == 409
            with pytest.raises(JobUnavailable):
                await service.preview("30d")
        assert legacy.exists() == replaced
        assert legacy.with_suffix(".tmp").exists() != replaced
        assert preview.read_bytes() == original
        assert old.is_file() and not legacy.with_name(r.DATABASE).exists()
    finally:
        await service.close()
    reopened = await RetentionService.open(tmp_path)
    try:
        status = reopened.status(job)
        assert status["state"] == ("interrupted" if replaced else "ready")
        assert status["confirmed"] is replaced
        assert reopened.task is None
        assert old.is_file() and not legacy.with_name(r.DATABASE).exists()
    finally:
        await reopened.close()


@pytest.mark.parametrize("replaced", [False, True], ids=["before-replace", "after-replace"])
async def test_preview_cancel_io_error_is_not_an_acknowledgement(preview_tree, monkeypatch, replaced):
    root, before = preview_tree
    service = await RetentionService.open(root)
    app = FastAPI()
    app.state.retention_service = service
    app.include_router(router)
    app.dependency_overrides[require_admin] = lambda: None
    try:
        job = await ready(service)
        save = service._save_preview

        def uncertain(*args):
            if replaced:
                save(*args)
            raise OSError("injected checkpoint failure")

        url = f"/admin/blobs/prune/{job}"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            with monkeypatch.context() as patch:
                patch.setattr(service, "_save_preview", uncertain)
                assert (await client.post(f"{url}/cancel")).status_code == 503
                assert (await client.get(url)).json()["state"] == "ready"
                assert (await client.post(
                    f"{url}/start", json={"confirmation": "prune"}
                )).status_code == 409
                assert _assert_preview_only_checkpoint(root, before)["state"] == (
                    "cancelled" if replaced else "ready"
                )
            response = await client.post(f"{url}/cancel")
            assert response.status_code == 202
            assert response.json()["state"] == "cancelled"
    finally:
        await service.close()
    reopened = await RetentionService.open(root)
    try:
        assert reopened.status(job)["state"] == "cancelled"
        assert reopened.task is None
        _assert_preview_only_checkpoint(root, before)
    finally:
        await reopened.close()


@pytest.mark.parametrize(
    "fault, failures, attempts",
    [
        (errno.EAGAIN, 1, 2),
        (errno.EAGAIN, 3, 4),
        (errno.EAGAIN, 9, 9),
        (errno.EIO, 1, 1),
    ],
)
async def test_preview_root_stat_after_progress(
    preview_tree, monkeypatch, caplog, fault, failures, attempts
):
    root, before = preview_tree
    service = await RetentionService.open(root)
    real_stat = os.stat
    root_entry_stat = r._root_entry_stat
    inside = False
    reads = []

    def scoped_stat(*args, **kwargs):
        nonlocal inside
        inside = True
        try:
            return root_entry_stat(*args, **kwargs)
        finally:
            inside = False

    def inject(name, *args, **kwargs):
        if (
            inside
            and name in ("s0", "s1", "s2")
            and kwargs.get("dir_fd") is not None
            and service._progress.completed
            and service._progress.key(name) not in service._progress.completed
            and (not reads or reads[0][0] == name)
        ):
            reads.append((name, service._cursor.root_cookie))
            if len(reads) <= failures:
                raise OSError(fault, "private detail")
        return real_stat(name, *args, **kwargs)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(os, "stat", inject)
            patch.setattr(r, "_root_entry_stat", scoped_stat)
            admitted = await service.preview("30d")
            await finish(service)
        status = service.status(admitted["id"])
        saved = _assert_preview_only_checkpoint(root, before)
        assert len(reads) == attempts and len(set(reads)) == 1
        assert _preview_identity(saved) == _preview_identity(admitted)
        if attempts > failures:
            assert saved["state"] == status["state"] == "ready"
            assert status["report"]["files"] == 75
            assert status["report"]["retained"] == 9
        else:
            assert saved["state"] == status["state"] == "failed"
            assert service._cursor.root_cookie == reads[0][1]
            assert f"stage=scan errno={fault}" in caplog.text
            assert "private detail" not in caplog.text + status["error"]
    finally:
        await service.close()


@pytest.mark.parametrize(
    "stage, method",
    [("validation", "_validate_preview"), ("periodic_checkpoint", "_checkpoint_preview")],
)
async def test_primary_preview_failure_stage(
    preview_tree, monkeypatch, caplog, stage, method
):
    root, before = preview_tree
    service = await RetentionService.open(root)

    def fail():
        raise BlockingIOError(errno.EAGAIN, "private detail")

    try:
        monkeypatch.setattr(retention_service, "PREVIEW_CHECKPOINT_SECONDS", 0)
        monkeypatch.setattr(service, method, fail)
        await service.preview("30d")
        await finish(service)
        assert _assert_preview_only_checkpoint(root, before)["state"] == "failed"
        assert f"stage={stage} errno={errno.EAGAIN}" in caplog.text
        assert "private detail" not in caplog.text
    finally:
        await service.close()


async def test_preview_ready_checkpoint_retries_transient_eagain(
    preview_tree, monkeypatch, caplog
):
    root, before = preview_tree
    entered, release = threading.Event(), threading.Event()
    scan = r.scan_window

    def held(*args, **kwargs):
        result = scan(*args, **kwargs)
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
        return result

    monkeypatch.setattr(r, "scan_window", held)
    service = await RetentionService.open(root)
    try:
        admitted = await service.preview("30d")
        assert await asyncio.to_thread(entered.wait, 5)
        real_open = os.open
        attempts = 0

        def fail_once(name, *args, **kwargs):
            nonlocal attempts
            if name == "current-preview.tmp" and attempts == 0:
                attempts += 1
                raise BlockingIOError(
                    errno.EAGAIN, "injected transient checkpoint error"
                )
            return real_open(name, *args, **kwargs)

        monkeypatch.setattr(os, "open", fail_once)
        with caplog.at_level(logging.WARNING, logger=retention_service.__name__):
            release.set()
            await finish(service)

        status = service.status(admitted["id"])
        assert attempts == 1
        assert status["state"] == "ready" and status["confirmed"] is False
        assert status["report"]["deleted"] == 0
        assert _assert_preview_only_checkpoint(root, before)["state"] == "ready"
        messages = [record.message for record in caplog.records]
        assert any(
            "retention_checkpoint_io_retry kind=preview step=open_staging "
            "attempt=1 errno=" + str(errno.EAGAIN) in message
            for message in messages
        )
        assert not any(
            "retention_checkpoint_io_failed" in message for message in messages
        )
    finally:
        release.set()
        await service.close()


@pytest.mark.parametrize(
    "scan_error", [False, True], ids=["ready-save", "scan-error-save"]
)
async def test_persistent_preview_checkpoint_eagain_fails_closed_with_safe_diagnostics(
    preview_tree, monkeypatch, caplog, scan_error
):
    root, before = preview_tree
    entered, release = threading.Event(), threading.Event()
    scan = r.scan_window

    def held(*args, **kwargs):
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
            if scan_error:
                raise r.RetentionError("injected scan failure")
        return scan(*args, **kwargs)

    monkeypatch.setattr(r, "scan_window", held)
    service = await RetentionService.open(root)
    try:
        admitted = await service.preview("30d")
        assert await asyncio.to_thread(entered.wait, 5)
        real_open = os.open
        attempts = 0

        def always_busy(name, *args, **kwargs):
            nonlocal attempts
            if name == "current-preview.tmp":
                attempts += 1
                raise BlockingIOError(errno.EAGAIN, "injected checkpoint error")
            return real_open(name, *args, **kwargs)

        monkeypatch.setattr(os, "open", always_busy)
        with caplog.at_level(logging.WARNING, logger=retention_service.__name__):
            release.set()
            await finish(service)

        status = service.status(admitted["id"])
        expected_prior_state = "failed" if scan_error else "ready"
        assert attempts == retention_service.CHECKPOINT_WRITE_ATTEMPTS
        assert status["state"] == "failed" and status["confirmed"] is False
        assert status["phase"] == "scan" and status["report"]["deleted"] == 0
        assert status["error"] == (
            "Checkpoint failed: Filesystem/ledger failure (BlockingIOError)"
        )
        with pytest.raises(JobConflict):
            await service.start(admitted["id"], "prune")
        saved = _assert_preview_only_checkpoint(root, before)
        assert saved["id"] == admitted["id"] and saved["state"] == "previewing"

        messages = [
            record.message
            for record in caplog.records
            if record.name == retention_service.__name__
        ]
        assert any(
            "retention_checkpoint_io_failed kind=preview step=open_staging "
            f"attempt={retention_service.CHECKPOINT_WRITE_ATTEMPTS} "
            f"error=BlockingIOError errno={errno.EAGAIN}" in message
            for message in messages
        )
        assert any(
            "retention_preview_checkpoint_failed "
            f"pre_checkpoint_state={expected_prior_state} "
            f"pre_checkpoint_error={'RetentionError' if scan_error else 'none'} "
            "pre_checkpoint_errno=unknown "
            "checkpoint_error=BlockingIOError "
            f"checkpoint_errno={errno.EAGAIN}" in message
            for message in messages
        )
        assert str(root) not in "\n".join(messages)
        assert "injected" not in "\n".join(messages)

        # A replacement process recovers the last durable unconfirmed preview;
        # it does not adopt the in-memory failed state or infer confirmation.
        identity = _preview_identity(admitted)
        monkeypatch.setattr(os, "open", real_open)
        await service.close()
        reopened = await RetentionService.open(root)
        try:
            restored = reopened.status(admitted["id"])
            assert restored["state"] == "previewing"
            assert restored["confirmed"] is False
            assert _preview_identity(restored) == identity
            await finish(reopened)
            recovered = reopened.status(admitted["id"])
            assert recovered["state"] == "ready"
            assert recovered["confirmed"] is False
            assert _preview_identity(recovered) == identity
            assert recovered["report"]["deleted"] == 0
            with pytest.raises(JobConflict, match="confirmation"):
                await reopened.start(admitted["id"], "yes")
            assert _assert_preview_only_checkpoint(root, before)["state"] == "ready"
        finally:
            await reopened.close()
    finally:
        release.set()
        await service.close()


@pytest.mark.parametrize("phase", ["previewing", "ready"])
async def test_expired_preview_restart_does_not_renew_budget_or_scan(
    preview_tree, monkeypatch, phase
):
    root, before = preview_tree
    if phase == "previewing":
        await asyncio.to_thread(_crash_preview_after_window, root)
    else:
        service = await RetentionService.open(root)
        try:
            await ready(service)
        finally:
            await service.close()
    saved = _assert_preview_only_checkpoint(root, before)
    expired_ns = (
        saved["preview_deadline_ns"] if phase == "previewing" else saved["expires_ns"]
    )
    # Advance this module's wall clock only, without sleeps or changing host time.
    monkeypatch.setattr(
        retention_service,
        "time",
        SimpleNamespace(time_ns=lambda: expired_ns + 1, monotonic=time.monotonic),
    )

    def forbidden(*args, **kwargs):
        pytest.fail("An expired preview must not scan or delete on restart")

    monkeypatch.setattr(r, "scan_window", forbidden)
    monkeypatch.setattr(r, "apply_batch", forbidden)
    for _ in range(2):
        reopened = await RetentionService.open(root)
        try:
            status = reopened.status(saved["id"])
            expected = "failed" if phase == "previewing" else "cancelled"
            assert status["state"] == expected and reopened.task is None
            assert _preview_identity(status) == _preview_identity(saved)
            assert status.get("expires_ns") == saved.get("expires_ns")
            assert status["windows"] == saved["windows"]
            assert status["report"] == saved["report"]
            with pytest.raises(JobConflict):
                await reopened.start(saved["id"], "prune")
            assert _assert_preview_only_checkpoint(root, before)["state"] == expected
        finally:
            await reopened.close()


@pytest.mark.parametrize("corrupt", [False, True], ids=["interrupted", "corrupt"])
async def test_server_starts_and_answers_while_preview_checkpoint_read_is_blocked(
    preview_tree, tmp_path, monkeypatch, corrupt
):
    from context_intelligence_server import main

    root, before = preview_tree
    admitted = await asyncio.to_thread(_crash_preview_after_window, root)
    if corrupt:
        (root / r.METADATA / PREVIEW_SNAPSHOT).write_text("{")
    app = FastAPI()
    app.state.settings = SimpleNamespace(
        blob_path=str(root), stateful_root=lambda: tmp_path / "state"
    )
    app.add_api_route("/status", main.get_status)
    app.include_router(router)
    app.dependency_overrides[require_admin] = lambda: None
    entered, release = threading.Event(), threading.Event()
    coord = await asyncio.to_thread(coordinator_for, root)
    metadata_identity = r._identity((root / r.METADATA).stat())
    open_file = os.open
    store = AsyncDiskBlobStore(root)

    def blocked_open(name, flags, mode=0o777, *, dir_fd=None):
        fd = open_file(name, flags, mode, dir_fd=dir_fd)
        if (
            name == PREVIEW_SNAPSHOT
            and dir_fd is not None
            and r._identity(os.fstat(dir_fd)) == metadata_identity
        ):
            try:
                # Pause at the real checkpoint open, INSIDE _load's lease,
                # with the descriptor open but no checkpoint bytes read yet.
                with coord.condition:
                    assert coord.readers == 1 and not coord.writer
                entered.set()
                assert release.wait(10), "test did not release checkpoint reader"
            except BaseException:
                os.close(fd)
                raise
        return fd

    @asynccontextmanager
    async def local_core_lifespan(_app):
        # Run the real outer server lifespan without starting external services.
        yield

    monkeypatch.setattr(os, "open", blocked_open)
    monkeypatch.setattr(main, "_server_lifespan", local_core_lifespan)
    lifespan = main.lifespan(app)
    startup = asyncio.create_task(lifespan.__aenter__())
    try:
        # Synchronous loading would leave startup stuck here.
        await asyncio.wait_for(asyncio.shield(startup), 5)
        await until(entered.is_set)
        url = f"/admin/blobs/prune/{admitted['id']}"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            async with asyncio.timeout(5):
                assert (await client.get("/status")).status_code == 200
                assert (await client.get(url)).status_code == 503
                preview = await client.post(
                    "/admin/blobs/prune", json={"older_than": "30d"}
                )
                assert preview.status_code == 503
                start = await client.post(f"{url}/start", json={"confirmation": "prune"})
                assert start.status_code == 503
                assert (await client.post(f"{url}/cancel")).status_code == 503
                uri = await store.write(
                    "live", "during-checkpoint-read", {"fixture": True}
                )
                assert uri == "ci-blob://live/during-checkpoint-read"
                assert await store.read(uri) == {"fixture": True}
            service = app.state.retention_service
            assert service._coordinator is coord
            assert service._recovery_task is not None
            assert not service._recovery_task.done()
            with coord.condition:
                assert coord.readers == 1 and not coord.writer
            assert not release.is_set()
            release.set()
            await service._recovery_task
            if corrupt:
                assert (await client.get(url)).status_code == 503
                assert service.task is None
            else:
                await finish(service)
                response = await client.get(url)
                assert response.status_code == 200
                assert _preview_identity(response.json()) == _preview_identity(admitted)
                assert response.json()["state"] == "ready"
            assert (await client.get("/status")).status_code == 200
        # Only the proof's separate session is removed; keep the original
        # payload/directory/lock fingerprint assertion unchanged.
        assert await store.delete_session("live") == 1
        assert _preview_data_state(root) == before
    finally:
        release.set()
        await startup
        await lifespan.__aexit__(None, None, None)


@pytest.mark.parametrize("checkpoint", [SNAPSHOT, PREVIEW_SNAPSHOT])
async def test_checkpoint_only_eacces_does_not_block_blob_writes(
    tmp_path, monkeypatch, checkpoint
):
    root = tmp_path / "root"
    await _completed_root(root)
    before = _metadata_state(root)
    metadata_identity = r._identity((root / r.METADATA).stat())
    service = await RetentionService.open(root, defer_load=True)
    store = AsyncDiskBlobStore(root)
    open_file = os.open
    denied = []

    def checkpoint_denied(name, flags, mode=0o777, *, dir_fd=None):
        if (
            name == checkpoint
            and dir_fd is not None
            and r._identity(os.fstat(dir_fd)) == metadata_identity
        ):
            denied.append(name)
            raise PermissionError(errno.EACCES, "fixture checkpoint denied", name)
        return open_file(name, flags, mode, dir_fd=dir_fd)

    try:
        with monkeypatch.context() as patch:
            # Deny checkpoint opens only, not metadata traversal/stat or SQLite.
            patch.setattr(os, "open", checkpoint_denied)
            service.start_recovery()
            assert service._recovery_task is not None
            await asyncio.wait_for(service._recovery_task, 5)
            assert denied == [checkpoint]
            assert not service._loaded and service.task is None
            with pytest.raises(JobUnavailable, match="could not be recovered"):
                service.status()
            with pytest.raises(JobUnavailable):
                await service.preview("30d")

            async with asyncio.timeout(5):
                uri = await store.write(
                    "live", "after-checkpoint-denial", {"fixture": True}
                )
                assert uri == "ci-blob://live/after-checkpoint-denial"
                assert await store.read(uri) == {"fixture": True}
                # The authoritative ledger remains readable and still prevents
                # replay from rehydrating an expired payload.
                expired = "ci-blob://session/old"
                with r.Root(root) as opened, r.Ledger(opened) as ledger:
                    assert ledger.db is not None and ledger.contains(expired)
                assert await store.write("session", "old", {"replayed": True}) == expired
                with pytest.raises(r.BlobExpiredError):
                    await store.read(expired)
                assert not store.blob_path("session", "old").exists()
            assert denied == [checkpoint]
            assert _metadata_state(root) == before
    finally:
        await service.close()


def _checkpoint_recovery_app(
    service: RetentionService,
) -> tuple[FastAPI, BearerTokenMiddleware]:
    """Exercise the normal static admin gate, not a dependency override."""
    app = FastAPI()
    app.include_router(router)
    app.state.auth_mode = "static"
    app.state.admin_api_key_configured = True
    app.state.retention_service = service
    wrapped = BearerTokenMiddleware(
        app,
        keystore={hashlib.sha256(b"fixture-data").hexdigest(): "test"},
        admin_api_key_digest=hashlib.sha256(b"fixture-admin").hexdigest(),
    )
    return app, wrapped


async def _seed_recovery_checkpoint(root: Path, phase: str) -> dict:
    """Persist a real checkpoint without ever invoking confirmed deletion."""
    service = await RetentionService.open(root)
    try:
        if phase == "previewing":
            # preview() commits admission before scheduling its first scan.
            # Immediate close hands that checkpoint off without a scan window.
            saved = await service.preview("30d")
        else:
            job = await ready(service)
            if phase == "confirmed":
                assert service.job is not None
                service.job.update(confirmed=True, state="running")
                await service._work(service._save, exclusive=True)
            saved = service.status(job)
    finally:
        await service.close()
    name = SNAPSHOT if phase == "confirmed" else PREVIEW_SNAPSHOT
    assert json.loads((root / r.METADATA / name).read_bytes())["state"] == (
        "running" if phase == "confirmed" else phase
    )
    return saved


@pytest.mark.parametrize("checkpoint", [SNAPSHOT, PREVIEW_SNAPSHOT])
@pytest.mark.parametrize("phase", ["previewing", "ready", "confirmed"])
async def test_admin_checkpoint_recover_retries_only_read_and_keeps_job(
    preview_tree, monkeypatch, caplog, checkpoint, phase
):
    root, before = preview_tree
    saved = await _seed_recovery_checkpoint(root, phase)
    metadata_before = _metadata_state(root)
    service = await RetentionService.open(root, defer_load=True)
    app, wrapped = _checkpoint_recovery_app(service)
    entered, release, repaired = (
        threading.Event(), threading.Event(), threading.Event()
    )
    metadata_identity = r._identity((root / r.METADATA).stat())
    open_file = os.open
    reads = []
    forbidden_calls = []

    def denied_then_held(name, flags, mode=0o777, *, dir_fd=None):
        selected = (
            name == checkpoint
            and dir_fd is not None
            and r._identity(os.fstat(dir_fd)) == metadata_identity
        )
        if selected:
            reads.append(name)
            if not repaired.is_set():
                # Neither this arbitrary message nor filename belongs in logs.
                raise PermissionError(
                    errno.EACCES, "fixture-private-error-" + "x" * 4096,
                    "/fixture-private-path/checkpoint",
                )
            entered.set()
            assert release.wait(10), "test did not release recovery reader"
        return open_file(name, flags, mode, dir_fd=dir_fd)

    def forbidden(*args, **kwargs):
        forbidden_calls.append(True)
        raise AssertionError("Checkpoint recovery must not authorize deletion or a UUID")

    try:
        monkeypatch.setattr(os, "open", denied_then_held)
        service.start_recovery()
        failed_task = service._recovery_task
        assert failed_task is not None
        await asyncio.wait_for(failed_task, 5)
        assert reads == [checkpoint] and not service._loaded
        messages = [
            record.getMessage() for record in caplog.records
            if record.name == retention_service.__name__
        ]
        assert len(messages) == 1
        diagnostic = messages[0]
        assert f"operation=read_checkpoint component={checkpoint}" in diagnostic
        assert f"reason=filesystem errno={errno.EACCES}" in diagnostic
        assert len(diagnostic) < 256
        assert "fixture-private" not in caplog.text
        assert all(record.exc_info is None for record in caplog.records)

        monkeypatch.setattr(r, "apply_batch", forbidden)
        monkeypatch.setattr(r, "recovery_page", forbidden)
        monkeypatch.setattr(retention_service.uuid, "uuid4", forbidden)
        repaired.set()
        base = "/admin/blobs/prune"
        url = f"{base}/{saved['id']}"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped), base_url="http://test"
        ) as client:
            for token, expected in [(None, 401), ("wrong", 401), ("fixture-data", 403)]:
                headers = {"Authorization": f"Bearer {token}"} if token else {}
                response = await client.post(f"{base}/recover", headers=headers)
                assert response.status_code == expected
            client.headers["Authorization"] = "Bearer fixture-admin"
            app.state.admin_api_key_configured = False
            assert (await client.post(f"{base}/recover")).status_code == 503
            app.state.admin_api_key_configured = True
            # Repair alone and read-only inspection never start another reader.
            assert (await client.get(base)).status_code == 503
            assert (await client.get(url)).status_code == 503
            assert service._recovery_task is failed_task and reads == [checkpoint]
            assert _metadata_state(root) == metadata_before

            response = await client.post(f"{base}/recover")  # deliberately no body
            assert response.status_code == 202, response.text
            assert response.json() == {"status": "recovering"}
            retry_task = service._recovery_task
            assert retry_task is not None and retry_task is not failed_task
            await until(entered.is_set)
            for response in await asyncio.gather(
                *(client.post(f"{base}/recover") for _ in range(4))
            ):
                assert response.status_code == 202
                assert response.json() == {"status": "recovering"}
            assert service._recovery_task is retry_task and not retry_task.done()
            assert reads == [checkpoint, checkpoint]
            coord = service._coordinator
            assert coord is not None
            with coord.condition:
                assert coord.readers == 1 and not coord.writer and not coord.queue
            assert (await client.get(base)).status_code == 503
            assert (await client.get(url)).status_code == 503
            assert (await client.post(
                base, json={"older_than": "30d"}
            )).status_code == 503
            assert (await client.post(
                f"{url}/start", json={"confirmation": "prune"}
            )).status_code == 503
            assert reads == [checkpoint, checkpoint] and service.task is None
            assert _metadata_state(root) == metadata_before
            release.set()
            await asyncio.wait_for(retry_task, 5)
            if phase == "previewing":
                await finish(service)
            response = await client.get(url)
            assert response.status_code == 200, response.text
            recovered = response.json()
            assert recovered["id"] == saved["id"]
            assert recovered["cutoff_ns"] == saved["cutoff_ns"]
            assert recovered["report"]["deleted"] == 0
            if phase == "confirmed":
                assert recovered["state"] == "interrupted"
                assert recovered["confirmed"] is True and service.task is None
                assert (await client.post(
                    f"{url}/start", json={"confirmation": "prune"}
                )).status_code == 409
            else:
                assert _preview_identity(recovered) == _preview_identity(saved)
                assert recovered["state"] == "ready" and not recovered["confirmed"]
                if phase == "ready":
                    assert recovered == saved
                    assert recovered["expires_ns"] == saved["expires_ns"]
                    assert service.task is None
                    assert {
                        k: v for k, v in _metadata_state(root).items()
                        if k != "preview-inventory.sqlite3"
                    } == {
                        k: v for k, v in metadata_before.items()
                        if k != "preview-inventory.sqlite3"
                    }
                _assert_preview_only_checkpoint(root, before)
            assert (await client.get(base)).json() == recovered
            assert (await client.post(f"{base}/recover")).status_code == 409
            assert service._recovery_task is retry_task
        assert not forbidden_calls
        assert _preview_data_state(root) == before
    finally:
        release.set()
        await service.close()


async def test_admin_checkpoint_recover_already_pending_startup_has_one_reader(
    preview_tree, monkeypatch
):
    root, before = preview_tree
    saved = await _seed_recovery_checkpoint(root, "ready")
    service = await RetentionService.open(root, defer_load=True)
    _, wrapped = _checkpoint_recovery_app(service)
    entered, release = threading.Event(), threading.Event()
    open_file = os.open
    reads = []

    def held(name, flags, mode=0o777, *, dir_fd=None):
        fd = open_file(name, flags, mode, dir_fd=dir_fd)
        if name == PREVIEW_SNAPSHOT and dir_fd is not None:
            try:
                reads.append(name)
                entered.set()
                assert release.wait(10), "test did not release startup reader"
            except BaseException:
                os.close(fd)
                raise
        return fd

    try:
        monkeypatch.setattr(os, "open", held)
        service.start_recovery()
        recovery_task = service._recovery_task
        assert recovery_task is not None
        await until(entered.is_set)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped),
            base_url="http://test",
            headers={"Authorization": "Bearer fixture-admin"},
        ) as client:
            for response in await asyncio.gather(
                *(client.post("/admin/blobs/prune/recover") for _ in range(4))
            ):
                assert response.status_code == 202
                assert response.json() == {"status": "recovering"}
            assert service._recovery_task is recovery_task and not recovery_task.done()
            assert reads == [PREVIEW_SNAPSHOT]
            coord = service._coordinator
            assert coord is not None
            with coord.condition:
                assert coord.readers == 1 and not coord.writer and not coord.queue
            assert (await client.get("/admin/blobs/prune")).status_code == 503
            release.set()
            await asyncio.wait_for(recovery_task, 5)
            assert (await client.get("/admin/blobs/prune")).json() == saved
        assert service.task is None
        _assert_preview_only_checkpoint(root, before)
    finally:
        release.set()
        await service.close()


async def test_checkpoint_retry_refuses_replaced_ownership_lock(tmp_path, caplog):
    metadata = tmp_path / r.METADATA
    metadata.mkdir(mode=0o700)
    metadata.chmod(0o750)
    service = await RetentionService.open(tmp_path, defer_load=True)
    try:
        service.start_recovery()
        await asyncio.wait_for(service._recovery_task, 5)
        assert "reason=permissions forbidden_bits=0077 path_mode=0750 fd_mode=0750" in caplog.text

        # Disposable fixture only: restoring access does not establish that
        # the live service owns a different lock now present under the name.
        metadata.chmod(0o700)
        replacement = tmp_path / "fixture-lock"
        replacement.touch(mode=0o600)
        replacement.replace(tmp_path / r.LOCK)
        assert service.retry_checkpoint_read() == {"status": "recovering"}
        await asyncio.wait_for(service._recovery_task, 5)
        assert f"operation=verify_root component={r.LOCK}" in caplog.text
        with pytest.raises(JobUnavailable):
            service.require_loaded()
        with pytest.raises(JobConflict):
            service.retry_checkpoint_read()
        assert not list(metadata.iterdir()) and service.job is None and service.task is None
    finally:
        await service.close()


@pytest.mark.parametrize("with_job", [False, True])
async def test_admin_checkpoint_recover_healthy_is_conflict_without_work(
    tmp_path, monkeypatch, with_job
):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        if with_job:
            await ready(service)
        saved = service.status() if with_job else None
        before = _metadata_state(tmp_path)
        _, wrapped = _checkpoint_recovery_app(service)
        calls = []

        def forbidden(*args, **kwargs):
            calls.append(True)
            raise AssertionError("A healthy service has no failed checkpoint read")

        monkeypatch.setattr(service, "_load_snapshot", forbidden)
        monkeypatch.setattr(r, "scan_window", forbidden)
        monkeypatch.setattr(r, "apply_batch", forbidden)
        monkeypatch.setattr(retention_service.uuid, "uuid4", forbidden)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped), base_url="http://test",
            headers={"Authorization": "Bearer fixture-admin"},
        ) as client:
            assert (await client.post("/admin/blobs/prune/recover")).status_code == 409
            status = await client.get("/admin/blobs/prune")
            assert status.status_code == (200 if with_job else 404)
            if with_job:
                assert status.json() == saved
        assert service._recovery_task is None and not calls
        assert _metadata_state(tmp_path) == before
    finally:
        await service.close()


@pytest.mark.parametrize("failure", ["corrupt", "decode-oserror", "rewrite-oserror"])
async def test_admin_checkpoint_recover_nonread_failure_is_not_retried(
    preview_tree, monkeypatch, failure
):
    root, before = preview_tree
    phase = "confirmed" if failure == "rewrite-oserror" else "ready"
    saved = await _seed_recovery_checkpoint(root, phase)
    checkpoint = root / r.METADATA / PREVIEW_SNAPSHOT
    original = checkpoint.read_bytes()
    if failure == "corrupt":
        checkpoint.write_bytes(b"{")
    service = await RetentionService.open(root, defer_load=True)
    _, wrapped = _checkpoint_recovery_app(service)
    reads, work = [], []
    read_snapshot = service._read_snapshot

    def counted_read(*args):
        reads.append(args[1])
        return read_snapshot(*args)

    def denied(*args, **kwargs):
        work.append(failure)
        raise PermissionError(errno.EACCES, "fixture decode or rewrite denied")

    try:
        monkeypatch.setattr(service, "_read_snapshot", counted_read)
        with monkeypatch.context() as patch:
            if failure == "decode-oserror":
                patch.setattr(service, "_decode_snapshot", denied)
            elif failure == "rewrite-oserror":
                patch.setattr(service, "_save", denied)
            service.start_recovery()
            recovery_task = service._recovery_task
            assert recovery_task is not None
            await asyncio.wait_for(recovery_task, 5)
        assert not service._loaded and service.task is None
        assert reads == [SNAPSHOT, PREVIEW_SNAPSHOT]
        assert work == ([] if failure == "corrupt" else [failure])
        if failure == "corrupt":
            checkpoint.write_bytes(original)  # repairing data does not authorize retry
        metadata_before = _metadata_state(root)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped), base_url="http://test",
            headers={"Authorization": "Bearer fixture-admin"},
        ) as client:
            base = "/admin/blobs/prune"
            assert (await client.post(f"{base}/recover")).status_code == 409
            assert (await client.get(base)).status_code == 503
            assert (await client.get(f"{base}/{saved['id']}")).status_code == 503
            assert (await client.post(
                base, json={"older_than": "30d"}
            )).status_code == 503
            assert (await client.post(
                f"{base}/{saved['id']}/start", json={"confirmation": "prune"}
            )).status_code == 503
        assert service._recovery_task is recovery_task and service.task is None
        assert reads == [SNAPSHOT, PREVIEW_SNAPSHOT]
        assert _metadata_state(root) == metadata_before
        assert _preview_data_state(root) == before
    finally:
        await service.close()


@pytest.mark.parametrize("boundary", ["expired", "shutdown"])
async def test_queued_window_rechecks_budget_and_shutdown_before_scanning(
    preview_tree, monkeypatch, boundary
):
    root, before = preview_tree
    service = await RetentionService.open(root)
    queued = threading.Event()
    allow_scan = threading.Event()
    real_scan = r.scan_window
    calls = 0
    work = service._work

    async def delay_scan(operation, **kwargs):
        if operation.__name__ == "scan_window":
            queued.set()
            assert await asyncio.to_thread(allow_scan.wait, 5)
        return await work(operation, **kwargs)

    def scan(*args, **kwargs):
        nonlocal calls
        calls += 1
        return real_scan(*args, **kwargs)

    monkeypatch.setattr(service, "_work", delay_scan)
    monkeypatch.setattr(r, "scan_window", scan)
    closing = None
    try:
        job = await service.preview("30d")
        await until(queued.is_set)
        if boundary == "expired":
            service._scan_deadline = time.monotonic() - 1
        else:
            closing = asyncio.create_task(service.close())
            await until(lambda: not service.accepting)
        allow_scan.set()
        await finish(service)
        assert calls == 0
        saved = _assert_preview_only_checkpoint(root, before)
        assert saved["id"] == job["id"] and saved["windows"] == 0
        assert saved["state"] == ("failed" if boundary == "expired" else "previewing")
    finally:
        allow_scan.set()
        if closing is not None:
            await closing
        await service.close()


async def test_preview_side_effect_free_duplicate_expiry_and_cancel(tmp_path):
    old = payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        before = _preview_data_state(tmp_path)
        job = await ready(service)
        assert _assert_preview_only_checkpoint(tmp_path, before)["state"] == "ready"
        with pytest.raises(JobConflict):
            await service.preview("30d")
        with pytest.raises(JobConflict):
            await RetentionService.open(tmp_path / ".")
        with pytest.raises(JobNotFound):
            await service.start("wrong", "prune")
        with pytest.raises(JobConflict):
            await service.start(job, "yes")
        service._ready_deadline = time.monotonic() - 1
        with pytest.raises(JobConflict, match="expired"):
            await service.start(job, "prune")
        assert (await service.cancel(job))["state"] == "cancelled"
        assert (await service.cancel(job))["state"] == "cancelled"
        with pytest.raises(JobConflict):
            await service.start(job, "prune")
        assert old.exists()
        assert _assert_preview_only_checkpoint(tmp_path, before)["state"] == "cancelled"
        new = await ready(service)
        assert new != job
    finally:
        await service.close()


async def test_online_apply_retains_new_changed_files_and_replay_across_instances(
    tmp_path, monkeypatch
):
    for i in range(96):
        payload(tmp_path, f"{i:04}")
    # Alias lives outside root so scanner doesn't mistake it for a session.
    alias = tmp_path.parent / (tmp_path.name + "-alias")
    alias.symlink_to(tmp_path, target_is_directory=True)
    first_store, other = AsyncDiskBlobStore(tmp_path), AsyncDiskBlobStore(alias)
    service = await RetentionService.open(tmp_path)
    sizes, admission_times = [], []
    real_batch = r.apply_batch

    def tracking(path, items, report, **kwargs):
        sizes.append(len(items))
        admission_times.append(time.monotonic())
        real_batch(path, items, report, **kwargs)

    monkeypatch.setattr(r, "apply_batch", tracking)
    try:
        job = await ready(service)
        await other.write("session", "0000", {"changed": True})
        newer = payload(tmp_path, "post-preview-old-mtime")
        await service.start(job, "prune")
        apply_task = service.task
        assert apply_task is not None
        writes = 0
        while not apply_task.done():
            uri = await other.write("live", f"new-{writes}", {"n": writes})
            assert await first_store.read(uri) == {"n": writes}
            assert await first_store.size(uri) > 0
            await other.list("live")
            writes += 1
            await asyncio.sleep(0.002)
        await apply_task
        result = service.status()
        assert result["state"] == "completed", result
        assert result["report"]["deleted"] == 95
        assert result["report"]["errors"] == 0 and writes > 5
        assert await first_store.read("ci-blob://session/0000") == {"changed": True}
        assert newer.exists()
        assert sizes and max(sizes) <= 32
        assert all(b - a >= 0.045 for a, b in pairwise(admission_times))
        expired = "ci-blob://session/0001"
        with pytest.raises(r.BlobExpiredError):
            await other.read(expired)
        assert await other.write("session", "0001", {"replayed": True}) == expired
        assert not (tmp_path / "session/blobs/0001.json").exists()
        with r.Root(tmp_path) as root, r.Ledger(root) as ledger:
            assert ledger.db is not None
            assert (
                tuple(row[1] for row in ledger.db.execute("PRAGMA table_info(expiry)"))
                == r._COLUMNS
            )
            assert (
                ledger.db.execute(
                    "SELECT count(*) FROM expiry WHERE pending=1"
                ).fetchone()[0]
                == 0
            )
    finally:
        await service.close()


async def test_dedicated_worker_progress_when_ordinary_pool_waits_for_exclusive(
    tmp_path,
):
    payload(tmp_path)
    loop = asyncio.get_running_loop()
    pool = ThreadPoolExecutor(max_workers=1)
    loop.set_default_executor(pool)
    service = await RetentionService.open(tmp_path)
    coord = service._coordinator
    assert coord is not None
    entered, release = threading.Event(), threading.Event()

    def hold():
        with coord.lease(exclusive=True):
            entered.set()
            assert release.wait(5)

    thread = threading.Thread(target=hold)
    thread.start()
    await until(entered.is_set)
    write = asyncio.create_task(AsyncDiskBlobStore(tmp_path).write("live", "new", {}))
    await until(lambda: len(coord.queue) == 1)
    maintenance = asyncio.create_task(
        service._work(lambda: "dedicated", coordinated=False)
    )
    assert await asyncio.wait_for(maintenance, 1) == "dedicated"
    ticks = 0
    for _ in range(10):
        await asyncio.sleep(0.002)
        ticks += 1
    assert ticks == 10 and not write.done()
    release.set()
    thread.join(5)
    await write
    await service.close()
    # Test's one-thread pool is joined by the event-loop runner at teardown.


async def test_cancel_finishes_admitted_batch_and_durable_checkpoint(
    tmp_path, monkeypatch
):
    for i in range(80):
        payload(tmp_path, str(i))
    service = await RetentionService.open(tmp_path)
    entered, release = threading.Event(), threading.Event()
    journal = r.Ledger.journal
    calls = []

    def blocked(self, items):
        journal(self, items)
        calls.append(len(items))
        entered.set()
        assert release.wait(5)

    monkeypatch.setattr(r.Ledger, "journal", blocked)
    try:
        job = await ready(service)
        await service.start(job, "prune")
        await until(entered.is_set)
        assert (await service.cancel(job))["state"] == "cancelling"
        closing = asyncio.create_task(service.close())
        assert await asyncio.to_thread(external_lock, tmp_path) == 7
        assert not closing.done()
        release.set()
        await closing
        status = service.status()
        assert status["state"] == "cancelled"
        assert all(not thread.is_alive() for thread in service.executor._threads)
        assert status["report"]["deleted"] == calls[0] <= 32
        assert len(calls) == 1
        saved = json.loads((tmp_path / r.METADATA / SNAPSHOT).read_text())
        assert saved["state"] == "cancelled" and saved["confirmed"]
    finally:
        release.set()
        await service.close()
    reopened = await RetentionService.open(tmp_path)
    assert reopened.status()["state"] == "cancelled"
    await reopened.close()


def test_large_nonpending_recovery_pages_use_primary_key_without_filter(tmp_path):
    with r.RootLock(tmp_path) as lock, r.Ledger(lock.root, writable=True) as ledger:
        assert ledger.db is not None
        ledger.db.executemany(
            "INSERT INTO expiry VALUES (?,1,1,1,1,1,1,0)",
            ((f"ci-blob://s/{i:08}",) for i in range(12000)),
        )
        ledger.commit()
    after, total, pages = "", 0, 0
    while True:
        after, items, count = r.recovery_page(
            tmp_path, after, time.time_ns(), time.time_ns()
        )
        assert not items and count <= 512
        total += count
        pages += 1
        if count < 512:
            break
    assert total == 12000 and pages == 24
    with r.Root(tmp_path) as root, r.Ledger(root) as ledger:
        assert ledger.db is not None
        plan = str(
            ledger.db.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM expiry WHERE uri>? ORDER BY uri LIMIT 512",
                ("",),
            ).fetchall()
        )
        assert "PRIMARY KEY" in plan


async def test_backward_clock_refuses_apply_without_deletion(tmp_path):
    old = payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        before = _preview_data_state(tmp_path)
        job = await ready(service)
        service._last_wall = time.time_ns() + 10**12
        with pytest.raises(r.RetentionError, match="backwards"):
            await service.start(job, "prune")
        assert old.exists()
        _assert_preview_only_checkpoint(tmp_path, before)
    finally:
        await service.close()


async def test_restarted_confirmed_job_is_interrupted_never_resumed(tmp_path):
    old = payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    job = await ready(service)
    # Simulate crash at the durable pre-deletion checkpoint, no auto apply.
    assert service.job is not None
    service.job.update(confirmed=True, state="running")
    await service._work(service._save, exclusive=True)
    await service.close()
    reopened = await RetentionService.open(tmp_path)
    try:
        assert reopened.status(job)["state"] == "interrupted"
        with pytest.raises(JobConflict):
            await reopened.start(job, "prune")
        assert old.exists()
        assert (
            json.loads((tmp_path / r.METADATA / SNAPSHOT).read_text())["state"]
            == "interrupted"
        )
    finally:
        await reopened.close()


async def test_admin_auth_validation_and_status_during_slow_scan(tmp_path, monkeypatch):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    app = FastAPI()
    app.include_router(router)
    app.state.auth_mode = "static"
    app.state.admin_api_key_configured = True
    app.state.retention_service = service
    wrapped = BearerTokenMiddleware(
        app,
        keystore={hashlib.sha256(b"fixture-data").hexdigest(): "test"},
        admin_api_key_digest=hashlib.sha256(b"fixture-admin").hexdigest(),
    )
    entered, release = threading.Event(), threading.Event()
    original = r.scan_window

    def slow(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(r, "scan_window", slow)
    transport = httpx.ASGITransport(app=wrapped)
    try:
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            base = "/admin/blobs/prune"
            for token, expected in [(None, 401), ("wrong", 401), ("fixture-data", 403)]:
                headers = {"Authorization": f"Bearer {token}"} if token else {}
                assert (
                    await client.post(base, json={"older_than": "30d"}, headers=headers)
                ).status_code == expected
            client.headers["Authorization"] = "Bearer fixture-admin"
            for body in [
                {"older_than": "30d", "root": "/elsewhere"},
                {"older_than": "30d", "cutoff_ns": 1},
                {"older_than": "0d"},
            ]:
                assert (await client.post(base, json=body)).status_code == 422
            replies = await asyncio.gather(
                *(client.post(base, json={"older_than": "30d"}) for _ in range(2))
            )
            assert sorted(reply.status_code for reply in replies) == [202, 409]
            job = next(
                reply.json()["id"] for reply in replies if reply.status_code == 202
            )
            for suffix, body in [
                ("/start", {"confirmation": "prune"}),
                ("/cancel", {}),
            ]:
                for token, expected in [
                    (None, 401),
                    ("wrong", 401),
                    ("fixture-data", 403),
                ]:
                    headers = (
                        {"Authorization": f"Bearer {token}"}
                        if token
                        else {"Authorization": ""}
                    )
                    assert (
                        await client.post(
                            base + "/" + job + suffix, json=body, headers=headers
                        )
                    ).status_code == expected
            await until(entered.is_set)
            status = await asyncio.wait_for(client.get(base + "/" + job), 0.5)
            assert status.json()["state"] == "previewing"
            assert (
                await client.post(
                    base + "/" + job + "/start", json={"confirmation": "prune"}
                )
            ).status_code == 409
            release.set()
            await finish(service)
            assert (await client.get(base)).json()["state"] == "ready"
            assert (
                await client.post(
                    base + "/" + job + "/start",
                    json={"confirmation": "prune", "root": "/tmp"},
                )
            ).status_code == 422
            assert (await client.post(base + "/" + job + "/cancel")).status_code == 202
            app.state.admin_api_key_configured = False
            assert (await client.get(base)).status_code == 503
    finally:
        release.set()
        await service.close()


def _final_save_in_flight(service) -> bool:
    """True while the job's LAST checkpoint runs (old code: terminal state; new: finalizing)."""
    job = service.job
    return job is not None and (
        job["state"] in TERMINAL or job.get("phase") in {"finalizing", "finished"}
    )


def _hold_final_save(service, monkeypatch, *, fail: bool = False):
    """Wrap the zero-arg ``_save``; pause/fail only the final checkpoint.

    Public state is captured at the instant the final checkpoint is in flight.
    """
    entered, release = threading.Event(), threading.Event()
    seen: dict = {}
    save = service._save

    def wrapped():
        if _final_save_in_flight(service):
            seen["state"], seen["phase"] = (
                service.job["state"],
                service.job.get("phase"),
            )
            entered.set()
            assert release.wait(5)
            if fail:
                raise OSError("injected final checkpoint failure")
        save()
        if _final_save_in_flight(service):
            seen["durable"] = json.loads(
                (service.path / r.METADATA / SNAPSHOT).read_text()
            )["state"]
            seen["public_after_save"] = service.job["state"]

    monkeypatch.setattr(service, "_save", wrapped)
    return entered, release, seen


async def test_final_checkpoint_blocks_replacement_preview(tmp_path, monkeypatch):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    entered, release, _seen = _hold_final_save(service, monkeypatch)
    try:
        job = await ready(service)
        await service.start(job, "prune")
        await until(entered.is_set)
        status = service.status()
        assert status["state"] == "running" and status["phase"] == "finalizing", status
        apply_task = service.task
        assert apply_task is not None
        assert not apply_task.done()
        with pytest.raises(JobConflict):
            await service.preview("30d")
        assert service.status()["id"] == job
        release.set()
        await apply_task
        assert service.status()["state"] == "completed"
        new = await ready(service)
        assert new != job and service.status()["state"] == "ready"
    finally:
        release.set()
        await service.close()


async def test_terminal_state_is_durable_before_it_is_public(tmp_path, monkeypatch):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    entered, release, seen = _hold_final_save(service, monkeypatch)
    try:
        job = await ready(service)
        await service.start(job, "prune")
        await until(entered.is_set)
        release.set()
        await finish(service)
        assert seen["durable"] == "completed", seen
        assert seen["public_after_save"] == "running", seen
        assert service.status()["state"] == "completed"
    finally:
        release.set()
        await service.close()


async def test_final_checkpoint_failure_is_failed_and_never_observed_completed(
    tmp_path, monkeypatch
):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    entered, release, seen = _hold_final_save(service, monkeypatch, fail=True)
    observed: list[str] = []

    async def poll():
        while True:
            if service.job is not None:
                observed.append(service.status()["state"])
            await asyncio.sleep(0.001)

    poller = None
    try:
        job = await ready(service)
        poller = asyncio.create_task(poll())
        await service.start(job, "prune")
        await until(entered.is_set)
        assert seen["state"] == "running", seen
        release.set()
        await finish(service)
        status = service.status()
        assert status["state"] == "failed" and status["error"].startswith(
            "Checkpoint failed"
        ), status
        assert "completed" not in observed, observed
        assert (
            json.loads((tmp_path / r.METADATA / SNAPSHOT).read_text())["state"]
            != "completed"
        )
    finally:
        release.set()
        if poller is not None:
            poller.cancel()
        await service.close()


async def test_directory_fsync_failure_after_final_replace_is_ambiguous_not_certified(
    tmp_path, monkeypatch
):
    """Characterization of observed behavior (green on arrival; no production change).

    Contract: the LIVE state becomes completed only after _save fully succeeds, so a
    failure of the directory fsync that follows the final os.replace reports failed.
    The replaced terminal checkpoint may nevertheless be visible to a later read or
    reopen. That outcome is valid: deletion had already finished. It is an uncertain
    fsync outcome, NOT a durability certification, and both readings are allowed.
    """
    old = payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    real_replace, real_fsync = os.replace, os.fsync
    hit = {"replaced": False, "failed": False}

    def replace(src, dst, **kwargs):
        real_replace(src, dst, **kwargs)
        if dst == SNAPSHOT and _final_save_in_flight(service):
            hit["replaced"] = True

    def fsync(fd):
        # The first fsync after the final snapshot replace is the directory fsync.
        if hit["replaced"] and not hit["failed"]:
            hit["failed"] = True
            raise OSError("injected directory fsync failure")
        real_fsync(fd)

    monkeypatch.setattr(os, "replace", replace)
    monkeypatch.setattr(os, "fsync", fsync)
    observed: list[str] = []

    async def poll():
        while True:
            if service.job is not None:
                observed.append(service.status()["state"])
            await asyncio.sleep(0.001)

    poller = None
    reopened = None
    try:
        job = await ready(service)
        poller = asyncio.create_task(poll())
        await service.start(job, "prune")
        await finish(service)
        # the real post-replace path ran
        assert hit == {"replaced": True, "failed": True}, hit
        status = service.status()
        assert status["state"] == "failed" and status["error"].startswith(
            "Checkpoint failed"
        ), status
        assert "completed" not in observed, observed
        assert not old.exists(), "deletion finished before the ambiguous checkpoint"
        on_disk = json.loads((tmp_path / r.METADATA / SNAPSHOT).read_text())["state"]
        # replaced terminal checkpoint is readable
        assert on_disk == "completed", on_disk
        await service.close()
        reopened = await RetentionService.open(tmp_path)
        assert reopened.status()["state"] == "completed", reopened.status()
    finally:
        if poller is not None:
            poller.cancel()
        monkeypatch.undo()
        await service.close()
        if reopened is not None:
            await reopened.close()


async def test_cancel_during_finalizing_does_not_change_outcome(tmp_path, monkeypatch):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    entered, release, _seen = _hold_final_save(service, monkeypatch)
    try:
        job = await ready(service)
        await service.start(job, "prune")
        await until(entered.is_set)
        status = await service.cancel(job)
        assert status["state"] == "running" and status["phase"] == "finalizing", status
        assert not service.cancel_requested.is_set()
        release.set()
        await finish(service)
        assert service.status()["state"] == "completed"
    finally:
        release.set()
        await service.close()


async def test_service_opens_fresh_tilde_root(tmp_path, monkeypatch):
    home, cwd = tmp_path / "home", tmp_path / "cwd"
    home.mkdir()
    cwd.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(cwd)
    service = await RetentionService.open("~/fresh-blobs")
    try:
        assert service.path == (home / "fresh-blobs").resolve()
        assert (home / "fresh-blobs" / r.LOCK).is_file()
        assert list(cwd.iterdir()) == [], (
            "a literal './~' directory must never be created"
        )
    finally:
        await service.close()


class _SchedulerClient:
    """Sync RetentionClient stand-in that drives a real service on the test loop."""

    timeout = 5.0

    def __init__(self, service, loop):
        self.service, self.loop = service, loop

    def _call(self, coro):
        try:
            return asyncio.run_coroutine_threadsafe(coro, self.loop).result(10)
        except JobNotFound as exc:
            raise ClientError(str(exc), status_code=404) from None
        except JobConflict as exc:
            raise ClientError(str(exc), status_code=409) from None

    def status(self, job_id=None):
        try:
            return self.service.status(job_id)
        except JobNotFound as exc:
            raise ClientError(str(exc), status_code=404) from None

    def preview(self, older_than):
        return self._call(self.service.preview(older_than))

    def start(self, job_id, confirmation):
        return self._call(self.service.start(job_id, confirmation))

    def cancel(self, job_id):
        return self._call(self.service.cancel(job_id))


async def test_scheduler_waits_for_final_checkpoint(tmp_path, monkeypatch):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    entered, release, _ = _hold_final_save(service, monkeypatch)
    try:
        client = _SchedulerClient(service, asyncio.get_running_loop())
        run = asyncio.create_task(
            asyncio.to_thread(
                run_scheduled,
                cast(RetentionClient, client),
                older_than="30d",
                poll_interval=0.02,
                max_runtime=30,
            )
        )
        await until(entered.is_set, timeout=10)
        # several polls while the final checkpoint is in flight
        await asyncio.sleep(0.3)
        assert not run.done(), (
            "scheduler must not report success before the final checkpoint"
        )
        release.set()
        result = await run
        assert result.outcome == "completed" and result.exit_code == 0, result
        assert (
            json.loads((tmp_path / r.METADATA / SNAPSHOT).read_text())["state"]
            == "completed"
        )
    finally:
        release.set()
        await service.close()


async def test_scheduler_nonzero_when_final_checkpoint_fails(tmp_path, monkeypatch):
    payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    entered, release, _ = _hold_final_save(service, monkeypatch, fail=True)
    try:
        client = _SchedulerClient(service, asyncio.get_running_loop())
        run = asyncio.create_task(
            asyncio.to_thread(
                run_scheduled,
                cast(RetentionClient, client),
                older_than="30d",
                poll_interval=0.02,
                max_runtime=30,
            )
        )
        await until(entered.is_set, timeout=10)
        await asyncio.sleep(0.3)
        assert not run.done()
        release.set()
        result = await run
        assert result.exit_code != 0 and result.outcome != "completed", result
        assert service.status()["state"] == "failed"
    finally:
        release.set()
        await service.close()


async def test_exact_fingerprint_revalidated_after_shared_scan(tmp_path):
    old = payload(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        cutoff = time.time_ns() - 30 * 86400 * 10**9
        report = r.Report(str(tmp_path), cutoff)
        cursor, started = r.ScanCursor(), time.time_ns()
        items = await service._work(
            lambda: r.scan_window(
                tmp_path,
                cursor,
                report,
                started,
                budget_ns=10**9,
            )
        )
        assert len(items) == 1
        await AsyncDiskBlobStore(tmp_path / ".").write(
            "session", "old", {"changed": True}
        )
        await service._work(
            lambda: r.apply_batch(tmp_path, items, report), exclusive=True
        )
        assert report.deleted == 0 and report.changed == 1
        assert json.loads(old.read_text()) == {"changed": True}
    finally:
        await service.close()


@pytest.mark.parametrize("boundary", ["checkpoint", "journal", "unlink"])
def test_real_process_crash_leaves_durable_interrupted_job(tmp_path, boundary):
    for i in range(35):
        payload(tmp_path, str(i))
    code = f"""
import asyncio, os
from context_intelligence_server import blob_retention as r
from context_intelligence_server.retention_service import RetentionService
from context_intelligence_server import retention_service as rs
rs.NEW_PREVIEW_PROTOCOL = rs.PREVIEW_VERSION
async def main():
    service = await RetentionService.open({str(tmp_path)!r})
    job = await service.preview("30d")
    await service.task
    if {boundary!r} == "checkpoint":
        save = service._save_confirmed
        def crash(*args):
            save(*args)
            os._exit(73)
        service._save_confirmed = crash
    elif {boundary!r} == "journal":
        journal = r.Ledger.journal
        def crash(self, items):
            journal(self, items)
            os._exit(73)
        r.Ledger.journal = crash
    else:
        unlink = r.os.unlink
        def crash(*args, **kwargs):
            unlink(*args, **kwargs)
            os._exit(73)
        r.os.unlink = crash
    await service.start(job["id"], "prune")
    await service.task
asyncio.run(main())
"""
    child = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=8,
    )
    assert child.returncode == 73, child.stderr
    snapshot = tmp_path / r.METADATA / SNAPSHOT
    saved = json.loads(snapshot.read_text())
    assert saved["confirmed"] and saved["state"] == "running"
    shadow = json.loads(snapshot.with_name(PREVIEW_SNAPSHOT).read_text())
    assert shadow["id"] == saved["id"] and shadow["state"] == "ready"
    remaining = list((tmp_path / "session/blobs").glob("*.json"))
    assert len(remaining) == (34 if boundary == "unlink" else 35)

    async def reopen():
        service = await RetentionService.open(tmp_path)
        try:
            assert service.status()["state"] == "interrupted"
            await asyncio.sleep(0.06)
            assert len(list((tmp_path / "session/blobs").glob("*.json"))) == len(
                remaining
            )
            job = await ready(service)
            await service.start(job, "prune")
            await finish(service)
            assert service.status()["state"] == "completed", service.status()
            assert not list((tmp_path / "session/blobs").glob("*.json"))
        finally:
            await service.close()

    asyncio.run(reopen())


async def test_hot_rollback_recovery_only_after_confirmed_online_apply(tmp_path):
    # Force a genuine hot rollback with dirty pages spilled from a tiny cache.
    with r.RootLock(tmp_path) as lock, r.Ledger(lock.root, writable=True):
        pass
    old = payload(tmp_path)
    code = f"""
import os
from context_intelligence_server import blob_retention as r
with r.RootLock({str(tmp_path)!r}, exclusive=True) as lock, r.Ledger(lock.root, writable=True) as ledger:
    ledger.db.execute("PRAGMA cache_size=1")
    ledger.db.executemany("INSERT INTO expiry VALUES (?,1,1,1,1,1,1,0)",
        ((f"ci-blob://s/{{i:08}}" + "x"*180,) for i in range(1000)))
    os._exit(73)
"""
    child = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert child.returncode == 73, child.stderr
    before = _metadata_state(tmp_path)

    def unchanged_ledger():
        state = _metadata_state(tmp_path)
        assert set(state) == set(before) | {PREVIEW_SNAPSHOT, "preview-inventory.sqlite3"}
        assert {
            name: value for name, value in state.items()
            if name not in (PREVIEW_SNAPSHOT, "preview-inventory.sqlite3")
        } == before

    service = await RetentionService.open(tmp_path)
    try:
        job = await ready(service)
        assert service.status()["report"]["recovery_required"]
        unchanged_ledger()
        await service.cancel(job)
        assert old.exists()
        unchanged_ledger()
        job = await ready(service)
        await service.start(job, "prune")
        await finish(service)
        assert service.status()["state"] == "completed", service.status()
        assert not old.exists()
    finally:
        await service.close()


async def test_real_http_events_graph_and_new_blobs_remain_available(
    tmp_path, monkeypatch
):
    """Real ingress/drainer and blob paths; only the graph boundary is fake."""
    from unittest.mock import AsyncMock

    from context_intelligence_server import main
    from context_intelligence_server.neo4j_store import Neo4jGraphStore
    from tests.conftest import MockNeo4jDriver

    root = tmp_path / "blobs"
    for i in range(96):
        payload(root, str(i))
    settings = main.app.state.settings
    monkeypatch.setattr(main, "_settings", settings)
    # Root matches registry's already-scoped settings fixture (no global env).
    service = await RetentionService.open(root)
    monkeypatch.setattr(main.app.state, "retention_service", service, raising=False)
    monkeypatch.setattr(main.app.state, "auth_mode", "static", raising=False)
    monkeypatch.setattr(main.app.state, "admin_api_key_configured", True, raising=False)
    monkeypatch.setattr(
        main.app.state,
        "neo4j_query_driver",
        MockNeo4jDriver(rows=[{"n": 1}]),
        raising=False,
    )
    monkeypatch.setattr(
        main.app.state, "neo4j_query_access_mode", "READ", raising=False
    )
    flushed = AsyncMock()
    monkeypatch.setattr(Neo4jGraphStore, "flush", flushed)
    monkeypatch.setattr(Neo4jGraphStore, "close", AsyncMock())
    dispatched = []

    async def fake_graph_dispatch(*args, **kwargs):
        # Exercise the real blob store that ordinary ingestion uses. The graph
        # itself is disposable/fake here; manager owns real Neo4j qualification.
        uri = await AsyncDiskBlobStore(root).write(
            "ingest", str(len(dispatched)), {"value": 1}
        )
        dispatched.append(uri)

    monkeypatch.setattr(
        "context_intelligence_server.registry.process_event", fake_graph_dispatch
    )
    wrapped = BearerTokenMiddleware(
        main.app,
        keystore={hashlib.sha256(b"fixture-data").hexdigest(): "test"},
        admin_api_key_digest=hashlib.sha256(b"fixture-admin").hexdigest(),
    )
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=wrapped), base_url="http://test"
    )
    try:
        admin = {"Authorization": "Bearer fixture-admin"}
        data = {"Authorization": "Bearer fixture-data"}
        response = await client.post(
            "/admin/blobs/prune", json={"older_than": "30d"}, headers=admin
        )
        assert response.status_code == 202
        job = response.json()["id"]
        await finish(service)
        assert (
            await client.post(
                f"/admin/blobs/prune/{job}/start",
                json={"confirmation": "prune"},
                headers=admin,
            )
        ).status_code == 202
        apply_task = service.task
        assert apply_task is not None
        accepted = 0
        while not apply_task.done():
            reply = await client.post(
                "/events",
                json={
                    "event": "tool:pre",
                    "workspace": "/fixture",
                    "data": {
                        "session_id": "ingest",
                        "timestamp": "2024-01-01T00:00:00+00:00",
                    },
                },
                headers=data,
            )
            assert reply.status_code == 202
            graph = await client.post(
                "/cypher", json={"query": "RETURN 1 AS n"}, headers=data
            )
            assert graph.status_code == 200
            accepted += 1
            await asyncio.sleep(0.005)
        await apply_task
        await until(lambda: main.registry._written_total >= accepted)
        assert accepted > 3 and len(dispatched) == accepted and flushed.await_count > 0
        report = service.report
        assert report is not None
        assert service.status()["state"] == "completed" and report.errors == 0
        assert report.deleted == 96
        for uri in dispatched:
            assert await AsyncDiskBlobStore(root).read(uri) == {"value": 1}
        gone = await client.get("/blobs/session/0", headers=data)
        missing = await client.get("/blobs/session/never", headers=data)
        assert gone.status_code == 410 and missing.status_code == 404
    finally:
        await main.registry.shutdown_workers()
        await main.registry.close_neo4j_driver()
        await client.aclose()
        await service.close()


@pytest.mark.neo4j
@pytest.mark.integration
@pytest.mark.raw_identity_factory
async def test_real_neo4j_ingestion_commits_during_confirmed_online_prune(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Commit and read real ingress between prune batches, not inside an EX lease."""
    from ipaddress import ip_address
    from urllib.parse import urlsplit
    from uuid import uuid4

    from neo4j import AsyncDriver

    from context_intelligence_server import main
    from context_intelligence_server import registry as registry_module
    from context_intelligence_server.config import (
        Neo4jClientConfig,
        Neo4jConfig,
        RecoveryConfig,
        Settings,
    )

    uri = os.environ.get("NEO4J_TEST_URI")
    if uri is None:
        pytest.skip("Requires the runner's disposable loopback NEO4J_TEST_URI")
    endpoint = urlsplit(uri)
    # Direct Bolt prevents a routing table from redirecting outside the guest.
    assert endpoint.scheme in {"bolt", "bolt+s", "bolt+ssc"}
    assert endpoint.hostname is not None and ip_address(endpoint.hostname).is_loopback
    assert endpoint.username is None and endpoint.password is None
    user = os.environ.get("NEO4J_TEST_USER", "neo4j")
    password = os.environ.get("NEO4J_TEST_PASSWORD", "")
    root = tmp_path / "blobs"
    session_id = f"retention-overlap-{uuid4().hex}"
    workspace = str(tmp_path / session_id)
    old_files = [payload(root, str(i), session_id + "-old") for i in range(33)]
    settings = Settings(
        neo4j=Neo4jConfig(
            admin=Neo4jClientConfig(
                url=uri, username=user, password=password, access_mode="WRITE"
            ),
            cypher_query=Neo4jClientConfig(
                url=uri, username=user, password=password, access_mode="READ"
            ),
        ),
        neo4j_require_explicit_clients=True,
        auth_mode="static",
        api_key="fixture-overlap-data",  # Legacy credential resolves to owner.
        api_keys=None,
        admin_api_key="fixture-overlap-admin",
        admin_api_key_sha256=None,
        allow_unauthenticated=False,
        access_control_mode="compatibility",
        blob_path=str(root),
        queues_path=str(tmp_path / "state" / "queues"),
        log_path=str(tmp_path / "logs" / "server.jsonl"),
        api_keys_store_path=str(tmp_path / "identity" / "keys.json"),
        entra_identities_store_path=str(tmp_path / "identity" / "entra.json"),
        recovery=RecoveryConfig(enabled=False),
    )
    monkeypatch.setattr(main, "_settings", settings)
    monkeypatch.setattr(registry_module, "get_settings", lambda: settings)
    monkeypatch.setattr(main, "setup_logging", lambda: None)
    wrapped = main.create_asgi_app(settings)
    entered, release = asyncio.Event(), asyncio.Event()
    admin = {"Authorization": "Bearer fixture-overlap-admin"}
    data = {"Authorization": "Bearer fixture-overlap-data"}
    expected = {"output": "x" * 262144}
    timestamp = "2026-01-01T00:00:00+00:00"

    async with main.lifespan(main.app):
        service: RetentionService = main.app.state.retention_service
        driver: AsyncDriver = main.app.state.neo4j_driver
        coord = service._coordinator
        assert coord is not None
        real_batch = service._batch

        async def held_batch(
            items: list[r.Candidate], *, recovery: bool = False
        ) -> None:
            await real_batch(items, recovery=recovery)
            # Real deletion, checkpoint and lease release precede this gate.
            if not entered.is_set():
                entered.set()
                await asyncio.wait_for(release.wait(), 15)

        monkeypatch.setattr(service, "_batch", held_batch)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped), base_url="http://test"
        ) as client:
            try:
                async with asyncio.timeout(5):
                    while True:
                        status = await client.get("/status")
                        assert status.status_code == 200
                        if status.json()["identity_ready"]:
                            break
                        await asyncio.sleep(0.01)
                # Configured but unreachable must fail, never skip.
                await driver.verify_connectivity()
                response = await client.post(
                    "/admin/blobs/prune", json={"older_than": "30d"}, headers=admin
                )
                assert response.status_code == 202
                job = response.json()["id"]
                await finish(service)
                preview = service.status(job)
                assert preview["state"] == "ready" and preview["report"]["files"] == 33
                response = await client.post(
                    f"/admin/blobs/prune/{job}/start",
                    json={"confirmation": "prune"},
                    headers=admin,
                )
                assert response.status_code == 202
                apply_task = service.task
                assert apply_task is not None
                await until(entered.is_set, timeout=5)

                async def assert_overlap() -> None:
                    response = await client.get(
                        f"/admin/blobs/prune/{job}", headers=admin
                    )
                    assert response.status_code == 200
                    current = response.json()
                    assert current["id"] == job and current["confirmed"]
                    assert current["state"] == "running" and current["phase"] == "scan"
                    assert not apply_task.done() and not release.is_set()
                    assert 0 < current["report"]["deleted"] < 33
                    assert any(file.exists() for file in old_files)
                    assert not coord.writer

                async def read_persisted_blob() -> str:
                    response = await client.post(
                        "/cypher",
                        headers=data,
                        json={
                            "query": (
                                "MATCH (s:Session {node_id: $sid, workspace: $ws})"
                                "-[:HAS_EVENT]->(e:Event {event_name: $event, workspace: $ws}) "
                                "RETURN s.created_by AS session_owner, "
                                "e.created_by AS event_owner, e.data AS data"
                            ),
                            "params": {
                                "sid": session_id,
                                "ws": workspace,
                                "event": "custom:retention_overlap",
                            },
                        },
                    )
                    assert response.status_code == 200
                    rows = response.json()["results"]
                    assert len(rows) == 1
                    assert rows[0]["session_owner"] == rows[0]["event_owner"] == "owner"
                    stored = json.loads(rows[0]["data"])
                    assert stored["session_id"] == session_id
                    assert stored["timestamp"] == timestamp
                    reference = stored["result"]
                    assert set(reference) == {"$blob_ref"}
                    blob_uri = reference["$blob_ref"]
                    assert isinstance(blob_uri, str)
                    assert blob_uri.startswith(f"ci-blob://{session_id}/")
                    blob = await client.get(
                        "/blobs/" + blob_uri.removeprefix("ci-blob://"), headers=data
                    )
                    assert blob.status_code == 200 and blob.json() == expected
                    return blob_uri

                await assert_overlap()
                baseline = main.registry.pipeline_counters()["written_total"]
                admitted_at = time.time()
                response = await client.post(
                    "/events",
                    headers=data,
                    json={
                        "event": "custom:retention_overlap",
                        "workspace": workspace,
                        "data": {
                            "session_id": session_id,
                            "timestamp": timestamp,
                            "result": expected,
                        },
                    },
                )
                assert response.status_code == 202
                await until(
                    lambda: (
                        main.registry.pipeline_counters()["written_total"]
                        == baseline + 1
                    ),
                    timeout=10,
                )
                workers = main.registry.workers()
                assert len(workers) == 1 and workers[0].error_count == 0
                assert workers[0].last_successful_flush >= admitted_at
                assert (
                    await main.registry.queue_manager.pending_count(
                        workers[0].session_id
                    )
                    == 0
                )
                blob_uri = await read_persisted_blob()
                # A completed-before-ingress negative control must fail here.
                await assert_overlap()
                release.set()
                await finish(service)
                final = service.status(job)
                assert final["state"] == "completed" and final["confirmed"]
                assert (
                    final["report"]["deleted"] == 33 and final["report"]["errors"] == 0
                )
                assert all(not file.exists() for file in old_files)
                expired = await client.get(f"/blobs/{session_id}-old/0", headers=data)
                assert expired.status_code == 410
                assert expired.json()["detail"]["code"] == "blob_expired"
                assert await read_persisted_blob() == blob_uri
            finally:
                release.set()
                await service.stop()
                # No buffered writer may re-create these nodes after cleanup.
                await main.registry.shutdown_workers()
                async with driver.session() as session:
                    result = await session.run(
                        "MATCH (n:Node {workspace: $workspace}) DETACH DELETE n",
                        {"workspace": workspace},
                    )
                    await result.consume()
    assert not coord.writer and coord.readers == 0 and not coord.queue
    assert await asyncio.to_thread(external_lock, root) == 0


# --- Relocated-root startup: a terminal snapshot from another root is history ---


async def _completed_root(root: Path) -> None:
    """Run a REAL job to completion at *root*, leaving one expired blob."""
    payload(root)
    service = await RetentionService.open(root)
    try:
        job = await ready(service)
        await service.start(job, "prune")
        await finish(service)
        assert service.status()["state"] == "completed", service.status()
        assert service.report is not None
        assert service.report.deleted == 1
    finally:
        await service.close()


def _metadata_state(root: Path) -> dict[str, tuple[bytes, int]]:
    base = root / r.METADATA
    return {
        str(p.relative_to(base)): (p.read_bytes(), p.stat().st_mtime_ns)
        for p in sorted(base.rglob("*"))
        if p.is_file()
    }


def _rewrite_snapshot(
    base: Path, mode: int = 0o600, drop: tuple[str, ...] = (), **changes
) -> None:
    file = base / r.METADATA / SNAPSHOT
    saved = json.loads(file.read_text())
    # A real service writes report.root == snapshot root; keep a rewritten root
    # coherent unless the caller supplies its own report.
    if isinstance(changes.get("root"), str):
        saved["report"] = {**saved["report"], "root": changes["root"]}
    saved.update(changes)
    for key in drop:
        del saved[key]
    file.write_text(json.dumps(saved))
    file.chmod(mode)


@pytest.mark.parametrize("relocate", ["rename", "copy"])
async def test_relocated_completed_root_reopens_without_job_and_keeps_expiry(
    tmp_path, relocate
):
    import shutil

    old_root, new_root = tmp_path / "old", tmp_path / "new"
    await _completed_root(old_root)
    if relocate == "rename":
        old_root.rename(new_root)
    else:
        shutil.copytree(old_root, new_root)
    before = _metadata_state(new_root)

    service = await RetentionService.open(new_root)
    try:
        assert service.job is None and service.report is None
        with pytest.raises(JobNotFound):
            service.status()
        with pytest.raises(r.BlobExpiredError):
            await AsyncDiskBlobStore(new_root).read("ci-blob://session/old")
        assert _metadata_state(new_root) == before

        payload(new_root, "fresh")
        job = await ready(service)
        await service.start(job, "prune")
        await finish(service)
        status = service.status()
        assert status["state"] == "completed" and status["id"] == job, status
        assert status["root"] == str(new_root.resolve())
    finally:
        await service.close()
    saved = json.loads((new_root / r.METADATA / SNAPSHOT).read_text())
    assert saved["root"] == str(new_root.resolve()) and saved["id"] == job
    with pytest.raises(r.BlobExpiredError):
        await AsyncDiskBlobStore(new_root).read("ci-blob://session/old")


@pytest.mark.parametrize("state", sorted(TERMINAL))
async def test_foreign_terminal_snapshot_of_every_terminal_state_is_history(
    tmp_path, state
):
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, state=state, root=str(tmp_path.parent / "elsewhere"))
    before = _metadata_state(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        assert service.job is None and service.report is None
        with pytest.raises(JobNotFound):
            service.status()
    finally:
        await service.close()
    assert _metadata_state(tmp_path) == before


@pytest.mark.parametrize("state", ["running", "cancelling", "ready", "previewing"])
async def test_foreign_active_or_executable_snapshot_is_rejected_untouched(
    tmp_path, state
):
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, state=state, root=str(tmp_path.parent / "elsewhere"))
    before = _metadata_state(tmp_path)
    with pytest.raises(r.RetentionError):
        await RetentionService.open(tmp_path)
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


@pytest.mark.parametrize(
    "changes, mode, expected",
    [
        pytest.param(
            {"version": 2}, 0o600, r.RetentionError, id="same-root-bad-version"
        ),
        pytest.param(
            {"confirmed": False}, 0o600, r.RetentionError, id="same-root-unconfirmed"
        ),
        pytest.param({"id": "not-a-uuid"}, 0o600, ValueError, id="same-root-bad-uuid"),
        pytest.param(
            {"state": "bogus"}, 0o600, r.RetentionError, id="same-root-unknown-state"
        ),
        pytest.param(
            {"state": "bogus", "root": "/elsewhere"},
            0o600,
            r.RetentionError,
            id="foreign-unknown-state",
        ),
        pytest.param(
            {"root": "/elsewhere", "version": 2},
            0o600,
            r.RetentionError,
            id="foreign-bad-version",
        ),
        pytest.param(
            {"root": "/elsewhere", "confirmed": False},
            0o600,
            r.RetentionError,
            id="foreign-unconfirmed",
        ),
        pytest.param(
            {"root": "/elsewhere", "id": "not-a-uuid"},
            0o600,
            ValueError,
            id="foreign-bad-uuid",
        ),
        pytest.param(
            {"root": "/elsewhere"}, 0o644, r.RetentionError, id="foreign-unsafe-mode"
        ),
        pytest.param({}, 0o644, r.RetentionError, id="same-root-unsafe-mode"),
    ],
)
async def test_malformed_or_unsafe_snapshots_still_fail_closed(
    tmp_path, changes, mode, expected
):
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, mode=mode, **changes)
    before = _metadata_state(tmp_path)
    with pytest.raises(expected):
        await RetentionService.open(tmp_path)
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


@pytest.mark.parametrize(
    "remove, expected",
    [("report", r.RetentionError), ("id", KeyError)],
)
async def test_foreign_terminal_snapshot_missing_required_field_fails_closed(
    tmp_path, remove, expected
):
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, root="/elsewhere", drop=(remove,))
    before = _metadata_state(tmp_path)
    with pytest.raises(expected):
        await RetentionService.open(tmp_path)
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


@pytest.mark.raw_identity_factory
async def test_outer_lifespan_starts_for_relocated_completed_root(
    tmp_path, monkeypatch
):
    """The real lifespan reaches the (mocked) Neo4j driver boundary, not a retention failure."""
    import shutil

    from context_intelligence_server import main
    from context_intelligence_server.config import RecoveryConfig, Settings

    await _completed_root(tmp_path / "original")
    moved = tmp_path / "moved"
    shutil.copytree(tmp_path / "original", moved)
    settings = Settings(
        queues_path=str(tmp_path / "state" / "queues"),
        blob_path=str(moved),
        log_path=str(tmp_path / "logs" / "server.jsonl"),
        api_keys_store_path=str(tmp_path / "identity" / "keys.json"),
        allow_unauthenticated=True,
        recovery=RecoveryConfig(enabled=False),
    )

    class DriverBoundary(Exception):
        pass

    calls: list[str] = []

    def stop_before_driver(*args, **kwargs):
        calls.append("driver")
        raise DriverBoundary("mock Neo4j boundary; no connection created")

    monkeypatch.setattr(main, "_settings", settings)
    monkeypatch.setattr(main, "setup_logging", lambda: None)
    monkeypatch.setattr(main, "build_neo4j_driver", stop_before_driver)
    main.create_asgi_app(settings)
    with pytest.raises(DriverBoundary):
        async with main.lifespan(main.app):
            raise AssertionError("lifespan must stop at the mocked driver boundary")
    assert calls == ["driver"]


_MISSING = object()


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param(_MISSING, id="missing"),
        pytest.param(None, id="null"),
        pytest.param(7, id="integer"),
        pytest.param(1.5, id="float"),
        pytest.param(True, id="boolean"),
        pytest.param(["/old/root"], id="list"),
        pytest.param({"path": "/old/root"}, id="object"),
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param("old/root", id="relative"),
        pytest.param("./old/root", id="dot-relative"),
        pytest.param("/old\x00/root", id="nul"),
    ],
)
@pytest.mark.parametrize("state", sorted(TERMINAL))
async def test_malformed_stored_root_is_rejected_for_every_terminal_state(
    tmp_path, state, stored
):
    await _completed_root(tmp_path)
    if stored is _MISSING:
        _rewrite_snapshot(tmp_path, state=state, drop=("root",))
    else:
        _rewrite_snapshot(tmp_path, state=state, root=stored)
    before = _metadata_state(tmp_path)
    with pytest.raises(r.RetentionError, match="Invalid retention job snapshot"):
        await RetentionService.open(tmp_path)
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


@pytest.mark.parametrize(
    "old_root",
    ["/definitely/not/there/old-root", "/definitely/not/there/../old-root", "/"],
)
async def test_valid_absolute_foreign_root_need_not_exist_and_is_never_touched(
    tmp_path, old_root
):
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, root=old_root)
    before = _metadata_state(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        assert service.job is None and service.report is None
    finally:
        await service.close()
    assert _metadata_state(tmp_path) == before
    assert not Path("/definitely").exists()


STORED = "/old/foreign/root"
CUTOFF = 1_700_000_000_000_000_000
COUNTERS = (
    "files",
    "logical_bytes",
    "allocated_bytes",
    "retained",
    "skipped",
    "changed",
    "errors",
    "deleted",
)


def _report(**fields) -> dict:
    return {"root": STORED, "cutoff_ns": CUTOFF, **fields}


async def _open_rejected(tmp_path, state, report) -> None:
    """A foreign snapshot with this report must fail closed, untouched."""
    await _completed_root(tmp_path)
    if report is _MISSING:
        _rewrite_snapshot(tmp_path, state=state, root=STORED, drop=("report",))
    else:
        _rewrite_snapshot(tmp_path, state=state, root=STORED, report=report)
    before = _metadata_state(tmp_path)
    with pytest.raises(r.RetentionError, match=r"^Invalid retention job snapshot$"):
        await RetentionService.open(tmp_path)
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


async def _open_accepted_as_history(tmp_path, state, report) -> None:
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, state=state, root=STORED, report=report)
    before = _metadata_state(tmp_path)
    service = await RetentionService.open(tmp_path)
    try:
        assert service.job is None and service.report is None
        with pytest.raises(JobNotFound):
            service.status()
    finally:
        await service.close()
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


@pytest.mark.parametrize("state", sorted(TERMINAL))
@pytest.mark.parametrize(
    "report",
    [
        pytest.param(
            {"root": [], "cutoff_ns": "not-time"}, id="confirmed-root-list-cutoff-str"
        ),
        pytest.param(_MISSING, id="missing-report"),
        pytest.param([], id="report-list"),
        pytest.param({"cutoff_ns": CUTOFF}, id="missing-root"),
        pytest.param({"root": STORED}, id="missing-cutoff"),
        pytest.param(
            {"root": "/some/other/root", "cutoff_ns": CUTOFF},
            id="root-differs-from-snapshot",
        ),
        pytest.param(_report(cutoff_ns=True), id="cutoff-bool"),
        pytest.param(_report(files=-1), id="counter-negative"),
        pytest.param(_report(deleted=True), id="counter-bool"),
        pytest.param(_report(recovery_required=1), id="recovery-int"),
        pytest.param(_report(samples=["ok", 1]), id="samples-non-str-element"),
        pytest.param(_report(unexpected=1), id="unknown-field"),
    ],
)
async def test_foreign_malformed_report_is_rejected_for_every_terminal_state(
    tmp_path, state, report
):
    await _open_rejected(tmp_path, state, report)


_BAD_FIELD_VALUES = {
    "cutoff_ns": {"bool": True, "float": 1.5, "str": "1", "null": None, "list": []},
    "root": {
        "list": [],
        "null": None,
        "int": 7,
        "empty": "",
        "relative": "relative/root",
        "other": "/other/root",
        "trailing-slash": STORED + "/",
        "unnormalized": "/x/.." + STORED,
    },
    "recovery_required": {"int-0": 0, "int-1": 1, "str": "true", "null": None},
    "samples": {
        "str": "uri",
        "null": None,
        "int": 5,
        "non-str": ["ok", 1],
        "null-element": [None],
    },
    **{
        name: {"bool": True, "str": "1", "float": 1.5, "null": None, "negative": -1}
        for name in COUNTERS
    },
}


@pytest.mark.parametrize(
    "field_name, value",
    [
        pytest.param(name, value, id=f"{name}-{label}")
        for name, labelled in _BAD_FIELD_VALUES.items()
        for label, value in labelled.items()
    ],
)
async def test_foreign_report_field_with_wrong_value_is_rejected(
    tmp_path, field_name, value
):
    await _open_rejected(tmp_path, "completed", _report(**{field_name: value}))


@pytest.mark.parametrize(
    "report",
    ["text", 5, None, [_report()]],
    ids=["str", "int", "null", "list-of-report"],
)
async def test_foreign_non_object_report_is_rejected(tmp_path, report):
    await _open_rejected(tmp_path, "completed", report)


async def test_foreign_report_rejection_never_leaks_snapshot_values(tmp_path):
    await _completed_root(tmp_path)
    marker = "SECRET-MARKER-9f3a"
    _rewrite_snapshot(
        tmp_path, root=STORED, report=_report(samples=[marker, 1], **{marker: marker})
    )
    with pytest.raises(r.RetentionError) as caught:
        await RetentionService.open(tmp_path)
    assert caught.value.args == ("Invalid retention job snapshot",)
    assert marker not in repr(caught.value)


@pytest.mark.parametrize("state", sorted(TERMINAL))
async def test_foreign_minimal_report_is_history_for_every_terminal_state(
    tmp_path, state
):
    await _open_accepted_as_history(tmp_path, state, _report())


@pytest.mark.parametrize(
    "report",
    [
        pytest.param(_report(cutoff_ns=-5), id="negative-cutoff"),
        pytest.param(_report(cutoff_ns=0), id="zero-cutoff"),
        pytest.param(_report(recovery_required=True), id="recovery-true-only"),
        pytest.param(_report(recovery_required=False), id="recovery-false-only"),
        pytest.param(_report(samples=[]), id="empty-samples"),
        pytest.param(
            _report(samples=["ci-blob://a/b", "ci-blob://c/d"]), id="str-samples"
        ),
        pytest.param(
            _report(**dict.fromkeys(COUNTERS, 0), recovery_required=False, samples=[]),
            id="full-zero-counters",
        ),
        pytest.param(_report(**dict.fromkeys(COUNTERS, 10**18)), id="large-counters"),
        pytest.param(_report(files=3, deleted=1, errors=0), id="partial-counters"),
    ],
)
async def test_foreign_valid_report_shapes_are_history(tmp_path, report):
    await _open_accepted_as_history(tmp_path, "completed", report)


@pytest.mark.parametrize(
    "mutate, expected",
    [
        pytest.param(lambda saved: saved.pop("report"), KeyError, id="missing-report"),
        pytest.param(
            lambda saved: saved["report"].update(unexpected=1),
            TypeError,
            id="unknown-field",
        ),
    ],
)
async def test_same_root_report_failures_keep_their_original_types(
    tmp_path, mutate, expected
):
    await _completed_root(tmp_path)
    file = tmp_path / r.METADATA / SNAPSHOT
    saved = json.loads(file.read_text())
    mutate(saved)
    file.write_text(json.dumps(saved))
    file.chmod(0o600)
    before = _metadata_state(tmp_path)
    with pytest.raises(expected):
        await RetentionService.open(tmp_path)
    assert coordinator_for(tmp_path).service is None
    assert _metadata_state(tmp_path) == before


async def test_same_root_report_values_are_not_newly_validated(tmp_path):
    """Only the foreign-terminal exemption is new; same-root loading is unchanged."""
    await _completed_root(tmp_path)
    _rewrite_snapshot(tmp_path, report={"root": "/other/root", "cutoff_ns": "not-time"})
    service = await RetentionService.open(tmp_path)
    try:
        status = service.status()
        assert status["state"] == "completed"
        assert status["report"]["cutoff_ns"] == "not-time"
    finally:
        await service.close()


# --- Mapped (.blob) and pre-upgrade backslash (.json) names (PR126) ---------


async def test_online_service_prunes_mapped_legacy_and_ordinary_files_and_replay_stays_expired(
    tmp_path,
):
    store = AsyncDiskBlobStore(tmp_path)
    mapped_uri = await store.write("session", "a/b", {"v": "mapped"})
    old = time.time_ns() - 90 * 86400 * 10**9
    os.utime(store.blob_path("session", "a/b"), ns=(old, old))
    payload(tmp_path, "a\\b")  # pre-upgrade file: a literal backslash in its name
    payload(tmp_path, "plain")
    legacy_uri = "ci-blob://session/a\\b"
    uris = sorted([mapped_uri, legacy_uri, "ci-blob://session/plain"])

    service = await RetentionService.open(tmp_path)
    try:
        job = await ready(service)
        assert sorted(service.status()["report"]["samples"]) == uris
        await service.start(job, "prune")
        await finish(service)
        result = service.status()
    finally:
        await service.close()

    assert result["state"] == "completed", result
    assert (result["report"]["deleted"], result["report"]["errors"]) == (3, 0)
    assert list((tmp_path / "session" / "blobs").iterdir()) == []
    for uri in uris:
        with pytest.raises(r.BlobExpiredError) as expired:
            await store.read(uri)
        assert expired.value.uri == uri
    # Replay keeps the recorded reference and never rehydrates a pruned payload.
    assert await store.write("session", "a/b", {"replayed": True}) == mapped_uri
    assert await store.write("session", "a\\b", {"replayed": True}) == legacy_uri
    assert list((tmp_path / "session" / "blobs").iterdir()) == []


_MAPPED_DIGEST = "5998a4c7b7280b4eb36c9f88878ed97c34b2cbeb7f138372a02365515c97bde9"  # sha256 of "a/b" under the key domain


@pytest.mark.parametrize("kind", ["mapped", "legacy"])
@pytest.mark.parametrize(
    "operation", ["write", "read", "list", "size", "dump", "delete_session"]
)
async def test_mapped_and_legacy_operations_queue_behind_an_exclusive_lease(
    tmp_path, kind, operation
):
    store = AsyncDiskBlobStore(tmp_path)
    if kind == "mapped":
        uri, key = await store.write("session", "a/b", {"seed": kind}), "a/b"
    else:
        payload(tmp_path, "a\\b")  # pre-upgrade file with a literal backslash
        uri, key = "ci-blob://session/a\\b", "a\\b"
    coord = await asyncio.to_thread(coordinator_for, tmp_path)
    entered, release = threading.Event(), threading.Event()

    def exclusive():
        with coord.lease(exclusive=True):
            entered.set()
            assert release.wait(5)

    holder = asyncio.create_task(asyncio.to_thread(exclusive))
    await until(entered.is_set)
    calls = {
        "write": lambda: store.write("session", key, {"new": kind}),
        "read": lambda: store.read(uri),
        "list": lambda: store.list("session"),
        "size": lambda: store.size(uri),
        "dump": lambda: store.dump(uri, tmp_path / "dump"),
        "delete_session": lambda: store.delete_session("session"),
    }
    task = asyncio.create_task(calls[operation]())
    try:
        await until(lambda: len(coord.queue) == 1)
        assert not task.done()
        assert coord.queue[0][1] == (operation == "delete_session")
    finally:
        release.set()
        await holder
    result = await task
    if operation == "read":
        assert result == ({"seed": "mapped"} if kind == "mapped" else {"value": 1})
    if operation == "list":
        assert result == [uri]
    if operation == "delete_session":
        assert result == 1


async def test_a_cancelled_waiting_mapped_write_creates_nothing(tmp_path):
    store = AsyncDiskBlobStore(tmp_path)
    coord = await asyncio.to_thread(coordinator_for, tmp_path)
    entered, release = threading.Event(), threading.Event()

    def exclusive():
        with coord.lease(exclusive=True):
            entered.set()
            assert release.wait(5)

    holder = asyncio.create_task(asyncio.to_thread(exclusive))
    await until(entered.is_set)
    waiting = asyncio.create_task(store.write("session", "a/b", {"v": 1}))
    try:
        await until(lambda: len(coord.queue) == 1)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        # Cancelling the caller signals the I/O thread, not its completion.
        # Prove the waiter exits while the exclusive lease is still held.
        await asyncio.wait_for(wait_filesystem(), timeout=2)
    finally:
        release.set()
        await holder

    assert not (tmp_path / "session").exists()
    assert not coord.queue and coord.readers == 0


async def test_an_admitted_mapped_write_finishes_after_cancellation_and_excludes_retention(
    tmp_path, monkeypatch
):
    store = AsyncDiskBlobStore(tmp_path)
    coord = await asyncio.to_thread(coordinator_for, tmp_path)
    entered, release = threading.Event(), threading.Event()
    real_fsync = os.fsync

    def gated_fsync(fd):
        # Real fsync, but the FIRST one (inside the admitted write) waits at a barrier.
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", gated_fsync)
    write = asyncio.create_task(store.write("session", "a/b", {"v": 1}))
    await until(entered.is_set)
    write.cancel()
    seen: list[list[str]] = []
    maintenance = asyncio.create_task(
        filesystem(
            tmp_path,
            lambda: seen.append(
                sorted(p.name for p in (tmp_path / "session" / "blobs").iterdir())
            ),
            exclusive=True,
        )
    )
    try:
        await until(
            lambda: len(coord.queue) == 1
        )  # retention-style exclusive work waits
        assert seen == []
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await write
    await maintenance

    # The admitted write completed under its lease; exclusive work never saw a temp file.
    assert seen == [[f"~ci-key-v1~{_MAPPED_DIGEST}.blob"]]
    assert await store.read(f"ci-blob://session/~ci-key-v1/{_MAPPED_DIGEST}") == {
        "v": 1
    }
    assert not coord.queue and coord.readers == 0
