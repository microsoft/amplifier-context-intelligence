"""One server-owned, explicitly confirmed stored-age job per canonical blob root."""

from __future__ import annotations

import asyncio
import base64
import copy
import errno
import fcntl
import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, fields
from pathlib import Path
from typing import TypeVar

from context_intelligence_server import blob_retention as r
from context_intelligence_server import preview_inventory as pi
from context_intelligence_server import retention_inventory as ri
from context_intelligence_server.blob_coordination import (
    coordinator_for,
    wait_filesystem,
)

T = TypeVar("T")
logger = logging.getLogger(__name__)
SNAPSHOT = "current-job.json"
SNAPSHOT_LIMIT = 65_536
PREVIEW_SNAPSHOT = "current-preview.json"
PREVIEW_SNAPSHOT_LIMIT = 1_048_576
PREVIEW_VERSION = 3
LEGACY_PREVIEW_VERSION = 2
PREVIEW_VERSIONS = (LEGACY_PREVIEW_VERSION, PREVIEW_VERSION)
INVENTORY_VERSIONS = (PREVIEW_VERSION, ri.PROTOCOL)
NEW_PREVIEW_PROTOCOL = ri.PROTOCOL
PREVIEW_MAX_NS = 96 * 60 * 60 * 10**9
PREVIEW_CHECKPOINT_SECONDS = 30
READY_NS = 15 * 60 * 10**9
CHECKPOINT_WRITE_ATTEMPTS = 3
CHECKPOINT_RETRY_DELAY_SECONDS = 0.025
TERMINAL = {"completed", "cancelled", "failed", "interrupted"}


class JobConflict(r.RetentionError):
    pass


class JobNotFound(r.RetentionError):
    pass


class JobUnavailable(r.RetentionError):
    pass


def _checkpoint_failure_reason(exc: Exception) -> str:
    """Only fixed guard diagnostics or numeric errno; never log paths or causes."""
    if isinstance(exc, r.UnsafeMetadataDirectory):
        return exc.diagnostic
    if isinstance(exc, OSError):
        if type(exc.errno) is int:
            return f"reason=filesystem errno={exc.errno}"
        return "reason=filesystem"
    return "reason=validation_or_recovery_failure"


def _checkpoint_error_fields(exc: Exception) -> tuple[str, int | str]:
    errno_value = (
        exc.errno if isinstance(exc, OSError) and type(exc.errno) is int else "unknown"
    )
    return type(exc).__name__, errno_value


class RetentionService:
    """Async control plane; all filesystem work uses a dedicated single thread.

    A request disappearing never cancels a confirmed remote job. Only an explicit
    cancel or shutdown stops it, between fully durable admitted batches.
    """

    def __init__(self, path: Path | str):
        # Canonical before creation, so coordinator, lock and snapshot root agree.
        self.path = Path(path).expanduser().resolve()
        self.executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="blob-maintenance"
        )
        self.guard = asyncio.Lock()
        self.job: dict | None = None
        self.report: r.Report | None = None
        self.task: asyncio.Task | None = None
        self.cancel_requested = threading.Event()
        self.accepting = True
        self.closed = False
        # Terminal outcome written to the durable snapshot BEFORE it becomes public.
        self._terminal: dict | None = None
        self._lifetime: r.RootLock | None = None
        self._coordinator = None
        self._ready_deadline = 0.0
        self._scan_deadline = 0.0
        self._cursor = r.ScanCursor()
        self._progress: r.PreviewProgress | None = None
        self._mount: str | None = None
        self._confirmed_base: str | None = None
        self._confirmation_uncertain = False
        self._admission_uncertain = False
        self._last_wall = 0
        self._loaded = False
        self._recovery_task: asyncio.Task | None = None
        # Set by the single maintenance thread; sampled only after its load exits.
        self._load_phase = ("verify_root", r.LOCK)
        self._read_retryable = False
        self._preview_protocol = PREVIEW_VERSION
        self._root_generation: dict | None = None
        self._owner_fd: int | None = None
        self._ret2_state: dict | None = None

    @classmethod
    async def open(
        cls, path: Path | str, *, resume: bool = True, defer_load: bool = False,
    ) -> RetentionService:
        service = cls(path)
        try:
            await service._work(service._initialize, coordinated=False)
            if not defer_load:
                await service._work(service._load_snapshot, coordinated=False)
                service._loaded = True
                if resume:
                    service.resume_preview()
        except BaseException:
            await service._work(service._release, coordinated=False)
            await asyncio.to_thread(service.executor.shutdown, wait=True)
            raise
        return service

    def start_recovery(self) -> None:
        """Schedule checkpoint I/O outside the server's readiness path."""
        if self.accepting and not self._loaded and self._recovery_task is None:
            self._recovery_task = asyncio.create_task(self._recover())

    async def _recover(self) -> None:
        if not self.accepting:
            return
        try:
            await self._work(self._load_snapshot, coordinated=False)
        except Exception as exc:  # noqa: BLE001 - Disable retention, not ingestion.
            operation, component = self._load_phase
            # A retry is safe only before decode has populated any job state
            # or started a possible checkpoint rewrite/migration.
            self._read_retryable = operation == "read_checkpoint" and isinstance(
                exc, (OSError, r.UnsafeMetadataDirectory)
            )
            logger.error(
                "Online retention checkpoint unavailable: operation=%s component=%s %s",
                operation, component, _checkpoint_failure_reason(exc),
            )
            return
        self._loaded = True
        self.resume_preview()

    def retry_checkpoint_read(self) -> dict[str, str]:
        """Explicit admin control; never replace the owner or retry a mutation."""
        if not self.accepting or self._confirmation_uncertain or self._loaded:
            raise JobConflict("No failed startup checkpoint read to retry")
        task = self._recovery_task
        if task is None or task.done():
            if not self._read_retryable:
                raise JobConflict("Checkpoint recovery requires operator investigation")
            self._read_retryable = False
            self._recovery_task = asyncio.create_task(self._recover())
        return {"status": "recovering"}

    def require_loaded(self) -> None:
        if self._admission_uncertain:
            raise JobUnavailable("Preview admission checkpoint uncertain; restart to recover")
        if self._confirmation_uncertain:
            raise JobUnavailable("Confirmation checkpoint uncertain; restart to recover")
        if not self._loaded:
            if self._recovery_task is not None and self._recovery_task.done():
                raise JobUnavailable("Online retention checkpoint could not be recovered")
            raise JobUnavailable("Online retention is restoring its checkpoint")

    def resume_preview(self) -> None:
        """Run only after the server has acquired ownership and initialized."""
        job = self.job
        if self.accepting and self._loaded and self.task is None and job is not None:
            if job["state"] == "previewing":
                self._scan_deadline = self._deadline(job["preview_deadline_ns"])
                self.task = asyncio.create_task(self._preview())
            elif job["state"] == "ready":
                self._ready_deadline = self._deadline(job["expires_ns"])
            elif job["state"] == "running" and self._preview_protocol == ri.PROTOCOL:
                self.task = asyncio.create_task(self._apply_ret2())

    async def _work(
        self,
        operation: Callable[[], T],
        *,
        exclusive: bool = False,
        coordinated: bool = True,
    ) -> T:
        def run() -> T:
            if not coordinated:
                return operation()
            assert self._coordinator is not None
            with self._coordinator.lease(exclusive=exclusive):
                return operation()

        future = asyncio.get_running_loop().run_in_executor(self.executor, run)
        # Service tasks are stopped cooperatively, never Task.cancel(). A caller
        # cancelled during initialize/control I/O must still wait for real exit.
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            await asyncio.shield(future)
            raise

    def _initialize(self) -> None:
        self._coordinator = coordinator_for(self.path)
        with self._coordinator.condition:
            if self._coordinator.service is not None:
                raise JobConflict("A retention service already owns this blob root")
            self._coordinator.service = self
        self._lifetime = r.RootLock(self.path, create_root=True)
        self._lifetime.__enter__()
        self.path = self._lifetime.root.path

    def _load_snapshot(self) -> None:
        lock = self._lifetime
        assert lock is not None and lock.fd is not None
        self._load_phase = ("verify_root", r.LOCK)
        lock.root.check()
        if r._identity(os.fstat(lock.fd)) != r._identity(
            os.stat(r.LOCK, dir_fd=lock.root.fd, follow_symlinks=False)
        ):
            raise r.RetentionError("Blob-retention lock was replaced")
        self._mount = self._mount_token(lock.root.fd)
        self._load()

    def _acquire_ret2_owner(self, root: r.Root) -> None:
        if self._root_generation is None:
            self._root_generation = ri.volume_identity(root)
        ri.validate_volume(root, self._root_generation)
        if self._owner_fd is not None:
            return
        fd = os.open(
            ri.OWNER, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
            0o600, dir_fd=root.fd,
        )
        try:
            if not r._regular(os.fstat(fd)):
                raise r.RetentionError("Unsafe RET-2 ownership lock")
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if r._identity(os.fstat(fd)) != r._identity(
                os.stat(ri.OWNER, dir_fd=root.fd, follow_symlinks=False)
            ):
                raise r.RetentionError("RET-2 ownership lock was replaced")
        except BaseException:
            os.close(fd)
            raise
        self._owner_fd = fd

    @contextmanager
    def _ret2_inventory(self, *, create: bool = False) -> Iterator[ri.Inventory]:
        """Every v4 mutation rechecks pinned volume and exclusive ownership."""
        with r.Root(self.path) as root:
            self._acquire_ret2_owner(root)
            ri.validate_volume(root, self._root_generation)
            if r._identity(os.fstat(self._owner_fd)) != r._identity(
                os.stat(ri.OWNER, dir_fd=root.fd, follow_symlinks=False)
            ):
                raise r.RetentionError("RET-2 ownership lock was replaced")
            with ri.Inventory.open(root, create=create) as inventory:
                yield inventory
            ri.validate_volume(root, self._root_generation)

    @staticmethod
    def _mount_token(fd: int) -> str | None:
        """Scope opaque Linux cursors to the same boot, mount namespace and mount."""
        try:
            boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            namespace = os.readlink("/proc/self/ns/mnt")
            with Path(f"/proc/self/fdinfo/{fd}").open() as info:
                for line in info:
                    if line.startswith("mnt_id:"):
                        return f"{boot}:{namespace}:{int(line.split(':', 1)[1])}"
        except (OSError, ValueError):
            pass
        return None

    def _release(self) -> None:
        if self._owner_fd is not None:
            os.close(self._owner_fd)
            self._owner_fd = None
        if self._lifetime is not None:
            if self._lifetime.fd is not None:
                self._lifetime.__exit__()
            self._lifetime = None
        if self._coordinator is not None:
            with self._coordinator.condition:
                if self._coordinator.service is self:
                    self._coordinator.service = None

    @staticmethod
    @contextmanager
    def _metadata(root: r.Root) -> Iterator[r.Ledger]:
        # Snapshot validation must not trigger hot SQLite rollback before consent.
        ledger = r.Ledger(root)
        try:
            try:
                ledger.fd = os.open(r.METADATA, r._DIR, dir_fd=root.fd)
            except FileNotFoundError:
                yield ledger
                return
            ledger._check()
            yield ledger
        finally:
            ledger.__exit__()

    @staticmethod
    def _validate_foreign_report(value: object, stored_root: str) -> None:
        """Shape-check a foreign terminal snapshot's report before it is ignored.

        Mirrors the fields of ``r.Report`` without depending on the model. The
        stored root is compared as a string only; it is never resolved or opened.
        """
        counters = (
            "files",
            "logical_bytes",
            "allocated_bytes",
            "retained",
            "skipped",
            "changed",
            "errors",
            "deleted",
        )
        recognized = {"root", "cutoff_ns", "recovery_required", "samples", *counters}

        def is_int(item: object) -> bool:
            return isinstance(item, int) and not isinstance(item, bool)

        if (
            not isinstance(value, dict)
            or not set(value) <= recognized
            or value.get("root") != stored_root
            or not is_int(value.get("cutoff_ns"))
            or any(
                name in value and (not is_int(value[name]) or value[name] < 0)
                for name in counters
            )
            or not isinstance(value.get("recovery_required", False), bool)
            or not isinstance(value.get("samples", []), list)
            or not all(isinstance(item, str) for item in value.get("samples", []))
        ):
            raise r.RetentionError("Invalid retention job snapshot")

    @staticmethod
    def _read_snapshot(ledger: r.Ledger, name: str, limit: int) -> bytes | None:
        if ledger.fd is None:
            return None
        try:
            fd = os.open(
                name,
                os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=ledger.fd,
            )
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            st = os.fstat(stream.fileno())
            if (
                not r._regular(st)
                or st.st_uid != os.geteuid()
                or st.st_mode & 0o077
                or st.st_size > limit
            ):
                raise r.RetentionError("Unsafe retention job snapshot")
            body = stream.read(limit + 1)
            if len(body) > limit:
                raise r.RetentionError("Unsafe retention job snapshot")
            return body

    def _decode_snapshot(self, body: bytes) -> tuple[dict, bool]:
        saved = json.loads(body)
        if not isinstance(saved, dict):
            raise r.RetentionError("Invalid retention job snapshot")
        # Never resolve or open a snapshot's stored root. A foreign snapshot
        # may only be finished history.
        stored = saved.get("root")
        if (
            not isinstance(stored, str)
            or not stored
            or "\x00" in stored
            or not os.path.isabs(stored)
        ):
            raise r.RetentionError("Invalid retention job snapshot")
        return saved, stored != str(self.path)

    def _load(self) -> None:
        coordinator = self._coordinator
        assert coordinator is not None
        rewrite = None
        migrate = False
        self._load_phase = ("read_checkpoint", r.METADATA)
        with (
            coordinator.lease(),
            r.Root(self.path) as root,
            self._metadata(root) as ledger,
        ):
            # Allow the prerelease's larger v2-in-v1 slot only for migration.
            self._load_phase = ("read_checkpoint", SNAPSHOT)
            current = self._read_snapshot(ledger, SNAPSHOT, PREVIEW_SNAPSHOT_LIMIT)
            self._load_phase = ("read_checkpoint", PREVIEW_SNAPSHOT)
            preview = self._read_snapshot(ledger, PREVIEW_SNAPSHOT, PREVIEW_SNAPSHOT_LIMIT)
            self._load_phase = ("decode_checkpoint", r.METADATA)
            confirmed, report, fingerprint = None, None, None
            if current is not None:
                saved, foreign = self._decode_snapshot(current)
                if saved.get("version") in PREVIEW_VERSIONS:
                    if preview is not None or "confirmed_base_sha256" in saved:
                        raise r.RetentionError("Conflicting retention checkpoints")
                    migrate, preview = True, current
                else:
                    if len(current) > SNAPSHOT_LIMIT:
                        raise r.RetentionError("Unsafe retention job snapshot")
                    report = self._decode_confirmed(saved, foreign)
                    confirmed, fingerprint = saved, hashlib.sha256(current).hexdigest()
            # A committed v4 admission can precede publication of its JSON
            # anchor, including the very first admission. Never silently ignore
            # that database or infer a successor from arbitrary mismatched IDs.
            if ledger.fd is not None:
                try:
                    os.stat(ri.DATABASE, dir_fd=ledger.fd, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    self._preview_protocol = ri.PROTOCOL
                    anchor_body = preview
                    rewrite = lambda: self._load_ret2_checkpoint(anchor_body, fingerprint)
                    preview = None
            if preview is not None:
                saved, foreign = self._decode_snapshot(preview)
                if saved.get("version") == ri.PROTOCOL:
                    # v4's immutable admission anchor stays in the separate slot;
                    # SQLite is the sole authority for approval and later state.
                    if foreign or saved.get("confirmed_base_sha256") != fingerprint:
                        raise r.RetentionError("RET-2 checkpoint superseded or volume changed")
                    self._preview_protocol = ri.PROTOCOL
                    rewrite = lambda: self._load_ret2(saved)
                    preview = None
            if preview is not None:
                saved, foreign = self._decode_snapshot(preview)
                # A migrated prerelease preview implicitly observed no v1 file.
                base = saved.pop("confirmed_base_sha256", None)
                if (
                    saved.get("version") not in PREVIEW_VERSIONS
                    or saved.get("confirmed") is not False
                    or not isinstance(saved.get("id"), str)
                    or (
                        base is not None and (
                            not isinstance(base, str)
                            or len(base) != 64
                            or any(c not in "0123456789abcdef" for c in base)
                            or confirmed is None
                        )
                    )
                ):
                    raise r.RetentionError("Invalid preview checkpoint")
                # A same-ID confirmation always wins. A changed v1 file also
                # wins: the previous release may have run and confirmed its own
                # job in the meantime. Neither case depends on timestamps.
                if base == fingerprint and (
                    confirmed is None or confirmed["id"] != saved["id"]
                ):
                    self._confirmed_base = base
                    rewrite = self._load_preview(saved, foreign, root)
            if self.job is None and report is not None and self._preview_protocol != ri.PROTOCOL:
                assert confirmed is not None
                self.job, self.report = confirmed, report
                if confirmed["state"] not in TERMINAL:
                    confirmed.update(
                        state="interrupted", error="Server restarted; deletion was NOT resumed"
                    )
                    rewrite = self._save
        if (migrate or rewrite is not None) and self.accepting:
            self._load_phase = ("rewrite_checkpoint", r.METADATA)
            with coordinator.lease(exclusive=True):
                # A recovery read already in flight may finish during shutdown.
                # Do not start a new checkpoint write after it returns.
                if self.accepting:
                    if migrate:
                        # One atomic rename: never leave a second authoritative
                        # copy, and never move an unvalidated checkpoint.
                        with r.Root(self.path) as root, self._metadata(root) as ledger:
                            assert ledger.fd is not None
                            os.rename(
                                SNAPSHOT, PREVIEW_SNAPSHOT,
                                src_dir_fd=ledger.fd, dst_dir_fd=ledger.fd,
                            )
                            os.fsync(ledger.fd)
                            ledger._check()
                    if rewrite is not None:
                        rewrite()

    def _load_ret2_checkpoint(self, body: bytes | None, fingerprint: str | None) -> None:
        """Finish only a transactionally recorded admission, never guess a link."""
        with self._ret2_inventory() as inventory:
            inventory.read_schema()
            row = inventory.db.execute("SELECT body FROM state WHERE id=1").fetchone()
            if row is None or len(row[0]) > 16_384:
                raise r.RetentionError("Missing RET-2 admission state")
            raw = json.loads(row[0])
            state = inventory.load(raw["job"])
            admission = state.get("admission")
            saved, foreign = (None, False) if body is None else self._decode_snapshot(body)
            same = (
                saved is not None and saved.get("version") == ri.PROTOCOL
                and inventory.identity(saved) == state["identity"]
                and saved.get("inventory_generation") == state["generation"]
            )
            if admission is None:
                if not same:
                    raise r.RetentionError("RET-2 admission anchor does not match inventory")
                anchor = saved
            else:
                try:
                    anchor = admission["anchor"]
                    predecessor = admission["predecessor"]
                    previous_hash = admission["previous_anchor_sha256"]
                    expected_hash = None if body is None else hashlib.sha256(body).hexdigest()
                    if (
                        state["job"]["state"] != "previewing" or state["job"]["confirmed"]
                        or state["sealed"] or state["done"] or state["windows"]
                        or state["candidate_count"] or state["candidate_bytes"]
                        or state["candidate_allocated"]
                        or inventory.db.execute("SELECT 1 FROM candidates LIMIT 1").fetchone()
                        or inventory.db.execute("SELECT 1 FROM names LIMIT 1").fetchone()
                        or anchor.get("version") != ri.PROTOCOL
                        or anchor.get("state") != "previewing" or anchor.get("confirmed") is not False
                        or anchor.get("confirmed_base_sha256") != fingerprint
                        or not same and previous_hash != expected_hash
                        or same and saved != anchor
                        or not same and saved is not None
                        and saved.get("version") not in (*PREVIEW_VERSIONS, ri.PROTOCOL)
                        or previous_hash is not None and (
                            not isinstance(previous_hash, str) or len(previous_hash) != 64
                            or any(c not in "0123456789abcdef" for c in previous_hash)
                        )
                    ):
                        raise ValueError()
                    inventory.load(anchor)
                    if predecessor is not None:
                        if (
                            predecessor["state"] not in TERMINAL
                            or not isinstance(predecessor["id"], str)
                            or type(predecessor["confirmed"]) is not bool
                        ):
                            raise ValueError()
                        self._validate_foreign_report(
                            {**predecessor["report"], "root": str(self.path)}, str(self.path),
                        )
                        if not same and saved is not None and saved.get("version") == ri.PROTOCOL:
                            if (
                                predecessor["id"] != saved["id"]
                                or predecessor["generation"] != saved.get("inventory_generation")
                                or predecessor["report"]["cutoff_ns"] != saved["cutoff_ns"]
                            ):
                                raise ValueError()
                    elif previous_hash is not None:
                        raise ValueError()
                except (KeyError, TypeError, ValueError):
                    raise r.RetentionError("Invalid RET-2 admission handoff") from None
            if (
                foreign or anchor.get("confirmed_base_sha256") != fingerprint
            ):
                raise r.RetentionError("RET-2 checkpoint superseded or volume changed")
            inventory.load(anchor)
        # No discovery, approval or deletion is admitted until JSON publication
        # and directory fsync settle. A second crash simply replays this handoff.
        if not same:
            self._persist(anchor)
        self._confirmed_base = fingerprint
        self._load_ret2(anchor)

    def _load_ret2(self, anchor: dict) -> None:
        with self._ret2_inventory() as inventory:
            state = inventory.load(anchor)
            state.pop("admission", None)
            job = state["job"]
            # Historical decisions do not authorize more I/O and must not pin a
            # successor to an old root generation. Unfinished work still binds
            # inode + birth time; only mount-local st_dev may change on restart.
            ri.volume_generation(anchor.get("storage_identity"))
            if job["state"] not in TERMINAL:
                ri.validate_volume(inventory.root, anchor["storage_identity"], recovery=True)
            now = time.time_ns()
            if job["state"] not in TERMINAL:
                if not pi.eligible(state["last_active_at"], state["last_started_at"], now):
                    job.update(state="interrupted", error="RET-2 activity is missing, future or older than 168h")
                elif job["state"] == "previewing" and now >= job["preview_deadline_ns"]:
                    job.update(state="failed", error="Preview scan deadline reached")
                elif job["state"] == "ready" and now >= job["expires_ns"]:
                    job.update(state="cancelled", error="Preview confirmation window expired")
                else:
                    state["last_started_at"] = state["last_active_at"] = now
                    if job["confirmed"]:
                        job["last_started_at"] = job["last_active_at"] = now
                        job["resume_count"] += 1
                inventory.save(state)
            pending = inventory.pending()
            identity = r._identity(os.fstat(inventory.root.fd))
        self._publish_ret2(state)
        self._cursor = r.ScanCursor(root_identity=identity, session=pending, done=state["done"])
        self._progress = r.PreviewProgress(r.Report(job["root"], job["cutoff_ns"]))

    def _publish_ret2(self, state: dict) -> None:
        self._ret2_state = state
        self.job = state["job"]
        self.report = r.Report(**state["apply_report" if self.job["confirmed"] else "report"])
        self._last_wall = state["last_active_at"]

    @contextmanager
    def _preview_inventory(self, *, create: bool = False) -> Iterator[pi.Inventory]:
        if self._preview_protocol == ri.PROTOCOL:
            with self._ret2_inventory(create=create) as inventory:
                yield inventory
        else:
            with r.Root(self.path) as root, pi.Inventory.open(root, create=create) as inventory:
                yield inventory

    def _decode_confirmed(self, saved: dict, foreign: bool) -> r.Report | None:
        allowed = TERMINAL if foreign else TERMINAL | {"running", "cancelling"}
        if (
            saved.get("state") not in allowed
            or saved.get("version") != 1
            or saved.get("confirmed") is not True
            or str(uuid.UUID(saved["id"])) != saved["id"]
        ):
            raise r.RetentionError("Invalid retention job snapshot")
        if foreign:
            self._validate_foreign_report(saved.get("report"), saved["root"])
            return None
        return r.Report(**saved.pop("report"))

    @staticmethod
    def _decode_cursor(raw: dict) -> r.ScanCursor:
        if set(raw) != {field.name for field in fields(r.ScanCursor)}:
            raise ValueError()
        cursor = r.ScanCursor(**raw)
        if type(cursor.done) is not bool or any(
            type(n) is not int or not 0 <= n < 2**63
            for n in (cursor.root_cookie, cursor.session_cookie)
        ):
            raise ValueError()
        if cursor.session is not None:
            if not isinstance(cursor.session, str) or cursor.done:
                raise ValueError()
            r.component(cursor.session)
        for key in ("root_identity", "blobs_identity"):
            pair = raw[key]
            if pair is not None:
                if not isinstance(pair, list) or len(pair) != 2 or any(
                    type(n) is not int or not 0 <= n < 2**64 for n in pair
                ):
                    raise ValueError()
                setattr(cursor, key, tuple(pair))
        return cursor

    def _load_preview(
        self, saved: dict, foreign: bool, root: r.Root
    ) -> Callable[[], None] | None:
        """Restore only unconfirmed state, with its original cutoff and budget."""
        try:
            state = saved["state"]
            if (
                type(saved["version"]) is not int
                or saved["confirmed"] is not False
                or str(uuid.UUID(saved["id"])) != saved["id"]
                or state not in {"previewing", "ready", "cancelled", "failed", "interrupted"}
                or (foreign and state not in TERMINAL)
            ):
                raise ValueError()
            started = saved["preview_started_ns"]
            deadline = saved["preview_deadline_ns"]
            cutoff = saved["cutoff_ns"]
            wall = saved.pop("checkpoint_ns")
            windows = saved["windows"]
            if (
                any(
                    type(n) is not int or not 0 <= n < 2**63
                    for n in (started, deadline, cutoff, wall, windows)
                )
                or not started <= wall
                or not started < deadline <= started + PREVIEW_MAX_NS
                or cutoff != r.cutoff_for(r.duration_ns(saved["older_than"]), started)
                or type(saved["recovery_rows"]) is not int
                or saved["recovery_rows"] != 0
            ):
                raise ValueError()
            expires = saved.get("expires_ns")
            if state == "ready" and (
                type(expires) is not int
                or not started <= expires - READY_NS <= min(wall, deadline)
            ):
                raise ValueError()
            raw = saved.pop("report")
            self._validate_foreign_report(raw, saved["root"])
            report = r.Report(**raw)
            if report.cutoff_ns != cutoff or report.deleted or len(report.samples) > 5:
                raise ValueError()
            cursor = self._decode_cursor(saved.pop("cursor"))
            if (
                (cursor.root_identity is None and (windows or cursor != r.ScanCursor()))
                or (state == "ready" and not cursor.done)
            ):
                raise ValueError()
            mount = saved.pop("mount")
            if mount is not None and (not isinstance(mount, str) or len(mount) > 128):
                raise ValueError()
            progress = self._decode_progress(saved.pop("progress"), report, cursor)
        except (ValueError, TypeError, AttributeError, KeyError, r.RetentionError):
            raise r.RetentionError("Invalid preview checkpoint") from None
        if foreign:
            return None

        self._preview_protocol = saved["version"]
        saved["version"] = 1  # The public job schema is unchanged.
        self.job, self.report, self._cursor = saved, report, cursor
        self._progress = progress
        self._last_wall = wall
        if state in TERMINAL:
            return None
        now = time.time_ns()
        same_mount = mount is not None and mount == self._mount
        if now < wall:
            saved.update(state="interrupted", error="Clock moved backwards; preview was not resumed")
        elif state == "previewing" and now >= deadline:
            saved.update(state="failed", error="Preview scan deadline reached")
        elif state == "ready" and expires is not None and now >= expires:
            saved.update(state="cancelled", error="Preview confirmation window expired")
        elif (
            same_mount and cursor.root_identity is not None
            and cursor.root_identity != r._identity(os.fstat(root.fd))
        ):
            saved.update(state="interrupted", error="Blob root changed since preview")
        elif self._preview_protocol == PREVIEW_VERSION:
            # Inventory transactions and recovery activity require EX ownership.
            # Never reuse a cookie across *any* process replacement.
            return self._recover_inventory
        elif not same_mount and state == "previewing" and windows:
            # Never trust an old cookie on a different mount. Rebuild the
            # estimate from completed sessions, not partial window counts.
            self.report = r.Report(**asdict(progress.report))
            progress.baseline = None
            self._cursor = r.ScanCursor()
            saved.update(windows=0, recovered_sessions=len(progress.completed))
        else:
            return None
        return self._checkpoint_preview

    @pi.retry
    def _recover_inventory(self) -> None:
        job = self.job
        assert job is not None and self.report is not None
        # Called only by _load under the writer lease, outside HTTP startup.
        with r.Root(self.path) as root, pi.Inventory.open(root) as inventory:
            state = inventory.load(job)
            now = time.time_ns()  # Gate at recovery commit, not initial read.
            if (
                state["windows"] < job["windows"]
                or any(
                    state["report"][key] < getattr(self.report, key)
                    for key in r.PREVIEW_COUNTERS
                )
                or (
                    type(state.get("last_started_at")) is int
                    and state["last_started_at"] < job["preview_started_ns"]
                )
            ):
                raise r.RetentionError("Preview inventory regressed behind its checkpoint")
            if not pi.eligible(state.get("last_active_at"), state.get("last_started_at"), now):
                raise r.RetentionError("Preview recovery activity is missing, future or older than 168h")
            if now < self._last_wall:
                raise r.RetentionError("Clock moved backwards during preview recovery")
            if job["state"] == "previewing" and now >= job["preview_deadline_ns"]:
                raise r.RetentionError("Preview scan deadline reached during recovery")
            if job["state"] == "ready" and (
                now >= job["expires_ns"] or not state["done"]
                or state["report"] != asdict(self.report)
            ):
                raise r.RetentionError("Ready preview inventory does not match or has expired")
            pending = inventory.pending()
            identity = r._identity(os.fstat(root.fd))
            state["last_started_at"] = state["last_active_at"] = now
            inventory.save(state)
        # Publish only after the durable recovery transaction has succeeded.
        if job["state"] == "previewing":
            self.report = r.Report(**state["report"])
            job["windows"] = state["windows"]
            self._cursor = r.ScanCursor(
                root_identity=identity, session=pending, done=state["done"],
            )
            self._progress = r.PreviewProgress(r.Report(self.report.root, self.report.cutoff_ns))
        self._last_wall = now

    @classmethod
    def _decode_progress(
        cls, raw: dict, live: r.Report, cursor: r.ScanCursor
    ) -> r.PreviewProgress:
        encoded = base64.b64decode(raw["completed"], validate=True)
        size = 32  # SHA-256 binary digest
        count, remainder = divmod(len(encoded), size)
        if remainder or count > r.PREVIEW_SESSION_LIMIT:
            raise ValueError()
        completed = {encoded[i:i + size] for i in range(0, len(encoded), size)}
        if len(completed) != count:
            raise ValueError()

        def decode_report(report: dict) -> r.Report:
            cls._validate_foreign_report(report, live.root)
            value = r.Report(**report)
            if (
                value.cutoff_ns != live.cutoff_ns
                or value.deleted
                or len(value.samples) > 5
                or any(getattr(value, k) > getattr(live, k) for k in r.PREVIEW_COUNTERS)
            ):
                raise ValueError()
            return value

        stable = decode_report(raw["report"])
        baseline = raw["baseline"]
        if baseline is not None and (cursor.session is None or count >= r.PREVIEW_SESSION_LIMIT):
            raise ValueError()
        return r.PreviewProgress(
            stable, completed, None if baseline is None else decode_report(baseline)
        )

    def _save(self) -> None:
        """Persist confirmed progress in the previous release's format under EX."""
        job, report = self.job, self.report
        assert job is not None and job["confirmed"]
        assert report is not None
        self._save_confirmed({**job, **(self._terminal or {})}, report)

    def _save_confirmed(self, job: dict, report: r.Report) -> None:
        self._persist({**job, "report": asdict(report)})

    def _save_preview(
        self, job: dict, report: r.Report, cursor: r.ScanCursor, progress: r.PreviewProgress
    ) -> None:
        self._persist(self._preview_snapshot(job, report, cursor, progress))

    def _preview_snapshot(
        self, job: dict, report: r.Report, cursor: r.ScanCursor, progress: r.PreviewProgress
    ) -> dict:
        assert job["confirmed"] is False
        if self._preview_protocol == PREVIEW_VERSION:
            # v3 persists logical progress only; even same-mount process
            # replacements must enumerate anew. v2 remains byte-compatible.
            cursor = copy.copy(cursor)
            cursor.root_cookie = cursor.session_cookie = 0
            cursor.blobs_identity = None
        return {
            **job, "version": self._preview_protocol, "checkpoint_ns": self._last_wall,
            "confirmed_base_sha256": self._confirmed_base,
            "mount": self._mount, "report": asdict(report), "cursor": asdict(cursor),
            "progress": {
                "completed": base64.b64encode(b"".join(progress.completed)).decode("ascii"),
                "report": asdict(progress.report),
                "baseline": asdict(progress.baseline) if progress.baseline is not None else None,
            },
        }

    def _checkpoint_preview(self) -> None:
        assert self.job is not None and self.report is not None
        assert self._progress is not None
        if self._preview_protocol == ri.PROTOCOL:
            return  # The inventory transaction is already the authoritative checkpoint.
        self._save_preview(self.job, self.report, self._cursor, self._progress)

    def _persist(self, saved: dict) -> None:
        body = json.dumps(saved, separators=(",", ":")).encode()
        preview = saved["version"] in (*PREVIEW_VERSIONS, ri.PROTOCOL)
        limit = PREVIEW_SNAPSHOT_LIMIT if preview else SNAPSHOT_LIMIT
        if len(body) > limit:
            raise r.RetentionError("Retention job checkpoint exceeds size limit")
        kind = "preview" if preview else "confirmed"
        snapshot = PREVIEW_SNAPSHOT if preview else SNAPSHOT

        for attempt in range(1, CHECKPOINT_WRITE_ATTEMPTS + 1):
            step = "open_blob_root"

            def set_step(value: str) -> None:
                nonlocal step
                step = value

            try:
                with r.Root(self.path) as root:
                    set_step("ensure_metadata")
                    created = r._ensure_metadata(root)
                    # Validate metadata without requiring writable ledger recovery.
                    set_step("open_metadata")
                    with self._metadata(root) as ledger:
                        assert ledger.fd is not None
                        if created or preview:
                            # Retry parent sync even if an earlier preview attempt
                            # created this directory but did not persist its entry.
                            set_step("fsync_blob_root")
                            os.fsync(root.fd)
                        set_step("open_staging")
                        self._write_snapshot(ledger, body, snapshot, set_step=set_step)
                        set_step("close_metadata")
                    set_step("close_blob_root")
                return
            except OSError as exc:
                error, errno_value = _checkpoint_error_fields(exc)
                retryable = exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK)
                if retryable and attempt < CHECKPOINT_WRITE_ATTEMPTS:
                    logger.warning(
                        "retention_checkpoint_io_retry kind=%s step=%s "
                        "attempt=%s errno=%s",
                        kind,
                        step,
                        attempt,
                        errno_value,
                    )
                    # The serialized body is identical across attempts. Restart
                    # the atomic write so partial staging data is never trusted.
                    time.sleep(CHECKPOINT_RETRY_DELAY_SECONDS * attempt)
                    continue
                logger.error(
                    "retention_checkpoint_io_failed kind=%s step=%s "
                    "attempt=%s error=%s errno=%s",
                    kind,
                    step,
                    attempt,
                    error,
                    errno_value,
                )
                raise

    @staticmethod
    def _write_snapshot(
        ledger: r.Ledger,
        body: bytes,
        snapshot: str,
        *,
        set_step: Callable[[str], None] | None = None,
    ) -> None:
        name = snapshot.removesuffix(".json") + ".tmp"
        assert ledger.fd is not None
        mark = set_step or (lambda _: None)
        flags = os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC
        mark("open_staging")
        try:
            fd = os.open(name, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=ledger.fd)
            created = True
        except FileExistsError:
            # A prior crash may leave this file. Never follow or clean it up.
            fd = os.open(name, flags, dir_fd=ledger.fd)
            created = False
        with os.fdopen(fd, "wb") as stream:
            mark("inspect_staging")
            st = os.fstat(stream.fileno())
            named = os.stat(name, dir_fd=ledger.fd, follow_symlinks=False)
            if r._identity(named) != r._identity(st):
                raise r.UnsafeMetadataDirectory(
                    "Retention checkpoint temporary file was replaced"
                )
            if any(
                not r._regular(s) or s.st_uid != os.geteuid() or s.st_mode & 0o077
                for s in (named, st)
            ):
                # Only this attempt's empty staging file, under the maintenance
                # writer lease; never remove a previous checkpoint, tmp or DB.
                if created and st.st_size == 0:
                    mark("remove_unsafe_staging")
                    os.unlink(name, dir_fd=ledger.fd)
                    mark("fsync_staging_directory")
                    os.fsync(ledger.fd)
                raise r.UnsafeMetadataDirectory(
                    "Unsafe retention checkpoint temporary file"
                )
            mark("truncate_staging")
            os.ftruncate(stream.fileno(), 0)
            mark("write_staging")
            stream.write(body)
            mark("flush_staging")
            stream.flush()
            mark("fsync_staging")
            os.fsync(stream.fileno())
            mark("close_staging")
        mark("verify_metadata")
        ledger._check()
        mark("replace_snapshot")
        os.replace(name, snapshot, src_dir_fd=ledger.fd, dst_dir_fd=ledger.fd)
        mark("fsync_metadata_directory")
        os.fsync(ledger.fd)
        mark("verify_replaced_metadata")
        ledger._check()

    def status(self, job_id: str | None = None) -> dict:
        self.require_loaded()
        job, report = self.job, self.report
        if job is None or (job_id is not None and job["id"] != job_id):
            raise JobNotFound("No matching current blob-prune job")
        assert report is not None
        return {**job, "report": asdict(report)}

    def _clock(self) -> None:
        now = time.time_ns()
        if now < self._last_wall:
            raise r.RetentionError(
                "Clock moved backwards; job stopped without widening cutoff"
            )
        self._last_wall = now

    @staticmethod
    def _deadline(until_ns: int) -> float:
        return time.monotonic() + max(0, until_ns - time.time_ns()) / 10**9

    @staticmethod
    def _expired(deadline: float, until_ns: int) -> bool:
        return time.monotonic() >= deadline or time.time_ns() >= until_ns

    async def preview(self, older_than: str) -> dict:
        async with self.guard:
            self.require_loaded()
            if not self.accepting:
                raise JobConflict("Server is shutting down")
            current = self.job
            expired_ready = (
                current is not None and current["state"] == "ready"
                and self._expired(self._ready_deadline, current["expires_ns"])
            )
            if (self.task is not None and not self.task.done()) or (
                current is not None and current["state"] not in TERMINAL and not expired_ready
            ):
                raise JobConflict("Cancel the current preview/job before replacing it")
            started = time.time_ns()
            cutoff = r.cutoff_for(r.duration_ns(older_than), started)
            self._last_wall = started
            report, cursor = r.Report(str(self.path), cutoff), r.ScanCursor()
            job = {
                "version": 1,
                "id": str(uuid.uuid4()),
                "root": str(self.path),
                "state": "previewing",
                "confirmed": False,
                "older_than": older_than,
                "cutoff_ns": cutoff,
                "preview_started_ns": started,
                "preview_deadline_ns": started + PREVIEW_MAX_NS,
                "error": None,
                "phase": "scan",
                "windows": 0,
                "recovery_rows": 0,
                "preview_kind": "live estimate; apply rescans the frozen cutoff",
            }
            if NEW_PREVIEW_PROTOCOL == ri.PROTOCOL:
                # Optional generation/owner I/O belongs to maintenance, never
                # the listener startup path. No fallback to unsafe generations.
                def identify() -> None:
                    with r.Root(self.path) as root:
                        self._acquire_ret2_owner(root)

                try:
                    await self._work(identify, exclusive=True)
                except (OSError, r.RetentionError) as exc:
                    raise JobUnavailable("Online retention root generation unavailable") from exc
                job.update(
                    protocol_version=ri.PROTOCOL,
                    storage_identity=self._root_generation,
                    inventory_generation=str(uuid.uuid4()),
                    preview_kind="sealed candidate generations; apply never rescans",
                )
            # Publish the UUID only once the initial checkpoint is durable.
            # A cancelled requester must not leave a durable job with no task.
            admission = asyncio.create_task(self._admit_preview(job, report, cursor))
            try:
                return await asyncio.shield(admission)
            except asyncio.CancelledError:
                await admission
                raise

    async def _admit_preview(
        self, job: dict, report: r.Report, cursor: r.ScanCursor
    ) -> dict:
        progress = r.PreviewProgress(r.Report(report.root, report.cutoff_ns))
        self._preview_protocol = NEW_PREVIEW_PROTOCOL
        if self._preview_protocol == ri.PROTOCOL:
            try:
                await self._admit_ret2(job, report, cursor, progress)
            except Exception as exc:
                # Publication/SQLite commit errors can be ambiguous. Do not let
                # another request overwrite the only recoverable handoff.
                self._admission_uncertain = True
                raise JobUnavailable("Preview admission checkpoint uncertain; restart to recover") from exc

        def admit() -> None:
            step = "read_confirmed_checkpoint"
            try:
                with r.Root(self.path) as root, self._metadata(root) as ledger:
                    current = self._read_snapshot(ledger, SNAPSHOT, SNAPSHOT_LIMIT)
                self._confirmed_base = (
                    None if current is None else hashlib.sha256(current).hexdigest()
                )
                step = "write_initial_checkpoint"
                with self._preview_inventory(create=True) as inventory:
                    inventory.initialize(job, report)
                step = "write_initial_checkpoint"
                self._save_preview(job, report, cursor, progress)
            except (r.UnsafeMetadataDirectory, PermissionError) as exc:
                logger.warning(
                    "retention_preview_refused operation=admit_preview step=%s %s",
                    step, _checkpoint_failure_reason(exc),
                )
                if isinstance(exc, PermissionError):
                    raise JobUnavailable("Access denied to retention metadata") from exc
                raise JobUnavailable(str(exc)) from exc

        if self._preview_protocol != ri.PROTOCOL:
            await self._work(admit, exclusive=True)
        self.job, self.report, self._cursor = job, report, cursor
        self._progress = progress
        self._scan_deadline = self._deadline(job["preview_deadline_ns"])
        self.cancel_requested.clear()
        self.task = asyncio.create_task(self._preview())
        return self.status()

    async def _admit_ret2(
        self, job: dict, report: r.Report, cursor: r.ScanCursor, progress: r.PreviewProgress
    ) -> None:
        def prepare() -> tuple[dict, dict | None]:
            with r.Root(self.path) as root, self._metadata(root) as ledger:
                current = self._read_snapshot(ledger, SNAPSHOT, SNAPSHOT_LIMIT)
                previous = self._read_snapshot(ledger, PREVIEW_SNAPSHOT, PREVIEW_SNAPSHOT_LIMIT)
            self._confirmed_base = None if current is None else hashlib.sha256(current).hexdigest()
            prior = None
            if self.job is not None:
                old = copy.deepcopy(self.job)
                if old["state"] == "ready" and self._expired(self._ready_deadline, old["expires_ns"]):
                    old.update(state="cancelled", error="Preview confirmation window expired")
                if old["state"] not in TERMINAL:
                    raise JobConflict("Previous RET-2 job is not terminal")
                assert self.report is not None
                prior = {"job": old, "report": asdict(self.report)}
            return {
                "previous_anchor_sha256": None if previous is None else hashlib.sha256(previous).hexdigest(),
                # Preserve the terminal decision and counters, not a second
                # inventory/history chain or unbounded diagnostic samples.
                "predecessor": None if prior is None else {
                    "id": old["id"], "generation": old.get("inventory_generation"),
                    "state": old["state"], "confirmed": old["confirmed"],
                    "report": {
                        k: v for k, v in prior["report"].items() if k not in {"root", "samples"}
                    },
                },
                "anchor": self._preview_snapshot(job, report, cursor, progress),
            }, prior

        admission, prior = await self._work(prepare, exclusive=True)

        def stage() -> bool:
            with self._ret2_inventory(create=True) as inventory:
                tables = inventory.db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone()
                if tables is not None:
                    if prior is None:
                        raise r.RetentionError("Unanchored RET-2 inventory cannot be replaced")
                    state = inventory.load(prior["job"])
                    old = state["job"]
                    if old["state"] == "ready" and time.time_ns() >= old["expires_ns"]:
                        old.update(state="cancelled", error="Preview confirmation window expired")
                        inventory.save(state)
                    if old != prior["job"] or old["state"] not in TERMINAL:
                        raise r.RetentionError("RET-2 predecessor terminal decision changed")
                    if inventory.reclaim(state):
                        return True
                # Only one inventory ever exists. Replace its now-empty terminal
                # state and the bounded predecessor receipt in the SAME commit.
                inventory.initialize(job, report)
                state = inventory.load(job)
                state["admission"] = admission
                inventory.save(state)
                return False

        while await self._work(stage, exclusive=True):
            await asyncio.sleep(0.05)

        def publish() -> None:
            self._save_preview(job, report, cursor, progress)
            with self._ret2_inventory() as inventory:
                state = inventory.load(job)
                state.pop("admission")
                inventory.save(state)

        await self._work(publish, exclusive=True)

    def _validate_preview(self) -> None:
        if not self.accepting or self.cancel_requested.is_set():
            return
        report = self.report
        assert report is not None
        try:
            with r.Root(self.path) as root, r.Ledger(root):
                pass
        except sqlite3.OperationalError as exc:
            if (
                getattr(exc, "sqlite_errorcode", None)
                != sqlite3.SQLITE_READONLY_ROLLBACK
            ):
                raise
            report.recovery_required = True

    async def _scan(self, *, applying: bool) -> None:
        job, report = self.job, self.report
        assert job is not None and report is not None
        cursor = r.ScanCursor() if applying else self._cursor
        checkpoint_at = time.monotonic() + PREVIEW_CHECKPOINT_SECONDS

        def scan_window() -> list[r.Candidate] | None:
            # Time may have passed while queued for the filesystem lease.
            if not applying:
                if not self.accepting or self.cancel_requested.is_set():
                    return None
                if self._expired(self._scan_deadline, job["preview_deadline_ns"]):
                    raise r.RetentionError("Preview scan deadline reached")
            if not applying and self._preview_protocol in INVENTORY_VERSIONS:
                return self._inventory_window()
            return r.scan_window(
                self.path,
                cursor,
                report,
                job["preview_started_ns"],
                progress=None if applying else self._progress,
            )

        def checkpoint() -> None:
            if self.accepting and not self.cancel_requested.is_set():
                self._checkpoint_preview()

        while not cursor.done and not self.cancel_requested.is_set():
            self._clock()
            if not applying:
                if not self.accepting:
                    break
                if self._expired(self._scan_deadline, job["preview_deadline_ns"]):
                    raise r.RetentionError("Preview scan deadline reached")
            durable = not applying and self._preview_protocol in INVENTORY_VERSIONS
            items = await self._work(scan_window, exclusive=durable)
            if items is None:
                break
            if not durable:
                job["windows"] += 1
            if not applying and self.accepting and time.monotonic() >= checkpoint_at:
                self._preview_stage = "periodic_checkpoint"
                await self._work(checkpoint, exclusive=True)
                self._preview_stage = "scan"
                checkpoint_at = time.monotonic() + PREVIEW_CHECKPOINT_SECONDS
            if applying and items and not self.cancel_requested.is_set():
                await self._batch(items)
            else:
                # Inventory commits take the writer lease too. Give foreground
                # work the same inter-batch interval as confirmed EX batches.
                await asyncio.sleep(0.05 if durable else 0.001)

    @pi.retry
    def _inventory_window(self) -> list[r.Candidate]:
        job, report, progress = self.job, self.report, self._progress
        assert job is not None and report is not None and progress is not None
        cursor = copy.deepcopy(self._cursor)
        report, progress = copy.deepcopy(report), copy.deepcopy(progress)
        with self._preview_inventory() as inventory:
            state = inventory.load(job)
            progress.inventory = inventory
            try:
                if inventory.cleaning is not None:
                    # Do not discover another session until EOF cleanup has
                    # reclaimed the previous one's keys. At most 512 rows per
                    # lease; a crash cannot re-enter a partly reclaimed scan.
                    inventory.cleanup()
                    cursor.session = None
                    cursor.session_cookie = 0
                    cursor.blobs_identity = None
                    items = []
                else:
                    items = r.scan_window(
                        self.path, cursor, report, job["preview_started_ns"],
                        progress=progress,
                    )
                    if isinstance(inventory, ri.Inventory):
                        captured = []
                        assert self._root_generation is not None
                        for item in items:
                            outcome = inventory.add(
                                item, root_device=self._root_generation["root_device"],
                            )
                            if outcome is not None:
                                # scan_window already counted this provisional
                                # candidate. Commit only successfully captured
                                # membership, counters and diagnostic samples.
                                report.files -= 1
                                report.logical_bytes -= item.fp[2]
                                report.allocated_bytes -= item.allocated
                                setattr(report, outcome, getattr(report, outcome) + 1)
                                if item.uri in report.samples:
                                    report.samples.remove(item.uri)
                                continue
                            captured.append(item)
                            state["candidate_count"] += 1
                            state["candidate_bytes"] += item.fp[2]
                            state["candidate_allocated"] += item.allocated
                        items = captured
            finally:
                progress.inventory = None
            now = time.time_ns()
            if now < state["last_active_at"]:
                raise r.RetentionError("Clock moved backwards during preview")
            if now >= job["preview_deadline_ns"]:
                raise r.RetentionError("Preview scan deadline reached")
            if inventory.changed or cursor.done != state["done"]:
                state["last_active_at"] = now
            state.update(
                report=asdict(report), windows=job["windows"] + 1,
                done=cursor.done, cleaning=inventory.cleaning,
            )
            if self._preview_protocol == ri.PROTOCOL:
                state["job"] = {**job, "windows": state["windows"]}
            inventory.save(state)
        # Do not expose uncommitted counters/EOF to status, cancellation, or
        # checkpoints. An uncertain commit fails maintenance, never replays it.
        self.report, self._progress = report, progress
        self._cursor.__dict__.update(cursor.__dict__)
        job["windows"] = state["windows"]
        return items

    async def _preview(self) -> None:
        job = self.job
        assert job is not None
        prior_error: Exception | None = None
        self._preview_stage = "validation"
        try:
            if self.accepting and not self.cancel_requested.is_set():
                await self._work(self._validate_preview)
            self._preview_stage = "scan"
            await self._scan(applying=False)
            self._clock()
            if self._expired(self._scan_deadline, job["preview_deadline_ns"]):
                raise r.RetentionError("Preview scan deadline reached")
        except Exception as exc:  # noqa: BLE001 - Fail the preview without exposing arbitrary error text.
            prior_error = exc
            error, errno_value = _checkpoint_error_fields(exc)
            logger.error(
                "retention_preview_failed stage=%s errno=%s error=%s",
                self._preview_stage,
                errno_value,
                error,
            )
            outcome = {"state": "failed", "error": self._error(exc)}
        else:
            outcome = {}
        async with self.guard:
            if self.job is not None and self.job["state"] in TERMINAL:
                # Protocol-4 cancellation may already have committed while this
                # worker was draining its admitted scan window.
                return
            if self.cancel_requested.is_set():
                outcome = {"state": "cancelled", "phase": "finished", "error": None}
            elif not self.accepting:
                # No shutdown-only write: the previous atomic checkpoint is
                # sufficient, even if it is the initial (empty) one.
                return
            elif not outcome:
                expires = self._last_wall + READY_NS
                outcome = {"state": "ready", "phase": "ready", "expires_ns": expires}
                self._ready_deadline = self._deadline(expires)
            await self._finish_preview(outcome, prior_error=prior_error)

    async def _finish_preview(
        self, outcome: dict, *, prior_error: Exception | None = None
    ) -> None:
        """Checkpoint before publishing ready, cancel, or failure."""
        job, report = self.job, self.report
        progress = self._progress
        assert job is not None and report is not None and progress is not None

        def save() -> bool:
            if not self.accepting and outcome["state"] != "cancelled":
                return False
            if self._preview_protocol == ri.PROTOCOL:
                with self._ret2_inventory() as inventory:
                    state = inventory.load(job)
                    if outcome["state"] == "ready":
                        if (
                            not state["done"] or state["cleaning"] is not None
                            or state["candidate_count"] != report.files
                            or state["candidate_bytes"] != report.logical_bytes
                            or state["candidate_allocated"] != report.allocated_bytes
                        ):
                            raise r.RetentionError("Incomplete RET-2 inventory seal")
                        state["sealed"] = True
                        outcome["ready_at"] = outcome["expires_ns"] - READY_NS
                    state["job"] = {**job, **outcome}
                    state["last_active_at"] = time.time_ns()
                    inventory.save(state)
            else:
                self._save_preview({**job, **outcome}, report, self._cursor, progress)
            return True

        try:
            if not await self._work(save, exclusive=True):
                return
        except Exception as exc:  # noqa: BLE001 - Never certify a failed checkpoint.
            error, errno_value = _checkpoint_error_fields(exc)
            prior_error_type, prior_errno = (
                _checkpoint_error_fields(prior_error)
                if prior_error is not None
                else ("none", "unknown")
            )
            logger.error(
                "retention_preview_checkpoint_failed "
                "pre_checkpoint_state=%s pre_checkpoint_error=%s "
                "pre_checkpoint_errno=%s checkpoint_error=%s checkpoint_errno=%s",
                outcome.get("state", "unknown"),
                prior_error_type,
                prior_errno,
                error,
                errno_value,
            )
            if outcome["state"] == "cancelled":
                # The old snapshot may still be current. Keep this UUID
                # retryable and block confirmation while cancellation is pending.
                job["error"] = "Cancellation checkpoint unavailable; cancellation not confirmed"
                return
            outcome = {"state": "failed", "error": f"Checkpoint failed: {self._error(exc)}"}
        job.update(outcome)

    @staticmethod
    def _error(exc: Exception) -> str:
        # Never include payloads, credentials, or arbitrary DB statements.
        return (
            str(exc)[:512]
            if isinstance(exc, r.RetentionError)
            else f"Filesystem/ledger failure ({type(exc).__name__})"
        )

    async def start(self, job_id: str, confirmation: str) -> dict:
        async with self.guard:
            self.status(job_id)
            job = self.job
            assert job is not None
            if (
                self._preview_protocol == ri.PROTOCOL
                and job["confirmed"] and confirmation == "prune"
            ):
                # Observational replay: no renewed approval, activity or worker.
                return self.status(job_id)
            if not self.accepting or job["state"] != "ready":
                raise JobConflict("Only a current ready preview may start")
            if self.cancel_requested.is_set():
                raise JobConflict("Preview cancellation is pending")
            if confirmation != "prune":
                raise JobConflict("Exact confirmation 'prune' is required")
            try:
                self._clock()
            except r.RetentionError as exc:
                await self._finish_preview(
                    {"state": "failed", "error": str(exc)}, prior_error=exc
                )
                raise JobConflict(str(exc)) from exc
            if self._expired(self._ready_deadline, job["expires_ns"]):
                raise JobConflict(
                    "Preview expired; cancel it and request a new preview"
                )
            # Do not acknowledge consent until v1 durably supersedes the old
            # ready preview. A lost requester must not interrupt this handoff.
            confirmation_task = asyncio.create_task(self._confirm(job))
            try:
                return await asyncio.shield(confirmation_task)
            except asyncio.CancelledError:
                await confirmation_task
                raise

    async def _confirm(self, job: dict) -> dict:
        report = self.report
        assert report is not None
        confirmed = {**job, "confirmed": True, "state": "running", "phase": "checkpoint"}
        if self._preview_protocol == ri.PROTOCOL:
            def approve() -> dict:
                with self._ret2_inventory() as inventory:
                    state = inventory.load(job)
                    now = time.time_ns()
                    current = state["job"]
                    if (
                        current["state"] != "ready" or not state["sealed"]
                        or state["approval"] is not None
                        or not current["ready_at"] <= now < current["expires_ns"]
                        or self.cancel_requested.is_set() or not self.accepting
                    ):
                        raise JobConflict("RET-2 inventory is not ready for approval")
                    confirmed.update(
                        approved_at=now, first_started_at=now, last_started_at=now,
                        last_active_at=now, resume_count=0, unresolved=0, phase="delete",
                    )
                    state.update(
                        job=confirmed, last_active_at=now, last_started_at=now,
                        approval={
                            "id": job["id"], "generation": state["generation"],
                            "cutoff_ns": job["cutoff_ns"], "storage_identity": state["storage_identity"],
                            "approved_at": now,
                        },
                        apply_report=asdict(r.Report(str(self.path), job["cutoff_ns"])),
                    )
                    inventory.save(state)
                return state
            try:
                state = await self._work(approve, exclusive=True)
            except Exception as exc:
                self._confirmation_uncertain = True
                raise JobUnavailable("Approval commit uncertain; restart to recover this UUID") from exc
            self._publish_ret2(state)
            self.task = asyncio.create_task(self._apply_ret2())
            return self.status()
        try:
            await self._work(lambda: self._save_confirmed(confirmed, report), exclusive=True)
        except Exception as exc:  # A post-replace failure is ambiguous.
            logger.error("Retention confirmation checkpoint unavailable (%s)", type(exc).__name__)
            self._confirmation_uncertain = True
            raise JobUnavailable("Confirmation checkpoint uncertain; restart to recover") from exc
        self.job = confirmed
        self.task = asyncio.create_task(self._apply())
        return self.status()

    async def _batch(self, items: list[r.Candidate], *, recovery: bool = False) -> None:
        # Already admitted work finishes before cancellation is honored.
        report = self.report
        assert report is not None
        self._clock()

        def admitted() -> None:
            if not self.cancel_requested.is_set():
                r.apply_batch(self.path, items, report, recovery=recovery)

        await self._work(admitted, exclusive=True)
        await self._work(self._save, exclusive=True)
        await asyncio.sleep(0.05)

    def _ret2_matches(self, root: r.Root, row: tuple) -> bool | None:
        """None is absence, False is a changed physical generation."""
        address = r.exact_address(os.fsdecode(row[0]))
        try:
            with root.blobs(address.session) as fd:
                st = os.stat(address.filename, dir_fd=fd, follow_symlinks=False)
                assert self.job is not None and self._root_generation is not None
                expected = ri.Inventory.fingerprint(
                    row, self.job, self._root_generation["root_device"],
                )
                return (
                    r._regular(st) and r.fingerprint(st) == expected
                    and ri.birth_ns(fd, address.filename) == row[2]
                )
        except FileNotFoundError:
            return None

    def _ret2_batch(self) -> bool:
        """One bounded EX lease; all logical effects commit per candidate.

        The filesystem and SQLite are intentionally not claimed atomic. A crash
        in their gap leaves an intent and must not manufacture deletion credit.
        No use of legacy recovery_page/_unlink (which settle absent names).
        """
        if not self.accepting or self.cancel_requested.is_set():
            return False
        job = self.job
        assert job is not None
        with self._ret2_inventory() as inventory:
            state = inventory.load(job)
            if state["job"]["state"] != "running":
                self._publish_ret2(state)
                return False
            rows = inventory.rows()
        if not rows:
            with self._ret2_inventory() as inventory:
                state = inventory.load(job)
                report = state["apply_report"]
                settled = sum(report[key] for key in ("deleted", "changed", "skipped", "errors"))
                if settled != state["candidate_count"]:
                    raise r.RetentionError("Sealed membership and settlement accounting disagree")
                state["job"].update(
                    state="interrupted" if state["job"].get("unresolved", 0) else "completed",
                    phase="finished",
                    error="Unresolved deletion intents; no credit for uncertain outcomes"
                    if state["job"].get("unresolved", 0) else None,
                )
                inventory.save(state)
            self._publish_ret2(state)
            return False
        started = time.monotonic_ns()
        for row in rows:
            ri.Inventory.validate_row(row, job)
            if not self.accepting or self.cancel_requested.is_set():
                break
            # Establish intent in its own durable transaction before even
            # writing the expiry tombstone, and never admit a legacy record.
            with self._ret2_inventory() as inventory:
                state = inventory.load(job)
                if state["job"]["state"] != "running":
                    return False
                match = self._ret2_matches(inventory.root, row)
                if match is not True:
                    inventory.settle(
                        state, row, "changed" if match is False
                        else "unresolved" if row[4] == "intent" else "skipped",
                    )
                elif row[4] == "pending":
                    with r.Ledger(inventory.root, writable=True) as ledger:
                        record = ledger.db.execute(
                            "SELECT dev,ino,size,mtime_ns,ctime_ns,pending FROM expiry WHERE uri=?",
                            (os.fsdecode(row[0]),),
                        ).fetchone()
                        # A fresh sealed preview and approval may reclaim an
                        # original file left by a cancelled tombstone/unlink gap.
                        # The tombstone is not authority; mismatched replacements
                        # and settled records remain untouched.
                        if record is not None and (
                            tuple(record[1:5]) != tuple(json.loads(row[1]))[1:5]
                            or record[5] != 1
                        ):
                            inventory.settle(state, row, "skipped")
                        else:
                            inventory.db.execute(
                                "UPDATE candidates SET status='intent' WHERE uri=? AND status='pending'",
                                (row[0],),
                            )
                            row = (*row[:4], "intent")
                            inventory.touch(state)
                            inventory.save(state)
                perform = match is True and row[4] == "intent"
            self._publish_ret2(state)
            if perform:
                with self._ret2_inventory() as inventory:
                    state = inventory.load(job)
                    root = inventory.root
                    with root.checked_batch(), r.Ledger(root, writable=True) as ledger:
                        assert self._root_generation is not None
                        item = r.Candidate(
                            os.fsdecode(row[0]),
                            ri.Inventory.fingerprint(row, job, self._root_generation["root_device"]),
                            row[3],
                        )
                        record = ledger.db.execute(
                            "SELECT dev,ino,size,mtime_ns,ctime_ns,pending FROM expiry WHERE uri=?",
                            (item.uri,),
                        ).fetchone()
                        match = self._ret2_matches(root, row)
                        if match is not True:
                            inventory.settle(state, row, "changed" if match is False else "unresolved")
                        elif record is not None and (
                            tuple(record[1:5]) != item.fp[1:] or record[5] != 1
                        ):
                            inventory.settle(state, row, "unresolved")
                        else:
                            if record is None:
                                ledger.journal([item])  # tombstone durable before unlink
                            address = r.exact_address(item.uri)
                            with root.blobs(address.session) as fd:
                                # Same exclusive coordinator lease as validation;
                                # Cooperative writers are excluded by the lifetime
                                # root flock and this exclusive coordinator lease.
                                if self._ret2_matches(root, row) is not True:
                                    raise r.RetentionError("Candidate changed under writer exclusion")
                                os.unlink(address.filename, dir_fd=fd)
                                os.fsync(fd)
                            ledger.db.execute("UPDATE expiry SET pending=0 WHERE uri=?", (item.uri,))
                            ledger.commit()
                            inventory.settle(state, row, "deleted")
                self._publish_ret2(state)
            # One slow fsync cannot be preempted. Do not admit another candidate
            # after the soft budget; release the EX lease and yield instead.
            if time.monotonic_ns() - started >= 10_000_000:
                break
        return True

    async def _apply_ret2(self) -> None:
        try:
            while self.accepting and not self.cancel_requested.is_set():
                self._clock()
                if not await self._work(self._ret2_batch, exclusive=True):
                    return
                await asyncio.sleep(0.05)
        except Exception as exc:  # An uncertain commit is never retried in this lifetime.
            logger.error("RET-2 checkpoint unavailable (%s)", type(exc).__name__)
            self._confirmation_uncertain = True

    async def _cancel_ret2(self) -> dict:
        """Serialize after any admitted batch, commit before acknowledging."""
        def persist() -> dict:
            job = self.job
            assert job is not None
            with self._ret2_inventory() as inventory:
                state = inventory.load(job)
                if state["job"]["state"] not in TERMINAL:
                    state["job"].update(
                        state="cancelled", phase="finished", error=None,
                        cancelled_at=time.time_ns(),
                    )
                    if state["job"]["confirmed"]:
                        for row in inventory.rows():
                            if row[4] == "intent":
                                ri.Inventory.validate_row(row, job)
                                match = self._ret2_matches(inventory.root, row)
                                inventory.settle(
                                    state, row, "unresolved" if match is None
                                    else "changed" if match is False else "skipped",
                                )
                    inventory.save(state)
            self._publish_ret2(state)
            return self.status()
        try:
            return await self._work(persist, exclusive=True)
        except Exception as exc:
            self._confirmation_uncertain = True
            raise JobUnavailable("Cancellation commit uncertain; restart to recover this UUID") from exc

    async def _apply(self) -> None:
        job = self.job
        assert job is not None
        try:
            # _confirm durably recorded consent before this task was started.
            self.report = r.Report(str(self.path), job["cutoff_ns"])

            # Writable open recovers a genuine hot rollback journal only here.
            def initialize_ledger() -> None:
                with r.Root(self.path) as root, r.Ledger(root, writable=True):
                    pass

            await self._work(initialize_ledger, exclusive=True)
            job["phase"] = "recovery"
            after = ""
            while not self.cancel_requested.is_set():
                self._clock()
                after, items, count = await self._work(
                    lambda after=after: r.recovery_page(
                        self.path,
                        after,
                        job["cutoff_ns"],
                        job["preview_started_ns"],
                    )
                )
                job["recovery_rows"] += count
                for offset in range(0, len(items), 32):
                    if self.cancel_requested.is_set():
                        break
                    await self._batch(items[offset : offset + 32], recovery=True)
                if count < 512:
                    break
                await asyncio.sleep(0.001)
            job["phase"] = "scan"
            await self._scan(applying=True)
            self._clock()
            outcome = {
                "state": "cancelled" if self.cancel_requested.is_set() else "completed",
                "phase": "finished",
            }
        except Exception as exc:  # noqa: BLE001 - Record a sanitized failed outcome for any I/O failure.
            outcome = {"state": "failed", "error": self._error(exc)}
        # Clients may acknowledge a terminal state, so it becomes public only after
        # its durable checkpoint: stay running (finalizing) while the save is in flight.
        outcome.setdefault("phase", job["phase"])
        job["phase"] = "finalizing"
        self._terminal = outcome
        try:
            await self._work(self._save, exclusive=True)
        except Exception as exc:  # noqa: BLE001 - Failed durability must never publish completed.
            outcome = {
                **outcome,
                "state": "failed",
                "error": f"Checkpoint failed: {self._error(exc)}",
            }
        finally:
            self._terminal = None
        job.update(outcome)

    async def cancel(self, job_id: str) -> dict:
        async with self.guard:
            self.status(job_id)
            job = self.job
            assert job is not None
            # The outcome is already decided while its final checkpoint is in flight.
            if job["state"] in TERMINAL or self._terminal is not None:
                if self._preview_protocol != ri.PROTOCOL:
                    return self.status()
                result = self.status()
            elif self._preview_protocol == ri.PROTOCOL:
                self.cancel_requested.set()
                cancellation = asyncio.create_task(self._cancel_ret2())
                try:
                    result = await asyncio.shield(cancellation)
                except asyncio.CancelledError:
                    await cancellation
                    raise
            task = self.task
            if self._preview_protocol != ri.PROTOCOL:
                self.cancel_requested.set()
                if job["confirmed"]:
                    job["state"] = "cancelling"
                    return self.status()
                if job["state"] == "ready" or task is None or task.done():
                    await self._finish_preview({"state": "cancelled", "phase": "finished", "error": None})
                    return self._preview_cancel_status(job_id)
        # Wait outside the guard for the admitted scan window and persistence.
        if task is not None:
            await asyncio.shield(task)
        if self._preview_protocol == ri.PROTOCOL:
            return result
        return self._preview_cancel_status(job_id)

    def _preview_cancel_status(self, job_id: str) -> dict:
        status = self.status(job_id)
        if status["state"] != "cancelled":
            raise JobUnavailable("Preview cancellation checkpoint unavailable; check this UUID")
        return status

    async def stop(self) -> None:
        # Close admission before waiting for any operation that holds the guard.
        self.accepting = False
        async with self.guard:
            if (
                self.job is not None and self.job["confirmed"]
                and self.job["state"] not in TERMINAL and self._terminal is None
                and self._preview_protocol != ri.PROTOCOL
            ):
                self.cancel_requested.set()
                self.job["state"] = "cancelling"
        if self.task is not None:
            await asyncio.shield(self.task)

    async def close(self) -> None:
        if self.closed:
            return
        await self.stop()
        if self._recovery_task is not None:
            await asyncio.shield(self._recovery_task)
        await wait_filesystem()
        # Join the real maintenance thread before dropping external exclusion.
        # Drainers have stopped submitting and ordinary I/O has finished, so the
        # ordinary pool cannot be occupied by our lease waiters at this point.
        await asyncio.to_thread(self.executor.shutdown, wait=True)
        await asyncio.to_thread(self._release)
        self.closed = True
