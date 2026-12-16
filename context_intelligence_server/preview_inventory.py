"""Private, bounded progress for protocol-3 *unconfirmed* previews.

This database is not the expiry ledger and can never authorize an unlink. JSON
owns terminal decisions and confirmation precedence; this inventory owns the
monotone accounting of a still-previewing job. One transaction commits names,
counts, EOF and activity together. No directory offset is durable.
"""

from __future__ import annotations

import errno
import json
import os
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict
from functools import wraps
from typing import ParamSpec, TypeVar

from context_intelligence_server import blob_retention as r

DATABASE = "preview-inventory.sqlite3"
# Version 2 stores file keys only for the one active session and checkpoints
# bounded EOF cleanup. A v1 reader must not replay partially reclaimed keys.
VERSION = 2
LIMIT = 2 * 1024 * 1024 * 1024
HEADROOM = 16 * 1024 * 1024
CLEANUP_BATCH = 512
RECOVERY_NS = 168 * 60 * 60 * 10**9
ATTEMPTS = 3
P = ParamSpec("P")
T = TypeVar("T")


class _RolledBack(Exception):
    """An explicitly rolled-back transient unit, never an uncertain commit."""

    def __init__(self, original: Exception):
        self.original = original


def retry(operation: Callable[P, T]) -> Callable[P, T]:
    @wraps(operation)
    def run(*args: P.args, **kwargs: P.kwargs) -> T:
        for attempt in range(ATTEMPTS):
            try:
                return operation(*args, **kwargs)
            except _RolledBack as exc:
                if attempt + 1 == ATTEMPTS:
                    raise exc.original from None
                time.sleep(0.025)
        raise AssertionError("unreachable")

    return run


def eligible(active: object, started: object, now: int) -> bool:
    return (
        type(active) is int
        and type(started) is int
        and 0 <= started <= active <= now <= active + RECOVERY_NS
    )


class Inventory:
    database = DATABASE
    expected_schema: int | None = None

    def __init__(self, root: r.Root, fd: int, db: sqlite3.Connection):
        self.root, self.fd, self.db = root, fd, db
        self.changed = False
        self.cleaning: str | None = None
        self._pending_loaded = False
        self._active: str | None = None

    @classmethod
    @contextmanager
    def open(cls, root: r.Root, *, create: bool = False) -> Iterator[Inventory]:
        # The caller holds the maintenance writer lease, not an upgraded flock.
        database = cls.database
        if create:
            r._ensure_metadata(root)
        directory = os.open(r.METADATA, r._DIR, dir_fd=root.fd)
        descriptor = None
        db = None
        committing = False
        try:
            r._check_private_dir(root, r.METADATA, directory)
            flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
            if create:
                try:
                    descriptor = os.open(
                        database, flags | os.O_CREAT | os.O_EXCL, 0o600,
                        dir_fd=directory,
                    )
                except FileExistsError:
                    pass
            if descriptor is None:
                descriptor = os.open(database, flags, dir_fd=directory)
            st = os.fstat(descriptor)
            if (
                not r._regular(st) or st.st_uid != os.geteuid()
                or st.st_mode & 0o077 or st.st_size > LIMIT
            ):
                raise r.RetentionError("Unsafe preview inventory")
            if cls.expected_schema is not None and st.st_size:
                # Newer protocols may have different rollback semantics. Check
                # the durable header before SQLite can replay a hot journal.
                header = os.pread(descriptor, 100, 0)
                if (
                    len(header) != 100 or header[:16] != b"SQLite format 3\x00"
                    or int.from_bytes(header[60:64], "big") != cls.expected_schema
                ):
                    raise r.RetentionError("Unsupported retention inventory protocol")
            # Guard sidecars before SQLite can perform hot-journal recovery.
            for name in (database + "-journal", database + "-wal", database + "-shm"):
                try:
                    side = os.stat(name, dir_fd=directory, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if (
                    name != database + "-journal"
                    or not r._regular(side) or side.st_uid != os.geteuid()
                    or side.st_mode & 0o077 or side.st_size > LIMIT + HEADROOM
                ):
                    raise r.RetentionError("Unsafe preview inventory sidecar")
            path = root.path / r.METADATA / database
            db = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0)
            if db.execute("PRAGMA journal_mode").fetchone()[0] != "delete":
                raise r.RetentionError("Unsupported preview inventory journal mode")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA cache_size=-1024")
            db.execute("PRAGMA temp_store=MEMORY")
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            db.execute(f"PRAGMA max_page_count={LIMIT // page_size}")
            db.execute("BEGIN IMMEDIATE")
            inventory = cls(root, directory, db)
            inventory.headroom()
            yield inventory
            # A replaced private path must never be certified as our commit.
            r._check_private_dir(root, r.METADATA, directory)
            if r._identity(os.stat(database, dir_fd=directory, follow_symlinks=False)) != r._identity(st):
                raise r.RetentionError("Preview inventory was replaced")
            committing = True
            db.commit()
            os.fsync(directory)
            r._check_private_dir(root, r.METADATA, directory)
        except (OSError, sqlite3.OperationalError) as exc:
            transient = (
                isinstance(exc, OSError) and exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK)
            ) or (
                isinstance(exc, sqlite3.OperationalError)
                and getattr(exc, "sqlite_errorcode", 0) & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            )
            if transient and not committing:
                if db is not None:
                    db.rollback()  # Retry only after this succeeds.
                raise _RolledBack(exc) from exc
            raise
        finally:
            if db is not None:
                db.close()  # Rolls back an uncommitted unit, including SQLITE_FULL.
            if descriptor is not None:
                os.close(descriptor)
            os.close(directory)

    def headroom(self) -> None:
        space = os.fstatvfs(self.fd)
        pages = self.db.execute("PRAGMA page_count").fetchone()[0]
        size = pages * self.db.execute("PRAGMA page_size").fetchone()[0]
        # Reserve room for a full rollback journal, a bounded batch and JSON.
        # This is a conservative preflight, not a reservation against other users.
        if space.f_bavail * space.f_frsize < size + HEADROOM:
            raise OSError(errno.ENOSPC, "Preview inventory headroom unavailable")

    @staticmethod
    def identity(job: dict) -> dict:
        return {k: job[k] for k in (
            "id", "root", "cutoff_ns", "preview_started_ns", "preview_deadline_ns",
        )}

    def initialize(self, job: dict, report: r.Report) -> None:
        tables = self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
        if tables:
            self.read_schema()
        else:
            self.db.execute("CREATE TABLE state (id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL)")
            self.db.execute(
                "CREATE TABLE names (session BLOB NOT NULL, name BLOB NOT NULL, "
                "done INTEGER NOT NULL CHECK(done IN (0,1)), "
                "PRIMARY KEY(session,name)) WITHOUT ROWID"
            )
            self.db.execute(
                "CREATE INDEX pending_sessions ON names(session) WHERE name=x'' AND done=0"
            )
            self.db.execute(f"PRAGMA user_version={VERSION}")
        self.db.execute("DELETE FROM names")
        self.db.execute("DELETE FROM state")
        now = job["preview_started_ns"]
        self.save({
            "version": VERSION, "identity": self.identity(job),
            "report": asdict(report), "windows": 0, "done": False,
            "cleaning": None,
            "last_active_at": now, "last_started_at": now,
        })

    def read_schema(self) -> None:
        if (
            self.db.execute("PRAGMA user_version").fetchone()[0] != VERSION
            or tuple(row[1] for row in self.db.execute("PRAGMA table_info(state)")) != ("id", "body")
            or tuple(row[1] for row in self.db.execute("PRAGMA table_info(names)")) != ("session", "name", "done")
        ):
            raise r.RetentionError("Unsupported preview inventory protocol")

    def load(self, job: dict) -> dict:
        self.read_schema()
        row = self.db.execute("SELECT body FROM state WHERE id=1").fetchone()
        try:
            saved = json.loads(row[0]) if row is not None else None
            if (
                not isinstance(saved, dict) or saved["version"] != VERSION
                or saved["identity"] != self.identity(job)
                or type(saved["windows"]) is not int or saved["windows"] < 0
                or type(saved["done"]) is not bool
                or not (
                    saved["cleaning"] is None
                    or isinstance(saved["cleaning"], str)
                    and r.component(saved["cleaning"]) == saved["cleaning"]
                )
            ):
                raise ValueError()
            active = self.pending()
            if (
                saved["cleaning"] is not None and saved["cleaning"] != active
                or saved["done"] and active is not None
                or active is None and self._has_files()
            ):
                raise ValueError()
            report = saved["report"]
            # No arbitrary fields, negative counters or deletion claims.
            if (
                report["root"] != job["root"] or report["cutoff_ns"] != job["cutoff_ns"]
                or report["deleted"] != 0
                or any(type(report[k]) is not int or report[k] < 0 for k in r.PREVIEW_COUNTERS)
                or type(report["recovery_required"]) is not bool
                or not isinstance(report["samples"], list) or len(report["samples"]) > 5
                or not all(isinstance(s, str) for s in report["samples"])
            ):
                raise ValueError()
            r.Report(**report)
        except (ValueError, KeyError, TypeError):
            raise r.RetentionError("Invalid preview inventory state") from None
        self.cleaning = saved["cleaning"]
        return saved

    def save(self, state: dict) -> None:
        body = json.dumps(state, separators=(",", ":"))
        if len(body) > 16_384:
            raise r.RetentionError("Preview inventory state exceeds size limit")
        self.db.execute("INSERT OR REPLACE INTO state VALUES (1, ?)", (body,))

    def contains(self, session: str, name: str = "") -> bool:
        if name:
            self._require_active(session)
        row = self.db.execute(
            "SELECT done FROM names WHERE session=? AND name=?",
            (b"" if name else os.fsencode(session), os.fsencode(name)),
        ).fetchone()
        return row is not None and bool(row[0])

    def mark(self, session: str, name: str = "", *, done: bool = True) -> None:
        if name:
            self._require_active(session)
            if self.cleaning is not None:
                raise r.RetentionError("Preview session is already at EOF")
            # Session is deliberately not repeated in millions of file keys.
            inserted = self.db.execute(
                "INSERT OR IGNORE INTO names VALUES (x'', ?, 1)", (os.fsencode(name),)
            ).rowcount
            self.changed |= bool(inserted)
            return
        active = self.pending()
        if not done:
            if active not in (None, session) or active is None and self._has_files():
                raise r.RetentionError("Preview already has an active session")
        elif active == session and self._has_files():
            raise r.RetentionError("Preview session still has file progress")
        key = os.fsencode(session), b""
        row = self.db.execute(
            "SELECT done FROM names WHERE session=? AND name=?", key
        ).fetchone()
        if not done and row is not None and row[0]:
            raise r.RetentionError("Preview session is already complete")
        if row is None or (done and not row[0]):
            self.db.execute("INSERT OR REPLACE INTO names VALUES (?, ?, ?)", (*key, int(done)))
            self.changed = True
            self._active = None if done and active == session else session if not done else active

    def pending(self) -> str | None:
        if not self._pending_loaded:
            # A partial index excludes every file and completed session. Never
            # walk those rows to locate (or validate) the one active session.
            rows = self.db.execute(
                "SELECT session FROM names WHERE name=x'' AND done=0 ORDER BY session LIMIT 2"
            ).fetchall()
            if len(rows) > 1:
                raise r.RetentionError("Preview has multiple active sessions")
            self._active = os.fsdecode(rows[0][0]) if rows else None
            self._pending_loaded = True
        return self._active

    def _require_active(self, session: str) -> None:
        if self.pending() != session:
            raise r.RetentionError("Preview file progress belongs to another session")

    def _has_files(self) -> bool:
        return self.db.execute("SELECT 1 FROM names WHERE session=x'' LIMIT 1").fetchone() is not None

    def finish(self, session: str) -> None:
        self._require_active(session)
        # Commit EOF before discarding any deduplication keys. Recovery performs
        # cleanup, not discovery, until the same transaction removes the last
        # file keys and replaces the incomplete marker with a completed marker.
        self.cleaning = session
        self.changed = True

    def cleanup(self) -> None:
        session = self.cleaning
        if session is None:
            raise r.RetentionError("Preview session has not reached EOF")
        self._require_active(session)
        rows = self.db.execute(
            "SELECT name FROM names WHERE session=x'' ORDER BY name LIMIT ?",
            (CLEANUP_BATCH,),
        ).fetchall()
        if rows:
            self.db.execute(
                "DELETE FROM names WHERE session=x'' AND name>=? AND name<=?",
                (rows[0][0], rows[-1][0]),
            )
            self.changed = True
        if not self._has_files():
            self.mark(session)
            self.cleaning = None