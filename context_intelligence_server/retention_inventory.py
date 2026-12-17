"""RET-2 sealed inventory and transactional logical accounting.

The JSON preview is only an admission anchor. This separate database owns v4
state, approval, cancellation and settlement. It never imports pending expiry
rows or discovers apply work from a live scan. Missing post-intent files are
unresolved, not receipts. Observed generations are not storage certification.
"""

from __future__ import annotations

import ctypes
import json
import os
import time
from dataclasses import asdict

from context_intelligence_server import blob_retention as r
from context_intelligence_server import preview_inventory as pi

PROTOCOL = 4
SCHEMA = 4
DATABASE = "retention-inventory.sqlite3"
OWNER = ".ci-retention-owner.lock"


class _Timestamp(ctypes.Structure):
    _fields_ = [("seconds", ctypes.c_int64), ("nanos", ctypes.c_uint32), ("reserved", ctypes.c_int32)]


class _Statx(ctypes.Structure):
    # Linux statx ABI: 256 bytes, including reserved tail for newer kernels.
    _fields_ = [
        ("mask", ctypes.c_uint32), ("blksize", ctypes.c_uint32),
        ("attributes", ctypes.c_uint64), ("nlink", ctypes.c_uint32),
        ("uid", ctypes.c_uint32), ("gid", ctypes.c_uint32),
        ("mode", ctypes.c_uint16), ("spare", ctypes.c_uint16),
        ("ino", ctypes.c_uint64), ("size", ctypes.c_uint64),
        ("blocks", ctypes.c_uint64), ("attributes_mask", ctypes.c_uint64),
        ("atime", _Timestamp), ("btime", _Timestamp),
        ("ctime", _Timestamp), ("mtime", _Timestamp),
        ("rdev_major", ctypes.c_uint32), ("rdev_minor", ctypes.c_uint32),
        ("dev_major", ctypes.c_uint32), ("dev_minor", ctypes.c_uint32),
        ("tail", ctypes.c_uint64 * 14),
    ]


def birth_ns(fd: int, name: str = "") -> int:
    """Require real STATX_BTIME, no ctime/inode-only fallback."""
    libc = ctypes.CDLL(None, use_errno=True)
    if not hasattr(libc, "statx"):
        raise r.RetentionError("RET-2 requires Linux statx birth-time generations")
    statx = libc.statx
    statx.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_uint, ctypes.POINTER(_Statx)]
    statx.restype = ctypes.c_int
    result = _Statx()
    # AT_SYMLINK_NOFOLLOW | AT_EMPTY_PATH; require btime even on filesystems
    # that return other basic stats successfully.
    if statx(fd, os.fsencode(name), 0x100 | 0x1000, 0x800, ctypes.byref(result)):
        raise OSError(ctypes.get_errno(), "statx failed")
    value = result.btime.seconds * 10**9 + result.btime.nanos
    if not result.mask & 0x800 or value <= 0:
        raise r.RetentionError("Storage does not supply a birth-time generation")
    return value


def volume_identity(root: r.Root) -> dict:
    """Observe the root generation, without claiming provider durability."""
    st = os.fstat(root.fd)
    identity = {
        "root_device": st.st_dev,
        "root_inode": st.st_ino,
        "root_birth_ns": birth_ns(root.fd),
    }
    root.check()
    return identity


def volume_generation(identity: dict) -> tuple[int, int]:
    """Validate persisted evidence without treating a mount number as durable."""
    if (
        not isinstance(identity, dict)
        or set(identity) != {"root_device", "root_inode", "root_birth_ns"}
        or any(type(v) is not int for v in identity.values())
        or identity["root_device"] < 0 or identity["root_inode"] <= 0
        or identity["root_birth_ns"] <= 0
    ):
        raise r.RetentionError("Invalid RET-2 root generation")
    return identity["root_inode"], identity["root_birth_ns"]


def validate_volume(root: r.Root, identity: dict, *, recovery: bool = False) -> None:
    generation = volume_generation(identity)
    observed = volume_identity(root)
    if volume_generation(observed) != generation or not recovery and observed != identity:
        raise r.RetentionError("RET-2 root generation mismatch")
    root.check()


class Inventory(pi.Inventory):
    database = DATABASE
    expected_schema = SCHEMA

    def read_schema(self) -> None:
        if (
            self.db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA
            or tuple(row[1] for row in self.db.execute("PRAGMA table_info(state)")) != ("id", "body")
            or tuple(row[1] for row in self.db.execute("PRAGMA table_info(names)")) != ("session", "name", "done")
            or tuple(row[1] for row in self.db.execute("PRAGMA table_info(candidates)"))
            != ("uri", "fp", "birth", "allocated", "status")
        ):
            raise r.RetentionError("Unsupported RET-2 inventory protocol")

    def initialize(self, job: dict, report: r.Report) -> None:
        tables = self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        if tables:
            self.read_schema()
            if self.db.execute("SELECT 1 FROM candidates LIMIT 1").fetchone():
                raise r.RetentionError("Previous RET-2 inventory has not been reclaimed")
        else:
            # Base initialization invokes read_schema only for an existing DB.
            super().initialize(job, report)
            self.db.execute(
                "CREATE TABLE candidates (uri BLOB PRIMARY KEY, fp TEXT NOT NULL, "
                "birth INTEGER NOT NULL, allocated INTEGER NOT NULL, "
                "status TEXT NOT NULL CHECK(status IN "
                "('pending','intent','deleted','changed','skipped','unresolved'))) WITHOUT ROWID"
            )
            self.db.execute(
                "CREATE INDEX work ON candidates(status,uri)"
            )
            self.db.execute(
                "CREATE TRIGGER frozen_insert BEFORE INSERT ON candidates "
                "WHEN json_extract((SELECT body FROM state WHERE id=1),'$.sealed')=1 "
                "BEGIN SELECT RAISE(ABORT,'inventory sealed'); END"
            )
            self.db.execute(
                "CREATE TRIGGER immutable_candidate BEFORE UPDATE OF uri,fp,birth,allocated "
                "ON candidates BEGIN SELECT RAISE(ABORT,'immutable candidate'); END"
            )
            self.db.execute(f"PRAGMA user_version={SCHEMA}")
        self.db.execute("DELETE FROM names")
        self.db.execute("DELETE FROM state")
        now = job["preview_started_ns"]
        self.save({
            "version": pi.VERSION, "protocol": PROTOCOL,
            "identity": self.identity(job), "report": asdict(report),
            "windows": 0, "done": False, "cleaning": None,
            "last_active_at": now, "last_started_at": now,
            "storage_identity": job["storage_identity"],
            "sealed": False, "generation": job["inventory_generation"],
            "candidate_count": 0, "candidate_bytes": 0, "candidate_allocated": 0,
            "job": job, "approval": None,
        })

    def load(self, job: dict) -> dict:
        # The base class validates discovery counters; apply counters are kept
        # separately so settled deletion never mutates the original preview.
        state = super().load(job)
        try:
            live = state["job"]
            if (
                state["protocol"] != PROTOCOL
                or state["storage_identity"] != job["storage_identity"]
                or state["generation"] != job["inventory_generation"]
                or self.identity(live) != self.identity(job)
                or live["inventory_generation"] != state["generation"]
                or live["storage_identity"] != state["storage_identity"]
                or type(state["sealed"]) is not bool
                or any(type(state[k]) is not int or state[k] < 0 for k in (
                    "candidate_count", "candidate_bytes", "candidate_allocated",
                ))
                or live["state"] not in {
                    "previewing", "ready", "running", "completed", "cancelled", "failed", "interrupted",
                }
                or live["confirmed"] is not (state["approval"] is not None)
                or live.get("protocol_version") != PROTOCOL
                or live["state"] == "running" and not live["confirmed"]
                or live["confirmed"] and live["state"] in {"previewing", "ready"}
            ):
                raise ValueError()
            if live["state"] == "ready" or live["confirmed"]:
                if (
                    not state["sealed"] or not state["done"]
                    or state["candidate_count"] != state["report"]["files"]
                    or state["candidate_bytes"] != state["report"]["logical_bytes"]
                    or state["candidate_allocated"] != state["report"]["allocated_bytes"]
                    or type(live["expires_ns"]) is not int
                    or live["ready_at"] + 900 * 10**9 != live["expires_ns"]
                ):
                    raise ValueError()
            if live["confirmed"]:
                auth = state["approval"]
                if (
                    auth != {
                        "id": live["id"], "generation": state["generation"],
                        "cutoff_ns": live["cutoff_ns"],
                        "storage_identity": state["storage_identity"],
                        "approved_at": live["approved_at"],
                    }
                    or not live["ready_at"] <= live["approved_at"] < live["expires_ns"]
                    or live["first_started_at"] != live["approved_at"]
                    or not pi.eligible(state["last_active_at"], state["last_started_at"], state["last_active_at"])
                    or type(live["resume_count"]) is not int or live["resume_count"] < 0
                ):
                    raise ValueError()
                report = r.Report(**state["apply_report"])
                if (
                    report.root != job["root"] or report.cutoff_ns != job["cutoff_ns"]
                    or any(type(v) is not int or v < 0 for v in (
                        report.files, report.logical_bytes, report.allocated_bytes,
                        report.deleted, report.changed, report.skipped, report.errors,
                    ))
                    or report.deleted + report.changed + report.skipped + report.errors > state["candidate_count"]
                    or report.files != report.deleted
                    or report.logical_bytes > state["candidate_bytes"]
                    or report.allocated_bytes > state["candidate_allocated"]
                    or live["unresolved"] != report.errors
                ):
                    raise ValueError()
        except (KeyError, TypeError, ValueError):
            raise r.RetentionError("Invalid RET-2 durable state") from None
        return state

    def add(self, item: r.Candidate, *, root_device: int) -> str | None:
        """Capture provenance and birth time, counting only descendant read errors."""
        address = r.exact_address(item.uri)
        scanning = self.root._scanning
        self.root._scanning = True
        try:
            with self.root.blobs(address.session) as fd:
                with r._scan_access():
                    st = os.stat(address.filename, dir_fd=fd, follow_symlinks=False)
                    generation = birth_ns(fd, address.filename)
                if not r._regular(st) or r.fingerprint(st) != item.fp:
                    raise r.RetentionError("Candidate changed during inventory transaction")
        except r._ScanAccessError as exc:
            return "skipped" if isinstance(
                exc.error, (FileNotFoundError, NotADirectoryError),
            ) else "errors"
        finally:
            self.root._scanning = scanning
        # Device numbers are process/mount-local. Tag root-relative generations
        # at capture, not by comparing numbers with the job's original mount
        # after restart. An independent device may reuse that original number.
        fp = (0, *item.fp[1:], "root") if item.fp[0] == root_device else (*item.fp, "device")
        self.db.execute(
            "INSERT INTO candidates VALUES (?,?,?,?, 'pending')",
            (os.fsencode(item.uri), json.dumps(fp), generation, item.allocated),
        )
        return None

    def rows(self) -> list[tuple]:
        # Two index seeks, never an OFFSET or a filtered full-table scan.
        rows = self.db.execute(
            "SELECT uri,fp,birth,allocated,status FROM candidates "
            "WHERE status='intent' ORDER BY uri LIMIT 32"
        ).fetchall()
        rows += self.db.execute(
            "SELECT uri,fp,birth,allocated,status FROM candidates "
            "WHERE status='pending' ORDER BY uri LIMIT ?", (32 - len(rows),),
        ).fetchall()
        return rows

    def reclaim(self, state: dict) -> bool:
        """Retire terminal rows in bounded transactions, preserving the decision.

        Even a cancelled mid-session preview may contain millions of temporary
        names. Keep its cleanup marker valid across every retirement commit.
        Never copy the inventory or clear its authoritative state to make room.
        """
        if state["job"]["state"] not in {"completed", "cancelled", "failed", "interrupted"}:
            raise r.RetentionError("Cannot reclaim an unfinished RET-2 inventory")
        rows = self.db.execute(
            "SELECT uri FROM candidates ORDER BY uri LIMIT ?", (pi.CLEANUP_BATCH,),
        ).fetchall()
        if rows:
            self.db.execute(
                "DELETE FROM candidates WHERE uri>=? AND uri<=?", (rows[0][0], rows[-1][0]),
            )
            return True
        pending = self.pending()
        if pending is not None:
            self.cleaning = pending
            self.cleanup()
            state["cleaning"] = self.cleaning
            self.save(state)
            return True
        rows = self.db.execute(
            "SELECT session,name FROM names ORDER BY session,name LIMIT ?",
            (pi.CLEANUP_BATCH,),
        ).fetchall()
        if rows:
            self.db.executemany(
                "DELETE FROM names WHERE session=? AND name=?", rows,
            )
            return True
        return False

    @staticmethod
    def validate_row(row: tuple, job: dict) -> None:
        try:
            r.exact_address(os.fsdecode(row[0]))
            fp = json.loads(row[1])
            if (
                not isinstance(fp, list) or len(fp) not in {5, 6}
                or any(type(v) is not int or v < 0 for v in fp[:5])
                or len(fp) == 6 and (
                    fp[5] not in {"root", "device"} or fp[5] == "root" and fp[0] != 0
                )
                or fp[3] >= job["cutoff_ns"] or fp[4] > job["preview_started_ns"]
                or type(row[2]) is not int or row[2] <= 0
                or type(row[3]) is not int or row[3] < 0
                or row[4] not in {"pending", "intent"}
            ):
                raise ValueError()
        except (ValueError, TypeError):
            raise r.RetentionError("Invalid sealed candidate generation") from None

    @staticmethod
    def fingerprint(row: tuple, job: dict, root_device: int) -> tuple:
        """Resolve tagged provenance; retain compatibility with five-number rows."""
        saved = json.loads(row[1])
        fp = tuple(saved[:5])
        relative = saved[5] == "root" if len(saved) == 6 else (
            fp[0] == job["storage_identity"]["root_device"]
        )
        return (root_device, *fp[1:]) if relative else fp

    def settle(self, state: dict, row: tuple, outcome: str) -> None:
        uri, fp, _, allocated, previous = row
        if not self.db.execute(
            "UPDATE candidates SET status=? WHERE uri=? AND status=?",
            (outcome, uri, previous),
        ).rowcount:
            raise r.RetentionError("Candidate settlement regressed")
        report = state["apply_report"]
        if outcome == "deleted":
            report["deleted"] += 1
            report["files"] += 1
            report["logical_bytes"] += json.loads(fp)[2]
            report["allocated_bytes"] += allocated
        else:
            report[{"changed": "changed", "skipped": "skipped", "unresolved": "errors"}[outcome]] += 1
        if outcome == "unresolved":
            state["job"]["unresolved"] = state["job"].get("unresolved", 0) + 1
        self.touch(state)
        self.save(state)

    @staticmethod
    def touch(state: dict) -> None:
        now = time.time_ns()
        if not state["last_started_at"] <= state["last_active_at"] <= now:
            raise r.RetentionError("Clock moved backwards during RET-2 progress")
        state["last_active_at"] = now
        state["job"]["last_active_at"] = state["last_active_at"]