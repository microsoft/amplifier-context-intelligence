"""Session registry — per-session worker management."""

import asyncio
from contextlib import asynccontextmanager
import functools
import inspect
import json
import logging
import sqlite3
import time
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from context_intelligence_server.blob_retention import UnsafeMetadataDirectory
from context_intelligence_server.blob_store import AsyncDiskBlobStore
from context_intelligence_server.config import get_settings
from context_intelligence_server.neo4j_store import (
    Neo4jGraphStore,
    build_bounded_neo4j_driver,
)
from context_intelligence_server.pipeline import process_event, setup_handlers
from context_intelligence_server.queue_manager import (
    Batch,
    QueueManager,
    Record,
    _await_uninterrupted,
)
from context_intelligence_server.services import HookStateService
from context_intelligence_server.status import EventRecord, ring_buffer
from context_intelligence_server.utils import SPOOL_EVENT_IDENTITY

logger = logging.getLogger("context_intelligence_server")

_DRAIN_MAX_BATCH = 100
_DRAIN_POLL_INTERVAL = 0.05  # deterministic retry cadence; not used while idle

# --- transient-vs-poison retry policy -------------------------------------
#
# INCIDENT 2026-09-09 (production, team-shared): 78,422 healthy events were
# dead-lettered -- and the offset committed past them -- because a Neo4j
# connection-pool timeout burned `max_delivery_attempts` and fell into
# `_handle_exhausted_batch`, which dead-letters line by line.
#
# The root cause was that ONE retry budget was spent on two incompatible
# jobs: quarantining a poison PAYLOAD, and surviving an unavailable
# DEPENDENCY. They need opposite policies. No number of retries makes a
# malformed payload valid, and no payload change makes a dead socket answer.
#
# So: a failure that the retry could plausibly fix (the database is down,
# the pool is exhausted, the lock timed out) retries FOREVER with exponential
# backoff and is never dead-lettered. Only a deterministic per-record failure
# is dead-letterable.
#
# Retrying forever stalls that session's drain and grows its on-disk queue.
# That is the deliberate trade: a stalled drainer is visible (queue depth,
# `drain_batch_transient_retry` warnings) and fully recoverable, whereas a
# dead-letter is silent and permanent.
_TRANSIENT_BACKOFF_BASE = 0.05  # first retry delay; doubles per attempt
_TRANSIENT_BACKOFF_CAP = 30.0  # ceiling, so a long outage polls calmly
_TRANSIENT_LOG_EVERY = 20  # warn every Nth attempt, not every attempt
_EXPIRY_RETRY_ERROR = "Expiry lookup unavailable"


def _log_transient_retry(
    session_id: str, attempt: int, delay: float, exc: BaseException
) -> None:
    """One sampled warning; expiry exception text and causes are not log data."""
    if attempt == 1 or attempt % _TRANSIENT_LOG_EVERY == 0:
        logger.warning(
            "drain_batch_transient_retry session=%s attempt=%d "
            "backoff=%.2fs error=%s; events are held in the "
            "queue, NOT dead-lettered",
            session_id,
            attempt,
            delay,
            _EXPIRY_RETRY_ERROR if isinstance(exc, UnsafeMetadataDirectory) else exc,
            extra={"session_id": session_id},
        )


def _is_transient_infra_error(exc: BaseException) -> bool:
    """True when *exc* is an infrastructure failure a later retry could fix.

    Deliberately an ALLOW-LIST of known-transient types rather than a broad
    catch: a type nobody has classified falls through to the poison path,
    which is the pre-existing behaviour. The cost of a wrong answer is
    asymmetric -- misclassifying transient as poison DESTROYS data silently,
    misclassifying poison as transient only stalls one session loudly -- so
    every entry here is a type whose retry is genuinely worth waiting for.
    """
    # Imported lazily so registry.py keeps importing without a live driver.
    from neo4j.exceptions import (
        ConnectionPoolError,
        ServiceUnavailable,
        SessionExpired,
        TransientError,
    )

    return isinstance(
        exc,
        (
            # Pool exhaustion/acquisition timeout -- the 2026-09-09 cause.
            # ConnectionAcquisitionTimeoutError subclasses ConnectionPoolError.
            ConnectionPoolError,
            # Database unreachable / failed over / routing table stale.
            ServiceUnavailable,
            SessionExpired,
            # Server-side retryable: deadlock, lock acquisition timeout.
            TransientError,
            # Socket- and clock-level failures under the driver.
            asyncio.TimeoutError,
            ConnectionError,
            OSError,
            # The recovery receipt ledger is a durable dependency. SQLite
            # lock/busy/operational failures must hold the queued record for a
            # later retry, never turn it into payload poison.
            sqlite3.OperationalError,
            UnsafeMetadataDirectory,
        ),
    )


class _TransientInfraFailure(Exception):
    """Internal signal: abort line isolation, the dependency is down.

    Raised inside `_handle_exhausted_batch` when an individual record's
    failure turns out to be transient. Isolation must stop immediately
    WITHOUT dead-lettering or committing that record, so the drain loop can
    go back to retrying it. Never escapes `drain_worker`.
    """


class _QueueCommitFailure(Exception):
    """Internal boundary marker for an acknowledgement failure.

    Delivery failures are retried or isolated because they may belong to a
    particular payload.  A queue acknowledgement is different: its outcome is
    ambiguous, so the worker must die and recovery must reconcile the durable
    offset rather than retrying handlers or quarantining a healthy record.
    """


# Bounded retry count for the finalize delete-drained loop; not operator-tunable.
# No backoff between attempts -- sleeping would widen the race window this closes.
_FINALIZE_DELETE_ATTEMPTS = 3

# Grace period before a positive residual is flagged degraded -- must exceed
# the stats-cache TTL + poll cadence to avoid false positives from clock skew.
_RESIDUAL_DEGRADED_GRACE = 15.0


class LiveFirstFlushGate:
    """Atomic shared flush scheduler: queued live writers outrank recovery."""

    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._active = 0
        self._live_waiters = 0
        self._condition = asyncio.Condition()

    @asynccontextmanager
    async def acquire(self, *, recovery: bool) -> AsyncIterator[None]:
        async with self._condition:
            if not recovery:
                self._live_waiters += 1
            try:
                await self._condition.wait_for(
                    lambda: (
                        self._active < self._capacity
                        and (not recovery or self._live_waiters == 0)
                    )
                )
                self._active += 1
            finally:
                if not recovery:
                    self._live_waiters -= 1
            self._condition.notify_all()
        try:
            yield
        finally:
            async with self._condition:
                self._active -= 1
                self._condition.notify_all()


@dataclass
class SessionWorker:
    session_id: str
    workspace: str
    services: HookStateService
    task: asyncio.Task | None = None
    last_event: str = ""
    last_event_time: float = 0.0
    events_processed: int = 0
    started_at: float = field(default_factory=time.time)
    error_count: int = 0
    # Timestamp when the flush boundary last completed; defaults to creation
    # time (not 0.0) so a brand-new worker reads as fresh. Set in _flush_barrier.
    last_successful_flush: float = field(default_factory=time.time)
    # Set True by _safe_close, as its FIRST statement. A worker
    # whose store has been closed is never revived — see start_drain.
    store_closed: bool = False


@dataclass
class CompletedSession:
    """Snapshot of a finished session stored in the ring buffer."""

    session_id: str
    workspace: str
    started_at: float
    ended_at: float
    events_processed: int
    error_count: int
    duration_seconds: float


class SessionRegistry:
    def __init__(self) -> None:
        self._workers: dict[str, SessionWorker] = {}
        self._completed: deque[CompletedSession] = deque(maxlen=100)
        # Strong refs to fire-and-forget close tasks -- asyncio only holds a
        # weak ref, so without this a close can be GC'd mid-execution. Self-discards on done.
        self._close_tasks: set[asyncio.Task] = set()
        # Durable-ingest infra, built lazily (see _ensure_infra) since the
        # module-level singleton is constructed before test settings patches apply.
        self._queue_manager: QueueManager | None = None
        # Recovery configuration supplies a separate queue root, but it must
        # remain only configuration until ASGI lifespan has acquired the
        # process-wide lock.  _ensure_infra materializes QueueManager lazily.
        self._configured_queues_path: Path | None = None
        self._write_semaphore: asyncio.Semaphore | None = None
        self._max_delivery_attempts: int = 0
        # Shared, pool-bounded Neo4j driver for every per-session Neo4jGraphStore
        # (see _ensure_neo4j_driver). Built lazily for the same reason as
        # _queue_manager; kept separate from _ensure_infra so the two concerns
        # can evolve independently.
        self._neo4j_driver: Any | None = None
        # Live conservation counters surfaced via /status (accepted/written/
        # replayed/write_retries) so silently-dropped events are observable.
        self._accepted_total: int = 0
        self._written_total: int = 0
        self._replayed_total: int = 0
        self._write_retries_total: int = 0
        # Monotonic time the residual first went positive (None = clean).
        # Gates `degraded` so transient clock skew doesn't latch it.
        self._residual_positive_since: float | None = None
        # Optional internal hooks used by the separate recovery spool.
        # ``on_batch_flushed`` runs after the graph-flush barrier but before
        # the irreversible queue acknowledgement; it must succeed or the
        # record remains replayable. ``on_batch_written`` is retained for
        # best-effort notifications that are safe after a queue commit.
        self.on_batch_flushed: Any | None = None
        self.on_batch_written: Any | None = None
        # Like ``on_batch_flushed``, this terminal receipt transition is
        # pre-commit.  A failure leaves the dead-lettered queue line replayable
        # so recovery can reconcile its durable evidence; it must never be a
        # best-effort notification after the offset has moved.
        self.on_record_quarantined: Any | None = None
        # Called after a recovery record has been dispatched and passed its
        # pause hold, but immediately before graph flush.  This closes the
        # selected-record race: an operator can terminalize a paused record
        # while its drainer holds only buffered graph changes.
        self.before_recovery_flush: Any | None = None
        self.on_post_commit_failure: Any | None = None
        self.pre_flush: Any | None = None
        # Optional context-manager factory for recovery-only graph writes and
        # their following queue offset commit. It is deliberately separate
        # from ``flush_gate``: the latter prioritizes live traffic, while this
        # one lets an administrator atomically pause a recovery drain.
        self.recovery_write_guard: Any | None = None
        self.flush_gate: LiveFirstFlushGate | None = None
        # Recovery-only: the app-wide lock that serializes a poison record's
        # quarantine receipt + queue acknowledgement against an operator retry,
        # reconciliation and operator quarantine.  ``None`` (the live registry)
        # means no such serialization is needed.
        self.quarantine_retry_lock: asyncio.Lock | None = None
        self.is_recovery: bool = False
        self.drain_batch_size: int = _DRAIN_MAX_BATCH

    @classmethod
    def for_recovery(
        cls,
        *,
        queues_path: Path,
        shared_write_semaphore: asyncio.Semaphore,
        max_delivery_attempts: int,
        flush_gate: LiveFirstFlushGate,
        quarantine_retry_lock: asyncio.Lock,
    ) -> "SessionRegistry":
        """Create the separately-spooled, live-prioritized recovery registry.

        ``quarantine_retry_lock`` must be the very lock the application uses
        for operator retry, reconciliation and operator quarantine
        (``app.state.recovery_quarantine_retry_lock``): sharing one object is
        what serializes this registry's quarantine + acknowledgement with them.
        """
        registry = cls()
        registry._configured_queues_path = queues_path
        registry._write_semaphore = shared_write_semaphore
        registry._max_delivery_attempts = max_delivery_attempts
        registry.flush_gate = flush_gate
        registry.quarantine_retry_lock = quarantine_retry_lock
        registry.is_recovery = True
        registry.drain_batch_size = 1
        return registry

    def _ensure_infra(self) -> None:
        """Build the shared QueueManager + write semaphore on first use.

        Lazy: reads get_settings() at call time (not at __init__) so that the
        infrastructure is rooted at the settings in effect when first accessed.
        Idempotent: only the first call constructs; subsequent calls are no-ops.
        """
        if self._queue_manager is None:
            if self._configured_queues_path is not None:
                self._queue_manager = QueueManager(self._configured_queues_path)
            else:
                settings = get_settings()
                self._queue_manager = QueueManager(
                    queues_dir=Path(settings.queues_path)
                )
                self._write_semaphore = asyncio.Semaphore(settings.write_concurrency)
                self._max_delivery_attempts = settings.max_delivery_attempts

    @property
    def queue_manager(self) -> QueueManager:
        """The single shared on-disk QueueManager owned by this registry."""
        self._ensure_infra()
        assert self._queue_manager is not None
        return self._queue_manager

    def _ensure_neo4j_driver(self) -> Any:
        """Build the shared, pool-bounded Neo4j driver on first use.

        Lazy for the same reason as ``_ensure_infra``. Kept as its own method
        (not folded into ``_ensure_infra``) so the two constructions stay
        independent edits.
        """
        if self._neo4j_driver is None:
            settings = get_settings()
            admin = settings.resolve_neo4j_admin()
            self._neo4j_driver = build_bounded_neo4j_driver(
                admin,
                max_connection_pool_size=settings.neo4j_max_connection_pool_size,
                # Parity with the per-session driver this one replaces: a
                # blocked acquisition must surface on the SAME budget as a
                # blocked transaction. Load-bearing now in a way it was not
                # before -- every session shares this one bounded pool, so
                # acquisition can actually queue.
                connection_acquisition_timeout=settings.neo4j_lock_timeout,
            )
        return self._neo4j_driver

    @property
    def neo4j_driver(self) -> Any:
        """The single shared, pool-bounded driver used by every per-session
        Neo4jGraphStore -- never closed by a per-session finalize."""
        return self._ensure_neo4j_driver()

    async def shutdown_workers(self) -> None:
        """Quiesce every drain worker BEFORE the shared driver is closed.

        Ordering invariant (must run before ``close_neo4j_driver``): a live
        drainer that meets a closed shared driver fails its batch, spends its
        ``max_delivery_attempts`` budget in ~250 ms (5 attempts x the 50 ms
        ``_DRAIN_POLL_INTERVAL`` backoff), and falls into
        ``_handle_exhausted_batch`` -- which dead-letters each line AND commits
        the offset past it. Those are healthy events that merely happened to be
        queued at shutdown, and once dead-lettered they never replay.

        Cancelling instead routes each drainer through its ``CancelledError``
        handler -> ``_safe_close(worker)`` -> a final flush on a driver that is
        still open. Anything left uncommitted stays in the durable queue and
        replays on the next boot, which is the pre-shared-driver behaviour.

        Exceptions are collected, not raised: shutdown must not be derailed by
        one failing worker.
        """
        tasks = [w.task for w in self._workers.values() if w.task is not None]
        if not tasks:
            return
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def close_neo4j_driver(self) -> None:
        """Close the shared driver exactly once, at process shutdown.

        Call ``shutdown_workers()`` first -- see its docstring for why closing
        this driver under a live drainer dead-letters good events.

        No-op if the driver was never built (no session has run yet).
        """
        if self._neo4j_driver is not None:
            await self._neo4j_driver.close()
            self._neo4j_driver = None

    @property
    def write_semaphore(self) -> asyncio.Semaphore:
        """The single shared global cap on concurrent Neo4j-write flushes."""
        self._ensure_infra()
        assert self._write_semaphore is not None
        return self._write_semaphore

    def record_accepted(self, n: int = 1) -> None:
        """Count events admitted to the durable log (ingest accepted)."""
        self._accepted_total += n

    def record_written(self, n: int) -> None:
        """Count events successfully persisted to Neo4j."""
        self._written_total += n

    def record_replayed(self, n: int) -> None:
        """Count events re-driven from the log during recovery."""
        self._replayed_total += n

    def record_purged(self, n: int) -> None:
        """Remove n purged dead-letters from the accepted total (conservation).

        A dead-letter purge drops `dead` by n without ever having been
        `written`, so `accepted` must drop too or the residual latches at +n
        forever. Clamped so accepted never falls below written; an engaged
        clamp logs a warning as an accounting-drift signal.
        """
        if n <= 0:
            return
        target = self._accepted_total - n
        floored = max(self._written_total, target)
        if floored != target:
            logger.warning(
                "record_purged clamp engaged accepted=%d written=%d purge=%d",
                self._accepted_total,
                self._written_total,
                n,
            )
        self._accepted_total = floored

    def record_write_retry(self) -> None:
        """Count a single transient Neo4j-write retry attempt."""
        self._write_retries_total += 1

    def seed_counters(self, accepted: int, written: int) -> None:
        """ADD a crash-recovery baseline to the accepted/written counters.

        On startup the server reconstructs how many events were already
        accepted/written before the crash and seeds those totals so the live
        conservation snapshot stays correct across restarts. This ADDS to the
        running counters rather than replacing them.
        """
        self._accepted_total += accepted
        self._written_total += written

    def pipeline_counters(self) -> dict[str, int]:
        """Snapshot of the live conservation counters (sync, no disk I/O)."""
        return {
            "accepted_total": self._accepted_total,
            "written_total": self._written_total,
            "replayed_total": self._replayed_total,
            "write_retries_total": self._write_retries_total,
        }

    async def pipeline_metrics(self) -> dict[str, Any]:
        """Assemble the pipeline-conservation health block for /status.

        Combines live counters with the disk-derived queue/dead aggregate.
        residual = accepted - written - in_queue - dead. `degraded` is True
        when dead > 0, or when a positive residual persists past
        `_RESIDUAL_DEGRADED_GRACE` seconds (transient clock skew clears
        before then). Live per-process only: finalized session logs are
        deleted, but the in-memory counters persist across restarts via
        `seed_counters`.
        """
        # Cache-only read: NEVER scans the spool. See
        # QueueManager.refresh_all_stats for the incident that required this
        # (an inline per-key walk here made /status time out at 60-180s on a
        # ~5000-key spool while /version answered in 0s on the same replica).
        agg = self.queue_manager.derive_all_stats()
        counters = self.pipeline_counters()
        in_queue = agg["in_queue_total"]
        dead = agg["dead_total"]
        # False only in the window before the background refresher has produced
        # its first snapshot. in_queue/dead are then 0 because they are UNKNOWN,
        # not because they are zero -- so the residual below would be inflated by
        # exactly the backlog we cannot see yet.
        stats_available = agg.get("stats_available", True)
        residual = (
            counters["accepted_total"] - counters["written_total"] - in_queue - dead
        )
        # A NEGATIVE residual is never data loss: written+in_queue+dead cannot
        # legitimately exceed accepted, so residual<0 is purely a sampling skew
        # between the fresh counters and the cached disk snapshot. Clamp the
        # loss signal at zero -- only a positive residual can mean real loss.
        # Suppress the loss signal entirely while the aggregates are unknown:
        # reporting a fabricated residual (and latching _residual_positive_since
        # from it) would trade a hanging endpoint for a lying one.
        lost = max(0, residual) if stats_available else 0
        now = time.monotonic()
        if lost > 0:
            if self._residual_positive_since is None:
                self._residual_positive_since = now
            sustained = (
                now - self._residual_positive_since
            ) >= _RESIDUAL_DEGRADED_GRACE
        else:
            self._residual_positive_since = None
            sustained = False
        # dead>0 is an accounted-for loss and is degraded immediately (no grace).
        # A positive residual is degraded only once it has PERSISTED past the
        # grace window -- transient in-flight skew clears before then.
        # dead>0 cannot be trusted before the first snapshot either -- it is 0
        # by absence, not by measurement -- so degraded stays False until the
        # refresher has actually looked.
        degraded = stats_available and (dead > 0 or sustained)
        return {
            "accepted_total": counters["accepted_total"],
            "written_total": counters["written_total"],
            "replayed_total": counters["replayed_total"],
            "write_retries_total": counters["write_retries_total"],
            "in_queue_total": in_queue,
            "dead_letter_total": dead,
            "residual": residual if stats_available else None,
            "degraded": degraded,
            # Callers must be able to tell "measured zero" from "not yet
            # measured"; as_of_seconds carries the snapshot's age (None before
            # the first refresh), mirroring /status's spool.as_of_seconds.
            "stats_available": stats_available,
            "as_of_seconds": self.queue_manager.all_stats_age_seconds(),
        }

    async def _process_one(
        self,
        worker: SessionWorker,
        event: str,
        data: dict[str, Any],
        handlers: Any,
        *,
        working_dir: str | None = None,
        event_identity: str | None = None,
    ) -> None:
        """Dispatch one event, update worker stats, and record to the ring buffer.

        *working_dir* is the envelope-level working directory read off the
        queued line (``None`` when the line carries none); it is forwarded to
        the pipeline so the Session node can be attributed to the folder the
        session ran in.
        """
        result = "ok"
        error = ""
        try:
            await process_event(
                worker,
                event,
                data,
                handlers,
                working_dir=working_dir,
                event_identity=event_identity,
            )
            worker.last_event = event
            worker.last_event_time = time.time()
            worker.events_processed += 1
        except Exception as exc:
            if isinstance(exc, UnsafeMetadataDirectory):
                # Preserve error accounting without putting private storage
                # exception text in /status. The drainer logs the sampled retry.
                error = _EXPIRY_RETRY_ERROR
            else:
                logger.exception(
                    "process_one_failed session=%s event=%s", worker.session_id, event
                )
                error = str(exc)
            result = "error"
            worker.error_count += 1
            raise  # Propagate so the drainer dead-letters this line
        finally:
            ring_buffer.add(
                EventRecord(
                    timestamp=time.time(),
                    event=event,
                    session_id=data.get("session_id", ""),
                    workspace=worker.workspace,
                    result=result,
                    error=error,
                )
            )

    async def _flush_barrier(self, worker: SessionWorker) -> None:
        """The one Neo4j-write boundary: a semaphore-gated, awaited flush.

        The semaphore caps concurrent write transactions across all session
        drainers. The offset must only advance after this returns successfully.

        Commit-after-flush is correct only because ``neo4j_store._flush_body``
        snapshots-and-clears the buffer under ``_flush_lock`` and RESTORES it on
        failure, plus the empty-buffer early return. That file is not modified
        here; this barrier depends on it. This is also the ONLY place a flush
        may happen -- a handler that flushes on its own would write outside the
        semaphore (see ``SessionHandler._handle_end``).
        """
        if self.flush_gate is not None:
            async with self.flush_gate.acquire(recovery=self.is_recovery):
                await self._flush_graph(worker)
            return
        async with self.write_semaphore:
            await self._flush_graph(worker)

    async def _flush_graph(self, worker: SessionWorker) -> None:
        """Perform one graph flush while the caller holds its scheduler permit."""
        await worker.services.graph.flush()
        # Stamped here (the one flush boundary) as liveness proof the drainer
        # reached and finished the write barrier.
        worker.last_successful_flush = time.time()

    @asynccontextmanager
    async def _recovery_write_guard(self) -> AsyncIterator[None]:
        """Hold the optional recovery-only pause guard across flush and commit."""
        if not self.is_recovery or self.recovery_write_guard is None:
            yield
            return
        async with self.recovery_write_guard():
            yield

    async def _flush_and_commit(
        self,
        worker: SessionWorker,
        records: list[Record],
        commit_to: int,
        eligibility_records: list[Record] | None = None,
    ) -> None:
        """Flush records and acknowledge their offset under the recovery guard.

        ``records`` are the records whose receipts are completed and whose
        offset is acknowledged.  ``eligibility_records`` is the full batch that
        was dispatched into the graph buffer; it is what the recovery
        eligibility hook inspects.  They differ when a batch reaches
        ``session:end``: the terminal record is buffered (and therefore flushed)
        but left unacknowledged, so judging eligibility on ``records`` alone
        would let a quarantined terminal record reach the graph.  ``None``
        means every dispatched record is also acknowledged.

        The optional pre-flush hook runs immediately before this recovery
        worker competes for a graph-write slot. Its guard remains held through
        the dependent receipt transition and queue commit, so an administrator
        pause cannot return while a recovery graph write or acknowledgement is
        still in flight.
        """
        if self.is_recovery and self.pre_flush is not None:
            ready = self.pre_flush()
            if inspect.isawaitable(ready):
                await ready
        async with self._recovery_write_guard():
            # This check belongs *inside* the pause guard.  If pause wins the
            # hand-off after pre_flush, it can terminalize the selected record
            # before resume; if the drainer wins, pause waits for this flush.
            # Checking before the guard would leave a stale enqueued result
            # that could write after pause/quarantine/resume.
            if self.is_recovery and self.before_recovery_flush is not None:
                eligible = self.before_recovery_flush(
                    worker,
                    records if eligibility_records is None else eligibility_records,
                )
                if inspect.isawaitable(eligible):
                    await eligible
            await self._flush_barrier(worker)
            await self._before_commit(worker, records)
            try:
                await self.queue_manager.commit(worker.session_id, commit_to)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Keep the recovery pause guard around the acknowledgement,
                # while allowing callers to keep the established supervision
                # boundary for ambiguous queue-commit failures.
                raise _QueueCommitFailure from exc

    async def _quarantine_and_commit(
        self, worker: SessionWorker, record: Record
    ) -> None:
        """Publish a recovery quarantine and acknowledge its queue line as one unit.

        The dead letter is already durable.  The receipt turns ``quarantined``
        (operator-visible) and the old line's offset is then committed; an
        operator retry must observe either neither or both, never the receipt
        alone, or it would reuse the still-queued old line and the late
        acknowledgement would read as proof that the retry was written.

        Lock order is pause guard -> ``quarantine_retry_lock``.  Under the
        lock the pair is awaited uninterrupted, so cancelling this drainer
        (shutdown, idle reap) neither releases the lock with the rename still
        in flight nor orphans the receipt's SQLite thread.  Receipt and
        acknowledgement errors propagate to supervision unchanged.  Without a
        lock (the live registry) the pair simply runs under the pause guard.
        """
        async with self._recovery_write_guard():
            lock = self.quarantine_retry_lock
            if lock is None:
                await self._publish_quarantine_then_ack(worker, record)
                return
            async with lock:
                await _await_uninterrupted(
                    self._publish_quarantine_then_ack(worker, record)
                )

    async def _publish_quarantine_then_ack(
        self, worker: SessionWorker, record: Record
    ) -> None:
        """Receipt first, then the offset: a crash between them replays the line."""
        await self._before_quarantine(worker, record)
        await self.queue_manager.commit(worker.session_id, record.end)

    async def _post_commit(self, worker: SessionWorker, records: list[Record]) -> None:
        """Best-effort receipt transition after an irreversible queue commit.

        A receipt-store failure is never delivery failure: the record is already
        committed and must not re-enter handlers or dead-letter processing.
        Reconciliation retries the transition from durable receipt/queue state.
        """
        if self.on_batch_written is None or not records:
            return
        try:
            completed = self.on_batch_written(worker, records)
            if inspect.isawaitable(completed):
                await completed
        except Exception:
            logger.exception(
                "post_commit_transition_failed session=%s", worker.session_id
            )
            if self.on_post_commit_failure is not None:
                retry = self.on_post_commit_failure()
                if inspect.isawaitable(retry):
                    asyncio.ensure_future(retry)

    async def _before_commit(
        self, worker: SessionWorker, records: list[Record]
    ) -> None:
        """Persist recovery completion after flush but before queue acknowledgement.

        Unlike ``_post_commit``, failures propagate: advancing an offset when
        its recovery receipt has not reached a durable terminal state would
        strand the receipt after a crash. Replaying a record after this hook
        succeeds is safe because graph writes and terminal receipt marks are
        idempotent.
        """
        if self.on_batch_flushed is None or not records:
            return
        completed = self.on_batch_flushed(worker, records)
        if inspect.isawaitable(completed):
            await completed

    async def _before_quarantine(self, worker: SessionWorker, record: Record) -> None:
        """Persist a recovery quarantine transition before acknowledging its line."""
        if self.on_record_quarantined is None:
            return
        completed = self.on_record_quarantined(worker, record)
        if inspect.isawaitable(completed):
            await completed

    async def drain_worker(
        self, worker: SessionWorker, flush_timeout: float = 30.0
    ) -> None:
        """Durable drain loop for one session.

        Reads batches after the committed offset, dispatches each event, runs
        the flush barrier, and commits only on success; an exhausted retry
        budget dead-letters the batch line-by-line.

        Any other exception propagates -- `_on_drain_done` is the sole
        supervision point (logs, closes, deregisters so a respawn or boot
        `recover()` picks it up). A terminal `session:end` record is left
        uncommitted so a later drain re-enters `_finalize_session`.

        The queue owns all byte-position math; this registry only chooses
        which offset to commit via `qm.commit`/`qm.dead_letter`. When idle,
        the drainer waits for a queue-owned append notification, performing
        stale reaping and spool trimming at the flush-timeout cadence.
        """
        handlers = setup_handlers(worker.services)
        qm = self.queue_manager
        session_id = worker.session_id
        poll_interval = min(flush_timeout, _DRAIN_POLL_INTERVAL)
        maintenance_deadline = time.monotonic() + flush_timeout
        attempts = 0
        # Separate from `attempts` on purpose: the poison budget is finite and
        # ends in a dead-letter, the transient one is unbounded and never does.
        transient_attempts = 0
        # Double the prior capped delay, never an unbounded integer exponent.
        delay = 0.0

        batch: Batch | None = None
        committed_records: list[Record] | None = None
        while True:
            try:
                # Clear/snapshot before reading while retaining this guard.
                # An append between the empty read and wait increments the
                # generation, so it cannot be missed; a concurrent trim cannot
                # replace the guard under this waiter.
                with qm.append_waiter(session_id) as append_waiter:
                    generation = append_waiter.clear_before_read()
                    batch = await qm.read_batch(
                        session_id, max_items=self.drain_batch_size
                    )
                    if not batch.records:
                        await append_waiter.wait_for_change(
                            generation, deadline=maintenance_deadline
                        )

                if not batch.records:
                    if time.monotonic() >= maintenance_deadline:
                        maintenance_deadline = time.monotonic() + flush_timeout
                        settings = get_settings()
                        if (
                            worker.last_event_time > 0
                            and time.time() - worker.last_event_time
                            > settings.stale_session_timeout
                        ):
                            logger.info(
                                "session_reaped_stale session=%s idle_seconds=%s",
                                session_id,
                                settings.stale_session_timeout,
                                extra={"session_id": session_id},
                            )
                            await self._safe_close(worker)
                            self._deregister(session_id)
                            return
                        # Trim as we go: don't wait for a clean session:end
                        # (_finalize_session) to reclaim disk. delete_drained
                        # is idempotent, takes the key's file_lock, REFUSES
                        # (returns False, cheaply) while any uncommitted
                        # bytes remain, keeps .dead.jsonl, and unlinks a
                        # stale .offset so a log recreated later cannot read
                        # past its own end -- the exact same call
                        # _finalize_session already makes, just triggered
                        # here too, earlier and repeatedly, so a session
                        # that goes quiet without ever finalizing cleanly
                        # (crash, orphan, indefinite idle) doesn't keep its
                        # drained .log/.offset on disk -- and off every
                        # later boot's recovery scan -- forever.
                        if await qm.delete_drained(session_id):
                            # INFO, not DEBUG: a reclaim that leaves no trace
                            # in the journal is one an operator cannot confirm
                            # is happening. Measured 2026-09-09: 16 files were
                            # trimmed on a live box and the log showed nothing.
                            logger.info(
                                "spool_trimmed session=%s",
                                session_id,
                                extra={"session_id": session_id},
                            )
                    continue

                maintenance_deadline = time.monotonic() + flush_timeout

                # --- dispatch + durable write barrier, one error path ---
                try:
                    safe_count, terminal_at = await self._process_batch(
                        worker, batch, handlers
                    )
                    commit_to = batch.end_offset if terminal_at is None else terminal_at
                    committed_records = (
                        batch.records
                        if terminal_at is None
                        else batch.records[:safe_count]
                    )
                    await self._flush_and_commit(
                        worker,
                        committed_records,
                        commit_to,
                        eligibility_records=batch.records,
                    )
                except _QueueCommitFailure as failure:
                    # An acknowledgement's outcome is ambiguous.  It must
                    # escape the payload retry/dead-letter policy and be
                    # handled by the sole drain-worker supervisor.
                    assert failure.__cause__ is not None
                    raise failure.__cause__ from None
                except asyncio.CancelledError:
                    # INFO not ERROR: a cancel here is normally deliberate
                    # (shutdown, idle reap, test teardown), not a failure.
                    logger.info(
                        "drain_worker_cancelled session=%s site=%s",
                        session_id,
                        "dispatch",
                        extra={"session_id": session_id},
                    )
                    await self._safe_close(worker)
                    # Must deregister so get_or_create builds a fresh worker --
                    # else start_drain's store_closed guard refuses it forever.
                    self._deregister(session_id)
                    return
                except Exception as exc:
                    if _is_transient_infra_error(exc):
                        # The dependency is down, not the payload. Retrying is
                        # the whole point -- never spend the poison budget, so
                        # `_handle_exhausted_batch` is unreachable from here
                        # and nothing is dead-lettered or committed past.
                        transient_attempts += 1
                        self.record_write_retry()
                        delay = min(
                            _TRANSIENT_BACKOFF_BASE
                            if transient_attempts == 1
                            else delay * 2,
                            _TRANSIENT_BACKOFF_CAP,
                        )
                        _log_transient_retry(
                            session_id, transient_attempts, delay, exc
                        )
                        await asyncio.sleep(delay)
                        continue

                    # Deterministic failure: the pre-existing poison path.
                    transient_attempts = 0
                    attempts += 1
                    self.record_write_retry()
                    # First failure: WARNING w/ traceback. Middle attempts: DEBUG.
                    # Exhaustion: single ERROR. Avoids a per-attempt traceback storm.
                    if attempts == 1:
                        logger.warning(
                            "drain_batch_failed session=%s attempt=%d",
                            session_id,
                            attempts,
                            exc_info=True,
                            extra={"session_id": session_id},
                        )
                    elif attempts >= self._max_delivery_attempts:
                        logger.error(
                            "drain_batch_exhausted session=%s attempts=%d",
                            session_id,
                            attempts,
                            extra={"session_id": session_id},
                        )
                    else:
                        logger.debug(
                            "drain_batch_failed session=%s attempt=%d",
                            session_id,
                            attempts,
                            extra={"session_id": session_id},
                        )
                    if attempts >= self._max_delivery_attempts:
                        # Budget spent: isolate the batch line-by-line and dead-letter.
                        try:
                            terminal_seen = await self._handle_exhausted_batch(
                                worker, batch, handlers
                            )
                        except _TransientInfraFailure as abort:
                            # The dependency went down PART WAY THROUGH isolation.
                            # Records already isolated are accounted for; the one
                            # that hit this was neither dead-lettered nor
                            # committed. Reset the poison budget and fall back to
                            # transient retry rather than dead-lettering healthy
                            # records against a database that simply is not there.
                            attempts = 0
                            transient_attempts += 1
                            delay = min(
                                _TRANSIENT_BACKOFF_BASE
                                if transient_attempts == 1
                                else delay * 2,
                                _TRANSIENT_BACKOFF_CAP,
                            )
                            if isinstance(abort.__cause__, UnsafeMetadataDirectory):
                                _log_transient_retry(
                                    session_id, transient_attempts, delay, abort.__cause__
                                )
                            else:
                                logger.warning(
                                    "drain_isolation_aborted_transient session=%s "
                                    "attempt=%d backoff=%.2fs error=%s; remaining "
                                    "records held in the queue, NOT dead-lettered",
                                    session_id,
                                    transient_attempts,
                                    delay,
                                    abort.__cause__,
                                    extra={"session_id": session_id},
                                )
                            await asyncio.sleep(delay)
                            continue
                        if terminal_seen:
                            # Mirror the normal terminal branch below: the
                            # session:end record was left uncommitted, so
                            # finalize instead of resuming the drain loop.
                            await self._finalize_session(worker, handlers)
                            return
                        attempts = 0
                        continue
                    # Not yet exhausted: back off before re-reading the same
                    # offset (idempotent MERGE makes the replay a no-op).
                    await asyncio.sleep(poll_interval)
                    continue

                attempts = 0
                # Commit only up to session:end -- leaving it uncommitted makes
                # "ended but not finalized" durable across a respawn/recover().
                counted = len(batch.records) if terminal_at is None else safe_count
                self.record_written(counted)
                await self._post_commit(worker, committed_records)
                logger.debug(
                    "batch_committed events=%d offset=%d",
                    counted,
                    commit_to,
                    extra={"session_id": session_id},
                )

                if terminal_at is not None:
                    await self._finalize_session(worker, handlers)
                    return

            except asyncio.CancelledError:
                # Cancelled while reading/idle (outer site; never reaches the inner try).
                logger.info(
                    "drain_worker_cancelled session=%s site=%s",
                    session_id,
                    "loop",
                    extra={"session_id": session_id},
                )
                await self._safe_close(worker)
                self._deregister(session_id)  # See the note above.
                return
            finally:
                # Iteration ownership ends before the next read or idle await.
                batch = None
                committed_records = None

    @staticmethod
    def _parse_line(
        raw: bytes,
    ) -> tuple[str, str, str | None, dict[str, Any], str | None]:
        """Decode an appended event line (raw EventRequest JSON).

        ``working_dir`` is a TOP-LEVEL envelope field (a sibling of
        ``workspace``), not part of ``data`` — the hook emits it as a session
        attribute rather than event content.  Reading it here, off the durable
        queue line, is what makes working-dir attribution crash-safe: the value
        was persisted with the event by ``post_events`` (which stores the raw
        request body verbatim), so a worker respawned by crash recovery or
        dead-letter replay reads the same value from the same bytes.  Binding
        it to the in-memory worker instead would lose it on every restart.

        Returns ``None`` — never ``""`` — when the line carries no working_dir,
        so "not reported" stays distinguishable from a blank path downstream.
        The final result is the optional server-owned event identity. Missing
        markers deliberately keep historical queue and dead-letter records on
        their legacy node IDs.
        """
        obj = json.loads(raw.decode("utf-8"))
        event_identity = obj.get(SPOOL_EVENT_IDENTITY)
        return (
            obj["event"],
            obj.get("workspace", ""),
            obj.get("working_dir") or None,
            obj.get("data", {}),
            event_identity if isinstance(event_identity, str) else None,
        )

    async def _process_batch(
        self, worker: SessionWorker, batch: Batch, handlers: Any
    ) -> tuple[int, int | None]:
        """Dispatch every record; report the first terminal boundary.

        Returns ``(safe_count, terminal_at)``: ``terminal_at`` is the queue-
        produced start offset of the first ``session:end`` record (or None),
        and ``safe_count`` is how many records precede it. Every record is
        still dispatched -- a failed terminal dispatch still goes through
        the retry/isolation path.

        CONSEQUENCE -- ``session:end`` IS DISPATCHED TWICE PER SESSION. It is
        dispatched here, but ``terminal_at`` leaves it UNCOMMITTED so that
        "ended but not finalized" survives a respawn; ``_finalize_session``
        then re-reads it via ``_drain_to_eof`` and dispatches it again. Every
        handler on the terminal path must therefore be idempotent. The three
        that claim ``session:end`` today (the data_layer_1 field lifter,
        ``SessionHandler`` in data_layer_2, and ``DelegationHandler`` in
        data_layer_3) are read-then-MERGE and tolerate it. Any new terminal
        handler with a non-idempotent side effect (counters, appends,
        notifications) will double-fire here.
        """
        from context_intelligence_server.pipeline import (
            TERMINAL_EVENTS,
        )

        terminal_at: int | None = None
        safe_count = 0
        for rec in batch.records:
            event, _workspace, working_dir, data, event_identity = self._parse_line(
                rec.raw
            )
            await self._process_one(
                worker,
                event,
                data,
                handlers,
                working_dir=working_dir,
                event_identity=event_identity,
            )
            if terminal_at is None:
                if event in TERMINAL_EVENTS:
                    terminal_at = rec.start
                else:
                    safe_count += 1
        return safe_count, terminal_at

    async def _handle_exhausted_batch(
        self, worker: SessionWorker, batch: Batch, handlers: Any
    ) -> bool:
        """Reprocess a poison batch one line at a time (linear isolation).

        Each record is dispatched and flushed individually. A record that
        fails is dead-lettered and its buffer residue discarded so it can't
        contaminate later records. Every non-terminal record advances the
        offset to its own queue-produced end, so it is fully accounted for.

        A record that successfully parses as a terminal ``session:end``
        record is NOT dispatched or committed here -- isolation stops
        immediately and returns True, leaving that record (and anything
        after it) uncommitted, mirroring the normal drain loop's terminal
        semantics (see ``drain_worker``/``_process_batch``). The caller must
        then call ``_finalize_session`` instead of resuming the drain loop,
        exactly like the non-exhausted terminal path: ``_finalize_session``'s
        own ``_drain_to_eof`` re-reads and re-dispatches the terminal record.
        A record whose bytes fail to parse is NOT terminal -- it is
        dead-lettered and committed past like any other poison line.

        Returns False when the whole batch is isolated without ever
        reaching a terminal record (unchanged behavior: no finalization).

        Raises ``_TransientInfraFailure`` when a record's individual failure
        is an infrastructure failure rather than a property of that record
        (see ``_is_transient_infra_error``). Isolation stops there with that
        record NEITHER dead-lettered NOR committed, and the caller returns to
        transient retry. Without this, an outage that begins mid-isolation
        dead-letters every remaining healthy record in the batch -- the
        2026-09-09 loss mechanism, just one level down.
        """
        qm = self.queue_manager
        session_id = worker.session_id
        # The failed batch flush left writes resident in the store buffer --
        # discard so the first isolated record flushes from a clean buffer.
        worker.services.graph.discard_buffer()
        for rec in batch.records:
            try:
                event, _ws, working_dir, data, event_identity = self._parse_line(
                    rec.raw
                )
            except Exception as exc:
                # Unparseable: can't be a terminal record -- poison as before.
                await qm.dead_letter(session_id, rec.raw, str(exc))  # no re-framing
                logger.warning(
                    "dead_letter session=%s error=%s",
                    session_id,
                    exc,
                    exc_info=exc,
                    extra={"session_id": session_id},
                )
                worker.services.graph.discard_buffer()
                await self._quarantine_and_commit(worker, rec)
                continue

            from context_intelligence_server.pipeline import TERMINAL_EVENTS

            if event in TERMINAL_EVENTS:
                return True

            wrote = False
            committed = False
            quarantined = False
            try:
                await self._process_one(
                    worker,
                    event,
                    data,
                    handlers,
                    working_dir=working_dir,
                    event_identity=event_identity,
                )
                await self._flush_and_commit(worker, [rec], rec.end)
                wrote = True
                committed = True
            except _QueueCommitFailure as failure:
                # See drain_worker: queue commits are never retried as
                # delivery failures or converted into a dead letter.
                assert failure.__cause__ is not None
                raise failure.__cause__ from None
            except Exception as exc:
                if _is_transient_infra_error(exc):
                    # NOT this record's fault -- the database is unreachable.
                    # Dead-lettering here is exactly how 78,422 healthy events
                    # were destroyed on 2026-09-09. Abort isolation with
                    # nothing dead-lettered and nothing committed for this
                    # record; the drain loop retries it.
                    worker.services.graph.discard_buffer()
                    raise _TransientInfraFailure(
                        _EXPIRY_RETRY_ERROR
                        if isinstance(exc, UnsafeMetadataDirectory)
                        else str(exc)
                    ) from exc
                await qm.dead_letter(session_id, rec.raw, str(exc))  # no re-framing
                quarantined = True
                logger.warning(
                    "dead_letter session=%s error=%s",
                    session_id,
                    exc,
                    exc_info=exc,
                    extra={"session_id": session_id},
                )
                # Drop the failed record's residue so it cannot contaminate
                # the NEXT record's flush. A successful flush clears the
                # buffer itself; only the failure path needs this.
                worker.services.graph.discard_buffer()
            if not committed:
                # Only a quarantined record gets here: every other failure
                # above raised.
                await self._quarantine_and_commit(worker, rec)
            if wrote:
                self.record_written(1)
                await self._post_commit(worker, [rec])
            elif quarantined:
                # Quarantine is already durable before the acknowledgement.
                pass
        return False

    async def _drain_to_eof(self, worker: SessionWorker, handlers: Any) -> bool:
        """Drain every remaining record for this session up to EOF.

        Retry an unavailable expiry dependency in this worker until restored.
        Returns True when fully drained. Returns False on other tail failures --
        nothing was committed, and the caller must not finalize.
        """
        qm = self.queue_manager
        session_id = worker.session_id
        transient_attempts = 0
        delay = 0.0
        while True:
            tail = await qm.read_batch(session_id, max_items=self.drain_batch_size)
            if not tail.records:
                return True
            try:
                await self._process_batch(worker, tail, handlers)
                await self._flush_and_commit(worker, tail.records, tail.end_offset)
            except _QueueCommitFailure as failure:
                # Finalization cannot safely turn an ambiguous queue commit
                # into an orphan: the main supervisor must close and
                # deregister it for a fresh recovery worker.
                assert failure.__cause__ is not None
                raise failure.__cause__ from None
            except UnsafeMetadataDirectory as exc:
                # Expiry is a dependency, not an orphan-worthy payload failure.
                # Retain the durable tail and retry without a new event or worker.
                transient_attempts += 1
                self.record_write_retry()
                delay = min(
                    _TRANSIENT_BACKOFF_BASE if transient_attempts == 1 else delay * 2,
                    _TRANSIENT_BACKOFF_CAP,
                )
                _log_transient_retry(session_id, transient_attempts, delay, exc)
                await asyncio.sleep(delay)
                continue
            except Exception:
                logger.exception("finalize_tail_flush_failed session=%s", session_id)
                return False  # NOT finalized: keep worker alive, tail uncommitted
            transient_attempts = 0
            delay = 0.0
            self.record_written(len(tail.records))
            await self._post_commit(worker, tail.records)
            logger.debug(
                "batch_committed events=%d offset=%d",
                len(tail.records),
                tail.end_offset,
                extra={"session_id": session_id},
            )

    async def _finalize_session(self, worker: SessionWorker, handlers: Any) -> None:
        """session:end seen: drain to EOF, record CompletedSession, delete
        the drained log, close the graph, then deregister -- in that order.

        If the tail flush fails, finalization is aborted (no record/close)
        so a respawn retries. ``delete_drained`` returning False means an
        append landed after drain -- retried up to
        ``_FINALIZE_DELETE_ATTEMPTS`` times, re-draining each time; a
        persistent failure retains the log as a bounded, non-lossy residual.
        """
        qm = self.queue_manager
        session_id = worker.session_id
        if not await self._drain_to_eof(worker, handlers):
            # Orphan: still registered, task about to finish. Recoverable --
            # a respawn or boot recover() re-enters _finalize_session. Stays
            # registered so orphaned_sessions() surfaces it on /status.
            logger.warning(
                "finalize_orphan session=%s reason=tail_flush_failed "
                "recoverable=respawn",
                session_id,
                extra={"session_id": session_id},
            )
            return

        ended_at = time.time()
        self._completed.append(
            CompletedSession(
                session_id=session_id,
                workspace=worker.workspace,
                started_at=worker.started_at,
                ended_at=ended_at,
                events_processed=worker.events_processed,
                error_count=worker.error_count,
                duration_seconds=ended_at - worker.started_at,
            )
        )
        # Reclaim disk (keep .dead.jsonl). delete_drained's return is
        # load-bearing: False means an append landed after drain -- retry below.
        for attempt in range(1, _FINALIZE_DELETE_ATTEMPTS + 1):
            if await qm.delete_drained(session_id):
                break
            logger.warning(
                "finalize_delete_retained session=%s attempt=%d/%d",
                session_id,
                attempt,
                _FINALIZE_DELETE_ATTEMPTS,
                extra={"session_id": session_id},
            )
            if attempt == _FINALIZE_DELETE_ATTEMPTS:
                # Give up: log retained, picked up by recover() or the sweep.
                logger.error(
                    "finalize_delete_gave_up session=%s retained_log=true "
                    "pickup=recover_sweep",
                    session_id,
                    extra={"session_id": session_id},
                )
                break
            if not await self._drain_to_eof(worker, handlers):
                # Permanent orphan: this session can never re-enter
                # _finalize_session, so nothing will retry it on its own.
                # Stays registered so orphaned_sessions() surfaces it on /status.
                logger.error(
                    "finalize_orphan session=%s reason=delete_retry_exhausted "
                    "permanent=true",
                    session_id,
                    extra={"session_id": session_id},
                )
                return  # late-tail flush failed: same semantics as the first pass
        await self._safe_close(worker)
        self._deregister(session_id)  # the LAST act -- no await after this
        logger.info(
            "session_finalized session=%s events=%d",
            session_id,
            worker.events_processed,
            extra={"session_id": session_id},
        )

    async def _safe_close(self, worker: SessionWorker) -> None:
        """Close the graph store. A worker whose store has been closed is
        never revived (see ``start_drain``'s guard) -- mark it FIRST, before
        the await, so there is no suspension point between "we began
        closing" and "it is marked"."""
        worker.store_closed = True
        try:
            if self.is_recovery:
                # Every abandoned path converges here (idle, died, cancel,
                # backoff). Unflushed recovery data is unacknowledged and
                # replays from the queue; flushing it here would bypass the
                # pause guard and quarantine eligibility checks.
                worker.services.graph.discard_buffer()
            await worker.services.graph.close()
        except Exception:
            logger.exception("graph.close failed for session %s", worker.session_id)

    @staticmethod
    def _task_failure(task: asyncio.Task) -> BaseException | None:
        """The exception a finished task died with, else None.

        None for a task that is still running, was cancelled, or returned
        cleanly. Checking ``cancelled()`` first is mandatory: ``task.exception()``
        RAISES ``CancelledError`` on a cancelled task.
        """
        if not task.done() or task.cancelled():
            return None
        return task.exception()

    def _on_drain_done(self, worker: SessionWorker, task: asyncio.Task) -> None:
        """The ONE supervision point for a finished drain task.

        Synchronous by asyncio contract, invoked via ``call_soon`` exactly
        once per task, and only ever AFTER the task is done -- so it can
        never race a live drainer.
        """
        exc = self._task_failure(task)
        if exc is None:
            return  # cancelled, or a clean return
        session_id = worker.session_id
        try:
            logger.error(
                "drain_worker_died session=%s",
                session_id,
                exc_info=exc,
                extra={"session_id": session_id},
            )
        finally:
            # Teardown must happen even if logging itself failed.
            self._deregister(session_id)  # sync; first, so revival unblocks
            try:
                close_task = asyncio.get_running_loop().create_task(
                    self._safe_close(worker), name=f"close-{session_id}"
                )
            except RuntimeError:  # loop already closing at shutdown
                logger.warning(
                    "drain_worker_died_close_skipped session=%s",
                    session_id,
                    extra={"session_id": session_id},
                )
            else:
                # Hold a strong ref -- asyncio only keeps a weak one, so
                # without this the close task can be GC'd mid-execution.
                self._close_tasks.add(close_task)
                close_task.add_done_callback(self._close_tasks.discard)

    def start_drain(self, worker: SessionWorker) -> None:
        if worker.store_closed:
            # Spent store: draining through it would dead-letter good events.
            # The closer MUST also deregister, or this refuses the worker forever.
            return
        task = worker.task
        if task is not None:
            if not task.done():
                return  # live drainer -- nothing to do
            if self._task_failure(task) is not None:
                # Crashed; the done-callback owns teardown and will deregister.
                return
        # A previous, cleanly-finished task means this is a respawn, distinct
        # from a brand-new worker (task is None, logged by get_or_create).
        respawn = task is not None
        new_task = asyncio.create_task(
            self.drain_worker(worker), name=f"drain-{worker.session_id}"
        )
        new_task.add_done_callback(functools.partial(self._on_drain_done, worker))
        worker.task = new_task
        if respawn:
            logger.info(
                "drainer_respawned session=%s",
                worker.session_id,
                extra={"session_id": worker.session_id},
            )

    def get_or_create(
        self,
        session_id: str,
        workspace: str,
        created_by: str | None = None,
    ) -> SessionWorker:
        if session_id not in self._workers:
            settings = get_settings()
            blob_store = AsyncDiskBlobStore(root=settings.blob_path)
            _admin = settings.resolve_neo4j_admin()
            neo4j_store = Neo4jGraphStore(
                uri=_admin.url,
                auth=_admin.auth,
                driver=self.neo4j_driver,
                flush_chunk_rows=settings.neo4j_flush_chunk_rows,
                flush_chunk_bytes=settings.neo4j_flush_chunk_bytes,
                neo4j_lock_timeout=settings.neo4j_lock_timeout,
            )
            self._workers[session_id] = SessionWorker(
                session_id=session_id,
                workspace=workspace,
                services=HookStateService(
                    workspace=workspace,
                    created_by=created_by,
                    blob_store=blob_store,
                    graph_store=neo4j_store,
                ),
            )
            self.start_drain(self._workers[session_id])
            logger.info(
                "drainer_spawned session=%s",
                session_id,
                extra={"session_id": session_id},
            )
        else:
            # Respawn on every repeat event so a deregistered-but-not-yet-
            # revived worker comes back the moment traffic resumes.
            self.start_drain(self._workers[session_id])
            # Each session_id is owned by exactly one contributor. ERROR (not
            # WARNING) so monitoring surfaces a violation; ingest still proceeds.
            if created_by is not None:
                bound = getattr(
                    self._workers[session_id].services.graph, "created_by", None
                )
                if bound is not None and bound != created_by:
                    logger.error(
                        "session_ownership_invariant_violation session=%s "
                        "bound_contributor=%s conflicting_contributor=%s",
                        session_id,
                        bound,
                        created_by,
                        extra={
                            "session_id": session_id,
                            "bound_contributor": bound,
                            "conflicting_contributor": created_by,
                        },
                    )
        return self._workers[session_id]

    def remove(self, session_id: str) -> None:
        worker = self._workers.pop(session_id, None)
        if worker and worker.task and not worker.task.done():
            # Forced removal of a still-live task; the normal path is a graceful finalize.
            logger.info(
                "drain_worker_remove session=%s had_live_task=%s",
                session_id,
                True,
                extra={"session_id": session_id},
            )
            worker.task.cancel()

    def _deregister(self, session_id: str) -> None:
        """Remove worker from registry WITHOUT cancelling its asyncio task."""
        self._workers.pop(session_id, None)

    def _register_for_test(self, worker: SessionWorker) -> None:
        """Insert a pre-built worker into the registry — for use in tests only.

        Avoids direct access to the private ``_workers`` dict in test helpers
        while keeping the public API uncluttered.
        """
        self._workers[worker.session_id] = worker

    def completed_sessions(self) -> list[CompletedSession]:
        """Return completed sessions sorted by most recently ended first."""
        return sorted(self._completed, key=lambda s: s.ended_at, reverse=True)

    def workers(self) -> list[SessionWorker]:
        """Return the list of all active SessionWorker objects."""
        return list(self._workers.values())

    def orphaned_sessions(self) -> list[SessionWorker]:
        """Return workers still registered whose drain task has finished.

        Orphaned iff in ``_workers`` AND ``task.done()`` -- catches a tail-
        flush failure that returns early without deregistering, and any
        unhandled exception escaping the drain loop. Deterministic, no timer.
        """
        return [
            worker
            for worker in self._workers.values()
            if worker.task is not None and worker.task.done()
        ]

    def active_count(self) -> int:
        return len(self._workers)

    def active_sessions(self) -> list[str]:
        return sorted(self._workers.keys())
