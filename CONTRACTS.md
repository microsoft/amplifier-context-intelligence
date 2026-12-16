# Context Intelligence Server contracts

These are the boundaries behind the [product vision](VISION.md). ING-1
and READ-1 cover ingestion and access. RST-1 applies throughout recovery.
RET-2 is the approved product direction for new jobs. RET-1 describes the
existing implementation and legacy compatibility, not the goal for new jobs.
For deployed behavior consult the release documentation.

## ING-1 — Acceptance transfers responsibility

Forwarders rely on ingestion to durably enqueue an event before responding
`202 Accepted` to `POST /events`. After process replacement the server
resumes eligible pending work from the surviving queue. The queue is not
a backup of processed events. Graph visibility follows processing;
acceptance promises neither immediate visibility nor unlimited retries.
The drain worker can change batching without changing that handoff.

**Check:** Interrupt processing after acceptance on disposable storage.
Restart with a backlog, verify HTTP opens without waiting for it to empty,
then follow a valid event through to a query with dependencies restored and
no second POST. Acknowledging a failed enqueue breaks the promise.

**Boundary case:** Start with an empty graph and an empty queue. Send one
event from the middle of a session. Processing can create records referenced
by that event; finding a session node does not establish that earlier events
were restored. Restoring deleted history requires a separate source.

## READ-1 — Reading evidence is distinct from changing it

Readers rely on the API to apply the configured access policy to graph
queries and blob reads. The operator chooses the supported access mode;
the server enforces it, not the client. A read-only grant does not confer
write or prune authority. This is not a promise of per-workspace isolation
or indefinite blob availability. See the [API and settings](README.md).

**Check:** In an authenticated disposable fixture, follow an allowed query
to a retained blob with a read-only grant. Verify the same grant cannot
admit a write or start a prune. Repeat after restart. The client may
present the evidence differently; it cannot widen the grant.

## RST-1 — Optional maintenance does not gate startup

Callers rely on the service lifecycle to isolate retention faults. Operators
must check the relevant dependency or job, not infer readiness from HTTP.
The recovery implementation can vary within the following limits.

When the existing core startup requirements are satisfied, the HTTP lifespan
must reach readiness without waiting for a retention checkpoint read, decode,
rewrite, or scan. This must hold whether the checkpoint is missing, valid,
blocked in I/O, or corrupt. `/status` must not wait for retention either. The
prune API returns `503` until recovery succeeds; a recovery failure must not
be treated as an absent job or permit a new apply.

This does not weaken the server's existing ownership, identity, ingestion, or
storage requirements. During graceful shutdown, do not start a final preview
checkpoint just for shutdown or release ownership before admitted I/O settles.
There is no wall-clock guarantee for a filesystem call already underway.

**Acceptance:** In `tests/test_online_retention.py`,
`test_server_starts_and_answers_while_preview_checkpoint_read_is_blocked` holds
the reader open across lifespan entry and a real `/status` request through
ASGI. It checks valid interrupted and corrupt snapshots, verifies the prune
API stays closed while recovery is pending, and checks that a corrupt snapshot
doesn't take down `/status`. The graceful shutdown regression checks that no
extra checkpoint is written. The blocked-reader test also writes and reads a
new blob before releasing the reader. A denial confined to an optional
checkpoint must not stop ordinary writes when expiry can still be checked.

If the **expiry ledger itself** is inaccessible or untrustworthy, HTTP startup and durable
event admission do not wait for it (the single-writer lock, identity store and
queue must still work). An affected event stays queued; its blob cannot be
published until the server can rule out a tombstone. The restart subprocess
in `tests/integration/test_retention_rollback.py` exercises authenticated
ingestion in that state. `tests/integration/test_blob_pipeline.py` verifies
the original event drains to a readable blob after access returns, without
another POST. This is not a promise of unlimited queue capacity.

An admin may explicitly retry a failed startup checkpoint read after restoring
access on the same mount. Only one background recovery may run. GET, health
checks, and event admission never trigger it. A failed decode, checkpoint
rewrite, or uncertain confirmation is not eligible for an in-process retry.
The retry does not reset job state, extend deadlines, or authorize deletion.

## RET-1 — Preview recovery is bounded and cannot authorize deletion

Operators decide whether to apply. Retention owns recovery of the preview,
not permission to repeat a deletion. Scan strategy is open within these
storage and compatibility limits.

On a supported, persistent volume with one checkpoint writer per canonical
blob root, a valid unconfirmed checkpoint resumes the same UUID, cutoff, and
original scan deadline. Recovered `ready` state retains its original expiry.
Neither recovery nor expiry authorizes deletion. Legacy confirmed jobs
stay interrupted after restart. A preview is a live estimate: remount and crash
recovery may replay work after the last committed checkpoint.

Unconfirmed jobs use `current-preview.json`. Preview and cancellation never
replace the previous release's v1 confirmed snapshot in `current-job.json`.
Only acknowledged cancellation or a durable confirmation supersedes a ready
preview. On recovery, same-ID confirmed state always takes precedence; a
change to the confirmed file since preview admission also supersedes the
preview. An older server that makes no durable change cannot be detected.
A lone v2 checkpoint from the prerelease is validated before background
recovery moves it out of the legacy slot.

The service writes at most four checkpoint names per root: the committed
preview and staging files are capped at 1 MiB each, and the committed
confirmed and staging files at 64 KiB each. Staging records are never
recovered. This bounds live logical checkpoint contents written by this
version, not filesystem metadata, provider-held snapshots, or disk use by the
rest of the server. The deadline assumes a correct clock across replicas.
Checkpoint durability depends on atomic replacement and synchronization.

**Acceptance:** Run the subprocess crash, remount, deadline, and snapshot
checks in `tests/test_online_retention.py`. With the previous release commit
present in the checkout's Git history, run
`uv run pytest tests/integration/test_retention_rollback.py`. It starts an
unconfirmed preview on the new build, stops it, and verifies release 6.13.0
reaches `/status` on the same volume without removing or changing the checkpoint.
Check the abstract crash/space and startup model with
`lean tests/RetentionCheckpoint.lean` (Lean 4.8.0, no extra packages). The model
does not prove Python, filesystem behavior, or an end-to-end restart time.

## RET-2 — Automatically resume eligible unfinished jobs

**Design decision (2026-12-16):** The requester approved resuming explicitly
confirmed **new-format** jobs after restart. This decision does not replace
repository review or authorize a runtime change.
**Delivery gap:** The runtime still follows RET-1. The target is to resume
eligible previews and durably confirmed, started deletions automatically
after each restart without a second confirmation. Keep RET-1's
preview isolation, deadlines, compatibility and checkpoint size limits.
Restart is not cancellation. Requiring a whole scan or apply within one
replica lifetime can prevent reclamation indefinitely.

- Commit progress and accounting together for bounded logical units, including
  inventory construction and large single sessions. Never trust directory
  offsets after remount. Retry transient faults without counting partial work
  twice. Progress requires finite work and enough productive intervals before
  the original deadline, not an uninterrupted replica.
- Only an explicit authorized start within 15 minutes of READY may commit
  approval. Before acknowledging or deleting, durably bind the job, cutoff,
  volume and inventory generation. Resume only that unfinished operation under
  exclusive ownership, even after READY expires. Never upgrade legacy jobs;
  legacy interruption and all terminal decisions are final. Ambiguity, stale approval,
  incompatible rollback or uncertain ownership blocks maintenance only.
- On restart, upgrade or downgrade, resume unfinished new-format preview or
  confirmed work only if this reader explicitly supports the persisted job
  protocol version (including inventory and ledger semantics). This is not
  the server release number. Never rewrite unknown formats. A compatible
  reader must revalidate unchanged state and all gates on return.
- Require `last_active_at <= now <= last_active_at + 168h` in trusted UTC
  at recovery commit. Exactly seven days qualifies; older work stays
  interrupted and requires a fresh preview. Missing, future or untrusted
  timestamps block recovery. Use the last durable activity as a conservative
  proxy for an abrupt halt, not creation time, file mtime or server boot.
- Initialize activity at start and advance it with committed progress.
  After validation under exclusive ownership, atomically record the successful
  restart (`last_started_at` and `last_active_at`) before admitting work.
  Repeated recoveries use that new anchor. Reads, failed attempts and mere
  process starts never refresh it. No refresh changes the cutoff, original
  scan deadline, READY expiry or approval. Test successive six-day gaps,
  the exact boundary and one tick beyond, including a failed intervening boot.
- Reconcile ledger intent, unlink and settlement against the same physical
  generation. Preserve replacements. Fence cancellation before admitting more
  work. Bound inventory space separately and reserve checkpoint headroom;
  ENOSPC must not advance progress or imply success.
- One background worker performs all recovery, outside readiness. Bound batches,
  release leases between them and back off under foreground demand. Require
  fair admission under sustained traffic with spare capacity.

**Example, not a new deadline:** A confirmed job resumes after six days,
then again six days after that successful recovery, if otherwise eligible.
A boot that only reads the record on day six leaves the job too old on day
twelve. Under RET-1 neither restart resumes confirmed work.

**Before implementation:** Model discovery, approval, settlement and scheduling
together in Lean. Check whether repeated short runs can discover new entries
even when a remount presents the same directory prefix. Deduplication alone
does not establish progress. State the required enumeration, clock and storage
guarantees; revise the design if they cannot be supported. Inventory layout
and batch tuning remain open.

**Before adoption:** Demonstrate repeated process kills before/after each durable
transition, remount reordering, replacement, cancellation and downgrade/re-upgrade
on disposable storage. Compare with uninterrupted results. Block each recovery
stage and exercise health, ingestion and queries before release. Compare boot
and foreground latency and throughput with a no-recovery baseline under load.
`lean tests/RetentionResume.lean` checks an abstract protocol, not the inventory,
scheduler, storage guarantees or latency. Require evidence for those separately
before releasing the behavior and updating the operator instructions.

## Changing a shared promise

Start with a failing user scenario and identify the affected contract here.
For example, if recovery delays a reader, test RST-1 with a blocked worker
before changing retention policy. If the existing promise is right, repair
the behavior and keep the regression. If the promise must change, show the
old and proposed behavior, tradeoff and affected callers to the responsible
maintainers. Record their decision, scope and revision in the review.
Update affected tests, [operator guidance](docs/service-setup.md) and
[contributor guidance](AGENTS.md) together and check the combined experience.
Keep measured results with the reviewed build, not in the agreement.

Review approach: [Converge shared direction](https://github.com/microsoft/amplifier-converge/blob/9c785283c6ef16782ad7847e3ef3ddc8ac7e6462/contracts/shared-direction-contract.md)
and [worked review scenarios](https://github.com/microsoft/amplifier-converge/blob/9c785283c6ef16782ad7847e3ef3ddc8ac7e6462/guides/reviewer-guide.md).