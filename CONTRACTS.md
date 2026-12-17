# Context Intelligence Server contracts

These are the boundaries behind the [product vision](VISION.md). ING-1
and READ-1 cover ingestion and access. RST-1 applies throughout recovery.
RET-1 describes preview recovery and legacy compatibility. RET-2 describes
automatic protocol-4 continuation for new online jobs, without manual storage
qualification or an enablement setting. Runtime identity checks are not a
certification of storage-provider durability.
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
`tests/test_retention_foreground.py` adds blocked read/decode cases and three
alternating no-recovery/active-recovery load pairs. Health, status, authenticated
event admission, queue-to-blob readback and queries must finish before blocked
recovery is released; active scans must make progress during foreground load.
Compare startup, foreground p95/max and throughput against the baseline using
the test's explicit local regression budgets. These are in-process ASGI tests
with disposable storage and graph doubles, not deployment or production SLAs.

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

Operators decide whether to apply. Preview recovery alone never grants deletion
permission. Existing protocol-2/3 jobs retain the behavior described here; new
online jobs use protocol 4 as described in RET-2. Scan strategy is open within
these storage and compatibility limits.

With persistent checkpoints and one checkpoint writer per canonical
blob root, a valid unconfirmed checkpoint resumes the same UUID, cutoff, and
original scan deadline. Recovered `ready` state retains its original expiry.
Neither recovery nor expiry authorizes deletion. All unfinished legacy confirmed
jobs become `interrupted` after restart even under the new default;
their approval is never migrated. A legacy preview is a live
estimate, not an immutable snapshot or
apply manifest; apply still rescans with fresh fingerprint checks.

Existing protocol-3 previews use `current-preview.json` plus the private
`preview-inventory.sqlite3`. The inventory deduplicates logical session/file
names, including partial progress within a large session. A transaction commits
names, counters, scan-window count, EOF and activity together. File keys belong
only to the one active session, without repeating the session name in every row.
At session EOF, durable cleanup state fences discovery while batches of at most
512 file rows are reclaimed. The last cleanup transaction also commits the
completed-session marker; recovery cannot re-enter a partly reclaimed session.
Public progress advances only after commit succeeds. Recovery can
restore inventory progress ahead of the last JSON checkpoint; terminal JSON
decisions and confirmation precedence remain authoritative.

Every process replacement discards both root and session directory offsets,
even on the same mount. Completed sessions are skipped by name; unfinished
sessions re-enumerate and skip committed file names without recounting them.
Progress requires finite work, enumeration eventually reaching **unseen** names,
sufficient productive time before the original 96-hour scan deadline, and a
completed EOF traversal before READY. Arbitrarily many short runs seeing the
same prefix cannot establish discovery or completion.

Recovery requires a supported preview and inventory protocol, matching UUID,
root, cutoff, start and deadline, nonregressing counters, exclusive maintenance
ownership, and valid activity in trusted UTC:
`0 <= last_started_at <= last_active_at <= now <= last_active_at + 168h`.
Exactly seven days qualifies; missing, future or stale activity blocks recovery.
Successful recovery commits both activity anchors before admitting work;
committed discovery/progress advances activity, but reads, failed attempts and
boot alone do not. These anchors never extend the original scan deadline or
15-minute READY expiry; the 96-hour deadline normally expires first. Cancelled,
failed and interrupted previews never revive. An inventory validation or
recovery-commit failure leaves maintenance unavailable; it is not an absent job
or permission to replace the preview.

Only transient `EAGAIN`/`EWOULDBLOCK` or SQLite busy/locked units that have rolled
back may retry (at most three attempts). An uncertain commit is not replayed.
Legacy protocol-2 previews retain their old path without opening or being
upgraded to the inventory: a changed mount can reset partial-session accounting.
The new cumulative guarantee applies to protocol 3, not retroactively to v2.

Preview and cancellation never
replace the previous release's v1 confirmed snapshot in `current-job.json`.
Durable cancellation or confirmation prevents preview resurrection. On recovery,
same-ID confirmed state always takes precedence; a
change to the confirmed file since preview admission also supersedes the
preview. An older server that makes no durable change cannot be detected.
A lone v2 checkpoint from the prerelease is validated before background
recovery moves it out of the legacy slot.

The service writes at most four JSON checkpoint names per root: the committed
preview and staging files are capped at 1 MiB each, and the committed
confirmed and staging files at 64 KiB each. Staging records are never
recovered. Separately, the preview inventory database is capped at 2 GiB
with a rollback-journal safety bound of 2 GiB + 16 MiB and a 16 KiB serialized state
limit. Each inventory transaction requires available space for the current
database size plus 16 MiB for journal/batch/JSON headroom. This is a conservative
preflight, not a reservation against concurrent disk use. Compaction reuses
SQLite pages, not necessarily filesystem bytes: capacity depends on session
count, unfinished-session file count, name lengths and database high-water size,
not just total files ever scanned. A single oversized unfinished session can
still exhaust the cap. Exhaustion fails maintenance without certifying progress
or discarding deduplication state. These bounds exclude the expiry ledger,
filesystem metadata, provider-held snapshots and the rest of the server.
Durability depends on the documented filesystem semantics and a correct clock
across replicas.

**Compatibility:** Preview protocol 3, inventory schema 2 and the public job's
version 1 are distinct from the server release number. Unknown protocols are
not rewritten. A v2-only reader cannot resume a v3 preview. Release 6.13.0 ignores
the separate preview files; reaching `/status` after rollback proves neither
same-job continuation nor safe apply. A supported reader returning after rollback
must revalidate all gates and confirmed-file precedence. Preserve the entire
private metadata directory and SQLite sidecars; never clear them to unblock a job.

**Acceptance:** Run `tests/test_preview_inventory.py` for cumulative short-lived
replacements (including a single large session), reordered enumeration, successive
SIGKILLs, crash cuts around commit/EOF/READY, rollback/retry, capacity/headroom,
activity boundaries, invalid state and v2 compatibility. Retain the subprocess
crash, remount, deadline, and snapshot checks in `tests/test_online_retention.py`
and RST-1's foreground checks. With the previous release commit
present in the checkout's Git history, run
`uv run pytest tests/integration/test_retention_rollback.py`. It starts an
unconfirmed preview on the new build, stops it, and verifies release 6.13.0
reaches `/status` on the same volume without removing or changing the checkpoint.
Check the abstract crash/space and startup model with
`lean tests/RetentionCheckpoint.lean` (Lean 4.8.0, no extra packages). The model
does not prove Python, filesystem behavior, or an end-to-end restart time.

## RET-2 — Automatically resume eligible unfinished jobs

New online jobs automatically use **protocol 4**. No qualification block, operator
attestation, volume label or manual root-identity configuration is required.
The server observes and checks identity during maintenance; a missing check or
mismatch closes pruning, not HTTP startup. Existing v2/v3 previews and legacy
confirmed jobs are not converted.

No second confirmation is required after an eligible restart
of the same durably approved job. Keep RET-1's preview isolation, original scan
deadline, READY expiry, compatibility and separate checkpoint/inventory limits.
Restart is not cancellation. Requiring a whole scan or apply within one
replica lifetime can prevent reclamation indefinitely.

### Scope and affected callers

A replica stops after accepting a start but before the client receives its
response. On the legacy path, an abrupt replacement leaves a confirmed
job interrupted; starting over requires a new preview and confirmation. The
protocol-4 job instead continues compatible authorized work. Deletion can
continue after the operator disconnects, and candidate evidence must survive
until settlement.

API and CLI callers must inspect the original job ID after a
lost response. Repeating a start cannot grant a second approval, extend the
window or create another worker. Operators use acknowledged cancellation,
not a restart, to stop further admissions. Storage writers and maintenance
must coordinate so a replacement cannot be removed between validation and
unlink. A single configured replica is not proof of exclusive ownership.

### Protocol-4 implementation boundary

- **Runtime identity:** On new maintenance admission, observe the root's device,
  inode and positive Linux `STATX_BTIME` and persist them as `storage_identity`.
  Device numbers are local to a mount, not persistent volume IDs. Across a
  restart, a device renumbering alone must not prevent continuation with
  matching root inode, birth time and validated inventory. Within a process,
  mutations still recheck the live mount and exclusive ownership. Each candidate binds
  its birth time and full fingerprint. No ctime-only fallback exists.
  Unavailable generation evidence blocks continuation, not HTTP. These are real
  runtime checks, not a provider-volume identity or a probe of power-loss
  durability. SQLite/FULL, directory synchronization, persistent state, trusted
  UTC and cooperative in-process writers remain operational assumptions.
  Advisory locks do not exclude an uncooperative or older writer.
- **Authority:** `current-preview.json` remains an immutable admission anchor.
  The private `retention-inventory.sqlite3`, schema 4, owns job state, sealed
  membership, approval, cancellation and settlement. `current-job.json` remains
  the legacy file, not a second v4 approval authority. A changed legacy-file hash
  since admission fences v4 recovery. The root-side `.ci-retention-owner.lock`
  adds nonblocking exclusive maintenance ownership to existing root/coordinator
  locks and is held until real work settles. Never unlink either lock.
  Successor admission commits a handoff containing the new anchor and the prior
  terminal decision with the inventory before publishing JSON. Recovery finishes
  only that recorded handoff; a mismatched anchor without it blocks maintenance.
  A validated terminal job grants no further deletion authority. Its historical
  mount must not prevent a fresh preview. Reclaim partial discovery state in
  bounded batches even when cancellation or failure occurred mid-session.
- **Frozen work:** Discovery commits eligible candidates, full fingerprint,
  birth time and accounting together, retaining candidates when temporary names
  compact. READY seals membership and counters. Apply never scans for new members
  or imports legacy expiry intents. It preserves changed generations; missing
  pre-intent candidates are skipped. A tombstone alone neither proves removal
  nor authorizes it. A remaining eligible payload can be reclaimed under a
  fresh sealed preview and approval without reviving a cancelled job.
  Count isolated session or file access errors and continue discovery. Do not
  count transient retries twice or treat root, inventory or commit failures
  as skippable entries.
  The public job stays `version: 1` and exposes `protocol_version: 4`,
  `inventory_generation`, `storage_identity`, approval/activity anchors, `resume_count`
  and `unresolved`; these are not server release versions.
- **Approval/recovery:** Approval binds UUID, generation, cutoff, storage identity
  and approval time in SQLite before acknowledgement or deletion. It must commit
  at `ready_at <= now < expires_ns`; the window is 900 seconds. An exact start
  replay on a confirmed UUID only returns status. Supported, nonterminal jobs
  recover under matching observed root identity and exclusive ownership at
  `last_started_at <= last_active_at <= now <= last_active_at + 168h`.
  Successful recovery commits new activity anchors and increments the confirmed
  job's `resume_count`; committed progress also advances activity. Failed reads
  or attempts do not. READY/scan expiry still applies to unconfirmed work only.
  Missing/stale/future activity interrupts the job, an expired READY becomes `cancelled`,
  and an expired preview scan becomes `failed`. Malformed/incompatible state or
  unavailable generation checks or a changed root generation for unfinished work leave maintenance unavailable,
  not a free slot. Checkpoint/inventory I/O, identity revalidation and continuation
  run in the background, outside HTTP readiness, as required by RST-1.
- **Settlement/cancellation:** Per candidate, persist intent, then the existing
  expiry tombstone, unlink and directory fsync, then settlement and accounting.
  A crash between these commits may leave an absent post-intent file. The
  implementation deliberately marks it `unresolved`, credits no bytes and ends
  the job `interrupted` once remaining work settles. It does not infer a receipt
  even from an expiry record. It therefore cannot promise unconditional
  completion after arbitrary crashes or exactly-once filesystem operations.
  Settled rows are not processed/counted twice. `completed` requires all members
  settled and no unresolved work, but may include changed/skipped candidates;
  callers must inspect the report. Cancel serializes after admitted I/O and
  commits a terminal decision before acknowledgement, reconciling pending
  intents without admitting new unlink work. Uncertain approval, cancellation
  or apply commits close maintenance until restart and revalidation.
- **Resources:** One background maintenance thread uses indexed pages of at most
  32 candidates, a soft 10 ms admission budget and 50 ms yields. A running fsync
  cannot be preempted. RET-1's 2 GiB database cap, 2 GiB + 16 MiB journal safety
  bound, 16 KiB state bound and current-database-size + 16 MiB free-space
  preflight also apply to v4. Candidates survive session compaction; terminal-job
  candidate reclamation occurs in batches of at most 512 before new admission.
  Space limits are not a guarantee that a multi-million-candidate job fits.
- **Rollback:** There is no retention enable/disable setting. Durably cancel
  through a protocol-4 reader before planned rollback. Older binaries must not
  be allowed to prune this root. Returning readers revalidate all gates and legacy-file
  precedence; no window resets. A reader that cannot validate the saved state
  preserves it and blocks maintenance, not startup. See the concrete
  [operator procedure](docs/service-setup.md#protocol-4--automatic-continuation).

### Obligations

- Seal eligible candidates before READY, separately from temporary discovery
  names. Bind each to its physical generation and logical size. Never rebuild
  approved membership by scanning the live tree. Reject incomplete seals and
  unavailable generation checks. Confirming commits approval and started state
  together.
- Persist intent before unlink. Settle each candidate and its accounting once.
  Distinguish proven deletion, changed or skipped, and unresolved outcomes.
  Absence alone after a crash does not establish who deleted a file. Never
  credit uncertain bytes, claim successful completion with unresolved work,
  or equate logical bytes deleted with physical space reclaimed.
- Commit cancellation before acknowledging it. Reconcile in-flight outcomes
  without admitting any further deletion; keep the partial report terminal.
- Commit progress and accounting together for bounded logical units, including
  inventory construction and large single sessions. Never trust directory
  offsets after remount. Retry transient faults without counting partial work
  twice. Preview progress requires finite work and enough productive intervals
  before its original deadline, not an uninterrupted replica. Confirmed deletion
  has no renewed READY or scan deadline, but still needs productive execution.
- Only an explicit authorized start within 15 minutes of READY may commit
  approval. Before acknowledging or deleting, durably bind the job, cutoff,
  observed root identity and inventory generation. Resume only that unfinished
  operation under exclusive ownership, even after READY expires. Never upgrade legacy jobs;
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
twelve. For legacy confirmed work, neither restart resumes deletion.

**Model and its limits:** `tests/RetentionResume.lean` combines discovery, approval,
settlement and scheduling. Its prefix-starvation counterexample shows why durable
deduplication alone cannot guarantee discovery across repeated identical short
prefixes. Progress is conditional on fair discovery of unseen names, fair
processing, finite work, enough productive time and a committed EOF traversal.
The model's physical-generation and approved-deletion transitions do not establish
Python refinement or filesystem guarantees. The runtime implementation is tested
separately; the proofs alone are not implementation or deployment evidence.

**Checks and evidence limits:** `tests/test_retention_resume.py` exercises
actual subprocess exits around seal/approval/intent/unlink/settlement/cancellation,
eight successive settlement-boundary lifetimes, replacement preservation,
observational start replay, inclusive activity boundaries, unavailable-generation
recovery, legacy interruption, ENOSPC and maintenance-only failure gates.
Its blocked-reader and three-pair foreground tests exercise HTTP readiness,
event admission, blob readback and queries alongside recovery and deletion.
These use disposable local storage and graph doubles, not Azure Files
or a production latency/throughput SLA. `tests/integration/test_retention_rollback.py`
also upgrades actual release-6.13.0 persisted confirmation with unchanged config:
legacy work remains interrupted across two new processes, payloads stay unchanged,
and truncated JSON or malformed reports fence pruning without crashing startup.
That fixture is not a full historical-binary v4 downgrade/re-upgrade test. Keep measured
results with the reviewed build; passing budgets do not mean zero performance cost.
Local tests do not establish remount/power-loss durability, final-schema target
scale or actual ACA replacement behavior. Compare boot and foreground
latency/throughput under load when validating a deployment.
`lean tests/RetentionResume.lean` checks an abstract protocol, not the inventory,
scheduler, storage guarantees or latency. None of these evidence limits adds
a manual configuration or qualification gate to the automatic behavior.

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