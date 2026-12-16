# Running as a System Service

How to run `context-intelligence-server` and `Neo4j` as persistent services on
**Linux (systemd)** or **macOS (launchd)**, with full authentication, and
integrated with the Amplifier CLI so sessions are automatically captured.

---

## Manual blob retention — preview first

### Online: keep ingestion available

Manual retention uses the server API. It does not set up an Azure job or run on a
schedule. Check the coordination requirements below before applying.
Platform compatibility is a deployment-owner check, not a
storage qualification exercise to repeat at each run.
The default (`retention_resume` omitted or `null`) is protocol-3 preview recovery
with legacy confirmed-deletion semantics. A **default-off protocol-4 runtime
candidate** is present for review; its separate
[prerequisites and rollback limits](#protocol-4--default-off-review-candidate)
are below. Its presence is not maintainer adoption, release approval, or Azure
Files qualification.

```bash
context-intelligence-server blobs prune --online --older-than 30d
# Confirm the returned ready preview, using its printed UUID:
context-intelligence-server blobs prune --online --job-id JOB_UUID --apply
```

To request a fresh preview and confirm it in one invocation when no job is
current, use `blobs prune --online --older-than 30d --apply`.

Online mode uses only the running server's configured blob root. It needs a
**raw admin credential**, never a data key. Use `ADMIN_API_KEY`, the existing
`AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_ADMIN_API_KEY` environment variable, a raw
`admin_api_key` in supported server settings, or `--admin-key-file /private/token`.
A digest-only `admin_api_key_sha256` config cannot recover the raw bearer token.
The file must be same-owner, regular, not symlinked or hardlinked, mode `0600` or
`0400`, at most 8192 bytes. Do not pass tokens on the command line. This command
does not create an admin credential or change authentication.

Use `--server-url https://server.example.com` for a remote server. The default is
loopback HTTP on the configured server port. Plain HTTP credentials are allowed
only for loopback addresses/`localhost`; remote credentials require HTTPS.
Redirects and ambient HTTP proxies are not used.

1. Save the UUID printed by the preview command and check it with `prune-status`.
   The CLI polls for up to 120 seconds; this does not stop the server scan. While
   it is `previewing`, counts are provisional. Only a `ready` result can be
   confirmed. Preview writes bounded private progress metadata, but does not read or
   delete blob payloads, write the expiry ledger, or touch graph or queue state.
2. On the default path, read the **live estimate**, not an immutable file manifest.
   The server freezes the cutoff and preview start time. Apply rescans that
   cutoff; new, replaced, or changed files after preview are retained using
   `ctime_ns` plus exact device/inode/size/mtime/ctime checks. Qualified protocol-4
   jobs instead seal candidate generations before READY and never rescan on apply.
   Check the returned `preview_kind` and `protocol_version`, not just the server
   release number. Backward clock movement fails maintenance closed.
3. For `--apply`, type exactly **`prune`** at a real terminal. There is no `--yes`.
   Declining cancels the preview and deletes nothing. A ready preview expires
   after 15 minutes. One current job is allowed per canonical root. Cancel an
   active preview by its UUID before starting another.
4. Apply runs in the **server background**. Disconnecting or interrupting the
   client does **not** cancel confirmed work. Use these commands to inspect,
   cancel after the current durable batch, or confirm the same preview after a
   long scan:

   ```bash
   context-intelligence-server blobs prune-status --online JOB_UUID
   context-intelligence-server blobs prune-cancel --online JOB_UUID
   context-intelligence-server blobs prune --online --job-id JOB_UUID --apply
   ```

Repeat `--server-url`/`--admin-key-file` with these commands when needed. Cached
status includes root, cutoff, counts/errors, phase, scan windows, recovery rows,
and at most five sample URIs. States are `previewing`, `ready`, `running`,
`cancelling`, `completed`, `cancelled`, `failed`, and `interrupted`. Counts during
default-path apply describe the rescan and actual deletion; they need not equal
the preview. Protocol-4 apply reports settled deletion, changed, skipped and
unresolved outcomes for its sealed membership, not a rescan.

**After a server restart or replacement (one active instance).** Keep querying
the same UUID. Only one retention-capable server instance should serve this blob
root at a time. Recovery runs in the background and does not gate HTTP startup;
status, preview and apply return `503` while the checkpoint is restoring or
unavailable. A `503` is not a missing job, so do not start another preview on
that basis. After repairing a checkpoint read failure, an admin can request
[one background recovery attempt](azure-deployment.md#recovering-from-a-busy-lock-or-inaccessible-retention-metadata)
without restarting ingestion.

A saved `previewing` job retains its UUID, cutoff and original 96-hour scan
deadline; a saved `ready` job retains its original 15-minute confirmation expiry.
New previews by default use **protocol 3**, with `current-preview.json` and the separate
private `preview-inventory.sqlite3` under `root/.ci-blob-retention/`. The inventory
records session/file names and cumulative observations, not payloads or permission
to delete. It preserves partial progress even within one large session.
Every replacement discards directory offsets, **including on the same mount**,
then skips committed names without counting them again. Counts and scan windows
may be recovered from an inventory commit newer than the JSON checkpoint.
At session EOF, checkpointed cleanup reclaims at most 512 per-file rows per
transaction before admitting another session. A crash during cleanup resumes
cleanup, not discovery; after it finishes only a completed-session marker remains.
READY requires a completed traversal, not merely a repeated count.

Recovery also requires supported formats, matching job/scope, nonregressing
counters, and valid activity anchors in trusted UTC:
`last_started_at <= last_active_at <= now <= last_active_at + 168h`.
Exactly seven days qualifies. Only committed progress or a successful recovery
transaction refreshes activity; a read, failed recovery or boot alone does not.
The original 96-hour deadline and READY expiry still apply and are never renewed
by this seven-day gate. Missing/future activity, corrupt/incompatible state or an
uncertain recovery write leaves pruning unavailable, not an empty job slot.
A durably `failed`, `interrupted` or `cancelled` preview is not automatically
resumed. Keep checking the exact UUID; inspect the recovery diagnostic on `503`.

Existing **protocol-2** previews stay on their legacy path without an inventory
upgrade: same-mount recovery uses their saved cursor, while changed-mount recovery
rebuilds the estimate from completed sessions. Their scan-window counts can reset;
`recovered_sessions` describes carried-forward completed sessions on that path,
not v3 inventory progress.

Recovery needs enough productive time and enumeration that eventually reaches
unseen names before the original deadline. Repeated short lifetimes seeing only
the same directory prefix cannot guarantee completion, even with deduplication.
Concurrent filesystem changes also make counts estimates, not a snapshot.

Graceful shutdown does not add a final preview checkpoint, and in-flight
filesystem work can delay shutdown. A `404` is **not** proof of completion: the
UUID is not current on that server. Verify the endpoint, server version and
persistent state volume before deciding whether a new preview is needed.

On the default/legacy path, a confirmed job reports `completed` (or `cancelled`/`failed`) only after its final
checkpoint has fully succeeded. While that last save is in flight, status stays
`running` with phase `finalizing`, and cancelling during that window does not
change the outcome. If the final save fails, the job reports `failed`. One narrow
case is ambiguous: when the directory fsync that follows the final snapshot
replace fails, the replaced terminal snapshot may still be readable after a
restart or reopen. That is valid because deletion had already finished, but it
reflects an uncertain fsync outcome and is not a durability guarantee.

The admin API uses the existing admin guard: `POST /admin/blobs/prune`
with `{"older_than":"30d"}`, `GET /admin/blobs/prune[/{uuid}]`,
`POST /admin/blobs/prune/{uuid}/start` with `{"confirmation":"prune"}`, and
`POST /admin/blobs/prune/{uuid}/cancel`. HTTP cannot choose roots or cutoffs.
Busy/stale starts return `409`; unknown current ids return `404`.

**Online pruning:** use the server API; ingestion remains available while the
server coordinates maintenance with its blob operations in bounded batches.
Slow filesystem calls or `fsync` can still briefly delay blob writes. Online mode
requires 64-bit Linux and a mounted filesystem that supports directory cookies,
POSIX advisory locks, atomic rename/unlink, directory `fsync`, and SQLite
rollback-journal durability. These are deployment compatibility requirements,
not checks operators need to repeat before each run. Live scans may omit or
revisit entries changed concurrently, so preview counts are estimates rather
than a snapshot guarantee. Reopened directory cookies are not portable to macOS;
use offline pruning there.

Do not run the offline prune command against the blob root while the server is
running. The server holds a shared root lock; offline pruning requires the
exclusive lock and should refuse until the server has stopped.

On the default/legacy path, after confirmation the server saves a confirmed current-job snapshot in the
private expiry directory **before** deletion. That durable confirmation
supersedes the unconfirmed preview; apply checkpoints between batches.
Journal-before-unlink and pinned-directory fsync-before-completion preserve
expiry durability. On restart, an unfinished confirmed snapshot becomes
`interrupted`; this path does **not** automatically resume confirmed deletion.
Request and confirm a new preview to recover eligible pending records. Existing
legacy approvals are never upgraded, even with the protocol-4 opt-in configured.
If the start response is lost, check the original job ID before taking any
further action. A timeout does not establish that approval failed. Do not
resubmit blindly or assume missing files prove bytes reclaimed by this job.
Automatic continuation of eligible, durably approved **new-format** deletions is
implemented only by the default-off
[RET-2 candidate](../CONTRACTS.md#ret-2--automatically-resume-eligible-unfinished-jobs);
preview protocol 3 does not enable it. Shutdown rejects new jobs,
finishes an admitted batch, quiesces drainers, waits for actual filesystem
operations/maintenance-thread exit, and only then releases the lifetime flock.
The state volume must survive a server restart or replacement.
The online API does not schedule itself or restart ingestion. Graph/session and
queue state are never pruned. Nightly scheduling is a separate, explicit opt-in
client command described below.

#### Preview inventory capacity and support

The inventory uses SQLite DELETE rollback journaling with `synchronous=FULL`.
Its database cap is **2 GiB**, its rollback-journal safety bound is **2 GiB + 16 MiB**,
and serialized state is limited to **16 KiB**. Before a transaction it requires
available space for a full current-database-sized journal plus **16 MiB** of
batch/JSON headroom. This free-space check is not a reservation against other
writers. JSON preview/staging files remain capped at 1 MiB each; confirmed
snapshot/staging files remain capped at 64 KiB each. The expiry ledger is separate.

Completed-session compaction lets later sessions reuse database pages; it does
not promise that the database file shrinks or that every multi-million-file tree
fits. Capacity depends on session count, file/name sizes in unfinished sessions,
and SQLite high-water usage. One unusually large unfinished session can still
hit the cap. Disk-full or size-limit failure stops maintenance rather than
discarding names, advancing counters or publishing READY.

Transient inventory faults (`EAGAIN`/`EWOULDBLOCK`, SQLite busy/locked) allow at
most three attempts and retries only after rollback. A commit/fsync outcome that is uncertain
is not replayed automatically. This differs from retrying a read-only `stat`.
For support, retain the exact UUID, server build, last observed state, frozen
cutoff/deadline/expiry and sanitized stage/errno diagnostics. A terminal failure
and a failed startup recovery (`503`) are different outcomes. Restore storage
access/capacity through the responsible operator; the checkpoint-read retry
linked above does not retry a failed decode, inventory rewrite or uncertain commit.
Do not edit JSON, vacuum/repair SQLite in place, or remove private metadata to
force continuation. Preserve a consistent copy of the **whole** metadata directory,
including any SQLite journal, through the approved backup/quiescence procedure;
copying the database alone while it is active is not a recovery point.

#### Preview upgrade and rollback

Preview protocol 3, inventory schema 2 and the public job's `version: 1` are not
server release numbers. The current reader still understands v2 previews but does
not silently migrate them. A v2-only reader cannot resume a v3 preview; an unknown
format must not be rewritten. Release 6.13.0 ignores the separate unconfirmed
preview files. Its ability to start and answer `/status` on the volume is rollback
availability evidence, **not** proof that it understands or resumed the preview.

Keep preview, inventory and confirmed state together during rollback. A durable
confirmation for the same UUID, or a changed confirmed snapshot from an older
server, supersedes a stale preview on re-upgrade. An older server that leaves no
durable change cannot be detected. Returning to a supported reader must pass
all original expiry/deadline, activity, identity and precedence checks; rollback
does not reset any window. Never delete the expiry ledger or inventory to clear
a preview, and never infer deletion approval from a protocol-3 inventory.

#### Protocol 4 — default-off review candidate

This section describes the local implementation, **not permission to enable it
on production**. Keep `retention_resume` absent or `null` unless the responsible
deployment owner has the reviewed build and has independently established the
following prerequisites on disposable equivalent storage:

1. **64-bit Linux and real `STATX_BTIME`.** The libc/kernel/filesystem must supply
   positive birth times for the root and payloads. No ctime-only or inode-only
   fallback exists. Device/inode/birth-time generations must be stable and
   non-reused across the intended replacement/remount lifecycle.
2. **Durability and capacity.** Establish working advisory locks, atomic namespace
   operations, directory `fsync`, SQLite DELETE rollback journaling with
   `synchronous=FULL`, and crash/power-loss recovery. Keep a trusted UTC clock.
   Preserve the canonical root and private metadata on persistent storage.
   Observe the database/journal/headroom limits above. Unlike v3's compacted
   discovery names, v4 retains all candidate records through settlement; a
   three-million-name preview experiment does not qualify the final v4 schema.
3. **Cooperative writers only.** Exactly one retention-capable server may own this
   root, and every online writer must use its in-process canonical-root
   coordinator. Other-process writers, old servers and direct file edits are
   outside this profile even if they take a shared root flock. Keep the namespace
   stable. The new nonblocking exclusive `root/.ci-retention-owner.lock` prevents
   a second qualified maintenance owner; it does not fence arbitrary writers.
   Never unlink it or `root/.ci-blob-retention.lock`.
4. **Pinned identity and evidence.** Retain the build, operator-selected volume
   label, mount configuration, observed root identity and qualification results.
   A label is not a provider-attested volume identity. A remount that changes
   device/inode/birth time blocks pruning. Do not repin values, relabel the volume
   or edit saved state merely to force an old job to resume.

**Azure Files, remount/power-loss durability and actual ACA replacement are not
qualified by the local tests.** `qualified: true` records an external operator
attestation; it neither tests storage nor makes an unsupported mount safe.

The conservative configuration is:

```yaml
retention_resume: null
```

For an independently qualified review environment only, the complete opt-in
mapping has this shape. Replace angle-bracket identity placeholders with the
observed **integers**, not strings; the template is not a runnable configuration:

```yaml
retention_resume:
  storage_profile: linux-statx-qualified-v1
  qualified: true
  volume_id: "<operator-volume-label>"
  root_device: <observed-st_dev>
  root_inode: <observed-st_ino>
  root_birth_ns: <observed-statx-birth-ns>
```

`volume_id` must be nonempty and at most 128 characters; device is nonnegative,
inode and birth time are positive. From the candidate checkout and its installed
environment, this read-only observation prints the three numeric root values
for an **existing** root; it does not create storage or qualify it:

```bash
uv run python - /path/to/existing/disposable/blobs <<'PY'
import os
import sys
from context_intelligence_server.blob_retention import Root
from context_intelligence_server.retention_inventory import birth_ns

with Root(sys.argv[1]) as root:
    st = os.fstat(root.fd)
    print(f"root_device: {st.st_dev}")
    print(f"root_inode: {st.st_ino}")
    print(f"root_birth_ns: {birth_ns(root.fd)}")
PY
```

Do not change a live deployment just to collect these values. Apply reviewed
configuration only through its normal service manager; never launch a second
server. Configuring the candidate affects **new previews**, not existing v2/v3
jobs or legacy approval.

**What changes for a v4 job:**

- `current-preview.json` is an immutable admission anchor. The separate private
  `retention-inventory.sqlite3` (schema 4) owns the job, sealed candidate
  membership, durable approval, cancellation and settlement. Legacy
  `current-job.json` is not updated with v4 approval. The public job remains
  `version: 1`; inspect `protocol_version: 4`, `inventory_generation`,
  `storage_qualification`, `approved_at`, activity anchors, `resume_count` and
  `unresolved`.
- Before admitting a successor, the worker reclaims terminal candidate rows and
  temporary names in batches of at most 512. A temporary `admission` receipt
  commits with the new inventory so recovery can finish publishing the JSON
  anchor without reviving the prior job. If admission reports an uncertain
  checkpoint, restart the service and check status before retrying. A mismatch
  without a valid receipt blocks maintenance; preserve both files for diagnosis.
- The same online CLI/API and explicit `prune` confirmation apply. Approval must
  commit within `ready_at <= now < expires_ns` (900 seconds); the job/cutoff/
  generation/qualification are committed together before acknowledgement or
  deletion. A lost reply must be investigated by querying the original UUID.
  An exact API start replay for that confirmed UUID returns existing status
  without renewing approval/activity or creating a worker; it is not a new apply.
- Recovery resumes only the same compatible nonterminal job under unchanged
  qualification, valid approval and exclusive ownership. The inclusive gate is
  `last_started_at <= last_active_at <= now <= last_active_at + 168h`.
  Successful recovery commits fresh activity anchors and increments the confirmed
  job's `resume_count`; committed progress also advances activity. Reads, failed
  attempts and boot alone do not. There is no restart-count limit or confirmed-job
  age limit. The original 96-hour deadline still bounds preview discovery;
  READY expiry gates initial approval, **not** confirmed continuation.
- Apply uses only sealed generations, never a fresh tree scan or imported legacy
  pending expiry rows. Changed/replaced files remain; missing pre-intent and
  already-tombstoned pending candidates are skipped. Fingerprint plus birth-time
  validation and unlink share the same exclusive coordinator lease.
- Intent, expiry tombstone, unlink/directory fsync, and settlement are separate
  durable steps, **not an atomic filesystem/SQLite transaction**. A missing
  post-intent file is unresolved, receives **zero deletion/byte credit**, and
  leaves the job `interrupted` after other work settles. Even an expiry record
  is not treated as proof of this job's unlink. Do not claim exactly-once
  filesystem deletion, guaranteed completion after arbitrary crashes, or
  physical bytes reclaimed. `completed` means all members settled without
  unresolved outcomes, not that changed/skipped members were deleted.
- Cancellation by UUID waits for admitted I/O, then commits terminal cancellation
  before acknowledgement and reconciles outstanding intents without new unlink
  admissions. A lost/error response is not proof of cancellation. Observe the
  UUID again; a durable terminal job never revives. Restart is **not** cancellation.
- One background maintenance thread admits at most 32 candidates per indexed
  page, stops further admission at a soft 10 ms budget, then yields 50 ms.
  A filesystem call/fsync cannot be preempted. Inventory cap/headroom failures
  stop maintenance without certifying progress. Terminal candidate rows are
  reclaimed in batches of at most 512 before the next preview, not at session
  compaction, and SQLite pages may remain allocated.

**Failure and rollback checks:**

1. Keep the exact UUID, reviewed build, qualification, frozen cutoff/generation,
   approval/activity anchors, last report and sanitized diagnostics. `503` while
   restoring or after an uncertain commit is not a missing job or a new slot.
   Malformed/incompatible approval, unknown protocol/schema, disabled/changed
   qualification, changed root identity or a superseding legacy confirmed file
   blocks pruning without deliberately stopping ingestion. An unavailable expiry
   ledger can still delay affected blob publication as described above.
2. For a planned rollback, pause scheduling/new retention requests, explicitly
   cancel any active job through a supported qualified reader, and observe its
   durable terminal state. Use the normal service manager to quiesce that reader
   and settle actual filesystem work. Preserve both root locks and a consistent
   copy of the **whole** private metadata directory, including SQLite journals;
   do not copy only a live database.
3. Setting `retention_resume: null` is **not cancellation or migration**. The
   current default-off reader preserves an existing v4 anchor and refuses
   pruning, including for terminal v4 history. Cancellation does not remove that
   compatibility fence. An older binary may serve ingestion but must not run
   retention on this root; historical-binary v4 rollback safety is not established.
   `/status` alone proves neither job compatibility nor safe pruning.
4. Re-enabling the **same** supported qualified configuration may automatically
   resume an eligible running job. Revalidate the volume, unchanged approval/
   generation, legacy-file precedence and activity before doing so. Failed
   readers do not extend the seven-day window; stale work becomes `interrupted`.
   Terminal jobs never resume. Unsupported state must remain untouched; no
   JSON edits, database repair/vacuum, metadata removal or identity repinning to
   bypass these checks. There is no automatic conversion to a legacy job.

#### Disposable recovery verification

From a development checkout with its test dependencies installed:

```bash
uv run pytest tests/test_preview_inventory.py tests/test_online_retention.py -q
uv run pytest tests/test_retention_resume.py -q -s
uv run pytest tests/test_retention_foreground.py -q -s
uv run pytest tests/integration/test_retention_rollback.py -q
lean tests/RetentionCheckpoint.lean
lean tests/RetentionResume.lean
```

Protocol-4 tests add actual process exits around seal, approval, intent, unlink,
settlement and cancellation, eight successive settlement-boundary lifetimes,
replacement protection, lost-response replay, activity boundaries, legacy
interruption, disabled-reader re-upgrade, ENOSPC and maintenance-only fault gates.
Their blocked-reader and three-pair load comparisons include active deletion.
An unlink-to-settlement crash is expected to end unresolved, not to claim success.
These are not separately deployed historical-binary compatibility tests.

Protocol-3 inventory tests cover cumulative short-lived and SIGKILL replacements, reordered
enumeration, a large single session, transaction/EOF/READY crash cuts, retry after
rollback, limits/headroom, rolling activity boundaries and v2 compatibility.
Foreground tests block read/decode while health, authenticated ingestion,
queue-to-blob readback and queries finish, then compare three alternating
no-recovery/active-recovery load pairs. Keep p95/max latency and throughput
measurements with the reviewed build; a passing health probe alone is insufficient.
These ASGI tests use disposable local storage and graph doubles, not real Neo4j
throughput, transport, Azure Files qualification or deployment startup. The
rollback test needs its pinned previous-release commit in local Git history.
Lean checks abstract assumptions/transitions, not Python refinement or filesystem
guarantees. Runtime tests are separate evidence, not proof refinement. Before
release/enablement, qualify final-schema candidate scale, remount/power-loss
durability, historical-binary downgrade/re-upgrade and actual replica replacement
on disposable equivalent infrastructure. Passing local foreground budgets does
not mean zero throughput impact or establish a production SLA.

### Nightly online pruning — explicit unattended opt-in

For Azure, use the separate
[Azure scheduled blob retention runbook](azure-deployment.md#azure-scheduled-blob-retention--explicit-opt-in):
its example is 03:00 UTC with an explicit operator-selected `60d` policy, not the
local timer below. The current v1 platform job-provisioning path is unverified,
credential bootstrap is external, and Azure Files must be qualified before
production apply. Neither the API nor the client installs a schedule or refreshes
Entra credentials.

`blobs prune-scheduled` is the **only unattended apply command**. Existing
`blobs prune --apply` still requires a real terminal and exact confirmation;
neither command accepts `--yes`. The scheduled command requires explicit
`--online`, `--older-than`, and `--server-url`; it cannot select a blob root or
adopt a job id. It uses the existing online API and credential resolver, not local
storage access. No server upgrade/restart is needed when that API is installed.

1. **Install a reviewed, pinned client in its own environment.** Replace
   `<reviewed-client-commit-sha>` with the full reviewed commit, not a branch.
   Keep this client separate from the ingestion server's installed environment.

   ```bash
   CLIENT_SHA='<reviewed-client-commit-sha>'
   uv venv "$HOME/.local/share/ci-retention-client"
   uv pip install --python "$HOME/.local/share/ci-retention-client/bin/python" \
     "git+https://github.com/microsoft/amplifier-context-intelligence@${CLIENT_SHA}"
   ```

2. **Check the exact command with `--dry-run`.** Use an **existing** dedicated
   admin file (same-owner, regular, mode `0600`/`0400`), not a data key. The file
   path is safe in argv; the raw credential must never appear there. Substitute
   your server URL and private file path consistently in the command and unit.

   ```bash
   "$HOME/.local/share/ci-retention-client/bin/context-intelligence-server" \
     blobs prune-scheduled --online --older-than 30d \
     --server-url http://127.0.0.1:8100 \
     --admin-key-file "$HOME/.config/context-intelligence/retention-admin.key" \
     --dry-run --max-runtime 3600 --cancel-timeout 120
   ```

   Dry-run creates a preview, records its estimate, then explicitly cancels **its
   own** preview and waits for `cancelled`. It never starts deletion or leaves a
   ready preview intentionally blocking the next night. A pre-existing manual
   preview/job is skipped, never cancelled or replaced.

3. **Create a user oneshot and timer.** Put this in
   `~/.config/systemd/user/ci-blob-prune.service`:

   ```ini
   [Unit]
   Description=Nightly online blob retention client

   [Service]
   Type=oneshot
   ExecStart=%h/.local/share/ci-retention-client/bin/context-intelligence-server blobs prune-scheduled --online --older-than 30d --server-url http://127.0.0.1:8100 --admin-key-file %h/.config/context-intelligence/retention-admin.key --max-runtime 3600 --cancel-timeout 120
   Restart=no
   UMask=0077
   TimeoutStartSec=65min
   TimeoutStopSec=150s
   StandardOutput=journal
   StandardError=journal
   ```

   Put this in `~/.config/systemd/user/ci-blob-prune.timer`:

   ```ini
   [Unit]
   Description=Daily blob retention at 03:00 Pacific

   [Timer]
   OnCalendar=*-*-* 03:00:00 America/Los_Angeles
   Persistent=false
   RandomizedDelaySec=0
   AccuracySec=1min
   Unit=ci-blob-prune.service

   [Install]
   WantedBy=timers.target
   ```

   There are deliberately no ingestion `Wants`/`Requires`, stop/restart hooks,
   credential values, or retry policies. systemd's default stop signal is
   SIGTERM. One service unit cannot overlap itself; the server busy guard also
   prevents overlapping manual or other-client jobs.

4. **Enable only the timer, after a successful dry-run.** Do **not** start/enable
   the service to test setup: that would apply retention immediately.

   ```bash
   systemctl --user daemon-reload
   systemctl --user enable --now ci-blob-prune.timer
   systemctl --user list-timers ci-blob-prune.timer
   journalctl --user -u ci-blob-prune.service -n 10 --no-pager
   ```

   An unattended user timer needs the user's service manager running, usually
   through an already-authorized linger configuration. The timer follows local
   Pacific daylight-saving changes. Missed runs are **not caught up** after
   downtime (`Persistent=false`). Busy skips and failures have no immediate
   automatic retries; the next opportunity is the next scheduled day.

Each invocation emits one sanitized JSON receipt to stdout (also the journal):
outcome, exit code, owned UUID, last validated state, confirmation, frozen cutoff,
counts, cleanup state, fixed error code, and Pacific-offset start/end timestamps.
No credential, root path, sample URI, or remote error body is printed. Exit zero
means clean `completed`, observed `dry_run` cancellation, or `skipped_busy`.
Errors/changed candidates, expired or malformed previews, and failed/interrupted
jobs are nonzero. HTTP 202 alone never means success.

The client creates at most one preview and starts only that UUID, once. A lost
start reply is reconciled against that same UUID, never retried. Work has a
one-hour monotonic budget; timeout, SIGINT, SIGTERM, or monitoring failure requests
explicit cancellation of the owned job and observes for at most another 120
seconds. An already admitted durable batch may finish. `cancelling` is **not**
`cancelled`; `cancel_unconfirmed` is nonzero and retains the owned UUID for
inspection with `prune-status`/`prune-cancel`. Completion observed after a deadline
does not turn the failed scheduled run into success.

Each network connect/read uses the remaining request budget, including all
resolved addresses and trickling HTTP headers/bodies. Python's OS hostname
resolver (`getaddrinfo`) is not bounded by a socket timeout; a stuck resolver can
delay the next deadline check. Prefer the numeric loopback URL above for a local
timer. The service-manager timeouts are the outer process limit; forced
termination still cannot guarantee remote cancellation.

Stopping/disabling the **timer** only prevents future starts. To stop an active
client use `systemctl --user stop ci-blob-prune.service`; it sends SIGTERM so the
client can cancel its owned server job. Stopping the client or timer is not
itself a server-side job cancellation. SIGKILL, host loss, or network loss can
prevent cancellation; use a separate explicit `blobs prune-cancel --online
JOB_UUID` with the same URL/admin credential when needed. Stopping/restarting
ingestion is a separate service-manager action and is never part of this timer.

### Offline: maintenance window required

```bash
context-intelligence-server blobs prune --older-than 30d
# Optional explicit EXISTING blob root:
context-intelligence-server blobs prune --older-than 30d --blob-root /path/to/blobs
```

The default age is `30d`. Positive integer units are `s`, `m`, `h`, `d`, and `w`.
Age means **when the payload was stored**, using filesystem `mtime_ns`, not an
event timestamp or filename. Only files strictly older than one invocation cutoff
are eligible; boundary, rewritten, and future-dated files remain. The cutoff is
printed in `America/Los_Angeles` time. Output includes the canonical root, eligible
file count, allocated/logical bytes, retained/skipped/error counts, and at most
five sample URIs. Allocated bytes are an estimate, not guaranteed freed space.

Preview reads metadata only: no payload bodies, graph connection, lock creation,
ledger creation, or log/manifest writes. It walks the known
`root/session/blobs/key.json` layout without sorting or collecting the full tree.
Without `--blob-root`, normal `AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_*` environment
and YAML settings resolve `blob_path`. An explicitly named missing config fails,
even with `--blob-root`; an absent root fails rather than being created.

**Apply requires a separately authorized maintenance window.**

1. Stop all writers using their service manager. **Old unpatched writers do not
   honor the retention lock and MUST be stopped before apply.** Do not launch
   another ad-hoc server to work around the lock.
2. Run the same command with `--apply`. It acquires a nonblocking exclusive root
   lock **before** a fresh preview and holds it throughout confirmation/deletion.
3. Read the preview, then type **`prune`** at the terminal prompt to confirm.
   Decline, EOF, or noninteractive input deletes nothing. There is no `--yes`.
4. Restart through the service manager after completion. The command never
   stops or restarts services itself.

Upgraded workers hold a shared lock from before startup recovery through final
shutdown. Standalone BlobStore operations also hold a shared lock, including
threaded operations whose awaiting task is cancelled. Aliases of the same root
coordinate through its canonical path. Lock conflicts fail without waiting.
Never unlink `root/.ci-blob-retention.lock`: replacing its inode defeats locking.
Keep the namespace stable; do not rename roots/session directories or edit
metadata while applying. Locks are cooperative, not protection against a hostile
same-user process. This operation requires a local filesystem with working POSIX
flock, atomic rename/unlink, directory fsync, and SQLite durability semantics.

Only confirmed apply initializes the private `root/.ci-blob-retention/` SQLite
expiry ledger. Batches of at most 512 URI/fingerprint records commit with
`synchronous=FULL` and a metadata-directory fsync **before** unlinking.
Device/inode/size/mtime/ctime fingerprints are checked before journaling and again
before unlink. No-follow, descriptor-relative checks skip unsafe payload entries;
unsafe lock/ledger metadata and corrupt ledgers fail loudly. Do not delete the
ledger: it preserves the distinction between **expired** and **never present**.
First initialization atomically publishes a fully synced, validated ledger.
Interrupted private initialization files are ignored, not adopted; an invalid
existing final ledger still fails loudly. Existing ledger reads are read-only
and never migrate it.
If a process crashes during a ledger transaction, SQLite can leave a valid hot
rollback journal. Read-only preview and tombstone lookups fail loudly rather than
repairing it. Interactive apply reports that recovery is needed, waits for
confirmation, then performs SQLite recovery under the exclusive lock before
continuing. Declining leaves both the journal and payloads unchanged.

An interrupted apply can leave a readable physical payload plus a pending expiry
record. A later, confirmed apply can finish deleting it only if the exact
fingerprint still matches **and it is strictly older than the current cutoff**,
so the deletion is included in that apply's fresh preview. A larger age threshold
leaves newer pending payloads untouched. Changed/restored files remain; physical
payloads take precedence when read. Apply reports actual deletions, changes, skips and errors;
errors or changed candidates return nonzero and require inspection, not a claim
that every previewed file was removed. A later rerun uses a new cutoff.

**What stays:** graph/session metadata, graph blob references, queue artifacts,
unknown files, and empty session directories. No whole-session deletion occurs.
An absent expired payload raises `BlobExpiredError`; authenticated HTTP reads
return `410` with `detail: {"code": "blob_expired", "uri": "ci-blob://..."}`.
An absent unrecorded URI remains `404`; authentication is unchanged. Replay keeps
the canonical URI successfully without recreating or refreshing tombstoned
payloads. Physically restored payloads remain readable, but this command supplies
no restore feature. Existing blob readers fail loudly on `410`; retention adds
no capture changes or deployment. Scheduling requires the separate explicit
online-only opt-in above.

---

## Local quickstart — static mode with admin

The fastest path to a **local** server (server v6.0.0): static API-key auth and
the runtime `/admin/*` identity-map API **enabled**. The server is **headless**
(API-only) — there is no browser dashboard; the OpenAPI docs at `/docs` are always
on. Every value below is a **placeholder** — substitute your own. The numbered
sections after this one explain each step in full.

**1. Install uv and the server** (one binary lands in `~/.local/bin`):

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
uv tool install git+https://github.com/microsoft/amplifier-context-intelligence
# Pre-merge / a specific branch instead (note --force to overwrite an existing install):
#   uv tool install --force "git+https://github.com/microsoft/amplifier-context-intelligence@feat/runtime-identity-map"
# A local checkout instead:
#   uv tool install --force /path/to/amplifier-context-intelligence
```

**2. Start Neo4j (Docker)** — APOC + GDS (Graph Data Science, Community edition), both required:

```bash
NEO4J_BOLT_PORT=37687              # bolt driver (standard would be 7687)
NEO4J_HTTP_PORT=37474              # browser UI  (standard would be 7474)
NEO4J_PASSWORD="<your-strong-password>"
DATA_DIR="$HOME/amplifier-context-intelligence-server-data-store"
mkdir -p "${DATA_DIR}/neo4j"

docker run -d \
  --name amplifier-context-intelligence-neo4j \
  --restart unless-stopped \
  --memory 24g --memory-swap 24g \
  -p ${NEO4J_HTTP_PORT}:7474 -p ${NEO4J_BOLT_PORT}:7687 \
  -e NEO4J_AUTH=neo4j/${NEO4J_PASSWORD} \
  -e 'NEO4J_PLUGINS=["apoc","graph-data-science"]' \
  -e 'NEO4J_dbms_security_procedures_unrestricted=apoc.*,gds.*' \
  -e NEO4J_server_memory_heap_initial__size=10g \
  -e NEO4J_server_memory_heap_max__size=10g \
  -e NEO4J_server_memory_pagecache_size=10g \
  -v "${DATA_DIR}/neo4j:/data" \
  neo4j:5.26.22-community
```

> **Memory limits are not optional on a shared host.** Without `--memory` and
> explicit heap/page-cache settings, Neo4j sizes itself from **host** RAM — on a
> 121 GB machine it grew to **22 GB** and helped OOM the server. Keep
> `--memory` ≥ heap + page cache + ~3–4 GB headroom, and scale all three to your
> box (the `24g/10g/10g` split above suits a host with ≥ 32 GB RAM). The double
> underscore in `heap_max__size` is required — misspell it and the setting is
> silently ignored. Rationale, verification commands, and the matching systemd
> guards: [operational-hardening.md](operational-hardening.md).

> **GDS (Graph Data Science):** the startup plugin-installer resolves the GDS
> Community build matching this Neo4j release from the official compatibility
> matrix (2.13.x for 5.26.x) —
> https://neo4j.com/docs/graph-data-science/current/installation/supported-neo4j-versions/
> This requires network egress at container start. Set only
> `NEO4J_dbms_security_procedures_unrestricted=apoc.*,gds.*` (no `allowlist`, which
> would block built-in `db.*`/`dbms.*` procedures). Verify after start with
> `docker exec amplifier-context-intelligence-neo4j cypher-shell -u neo4j -p "$NEO4J_PASSWORD" "RETURN gds.version();"`.
> See [local-development.md](local-development.md) §1 for the local-dev variant.

**3. Make two DISTINCT tokens** — one for data capture, one for admin:

```bash
# Data token: clients/the hook send this RAW; the config stores only its digest.
DATA_TOKEN=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
DATA_DIGEST=$(python3 -c "import hashlib,sys; print(hashlib.sha256(sys.argv[1].encode()).hexdigest())" "$DATA_TOKEN")

# Admin token: the RAW value goes in admin_api_key and is the bearer for /admin/*.
# Keep it DISTINCT from the data token (see the created_by note in step 4).
ADMIN_TOKEN=$(openssl rand -hex 32)

echo "DATA  token (use in the hook / clients): $DATA_TOKEN"
echo "DATA  digest (goes into api_keys):       $DATA_DIGEST"
echo "ADMIN token (bearer for /admin/* calls): $ADMIN_TOKEN"
```

**4. Write `server-config.yaml`** — static mode, admin on, **local
writable** store paths. Create the dirs, then drop in the file:

```bash
mkdir -p "${DATA_DIR}/identity" "${DATA_DIR}/blobs" "${DATA_DIR}/logs" "${DATA_DIR}/queues"
mkdir -p ~/.config/context-intelligence
```

```yaml
# ~/.config/context-intelligence/server-config.yaml  —  LOCAL STATIC MODE

# --- Auth: static keystore (static is the default; shown for clarity) ---
auth_mode: static
api_keys:
  "<DATA_DIGEST>":          # sha256(DATA_TOKEN) from step 3 — the DIGEST, not the raw token
    id: owner               # the contributor id; surfaces as created_by on graph nodes

# --- Admin API (runtime identity-map management) ---
# A request bearing this RAW token may call /admin/*. Without it, /admin/* → 503.
# IMPORTANT: keep this DISTINCT from any data token in api_keys (see note below).
admin_api_key: "<ADMIN_TOKEN>"

# The server is headless (API-only). OpenAPI docs at http://localhost:8000/docs
# are always on and auth-exempt.

# --- Identity-map store files (LOCAL writable dir — default /data/... is not writable on a normal box) ---
api_keys_store_path: "/home/you/amplifier-context-intelligence-server-data-store/identity/api-keys.json"
entra_identities_store_path: "/home/you/amplifier-context-intelligence-server-data-store/identity/entra-identities.json"

# --- Neo4j (use bolt:// for Community Edition) ---
neo4j_url: "bolt://localhost:37687"          # NEO4J_BOLT_PORT from step 2
neo4j_browser_url: "http://localhost:37474"  # NEO4J_HTTP_PORT from step 2 (clickable link in the UI)
neo4j_user: neo4j
neo4j_password: "<your-strong-password>"

# --- Server bind + storage ---
server_host: 0.0.0.0
server_port: 8000
blob_path:   "/home/you/amplifier-context-intelligence-server-data-store/blobs"
log_path:    "/home/you/amplifier-context-intelligence-server-data-store/logs/server.jsonl"
queues_path: "/home/you/amplifier-context-intelligence-server-data-store/queues"
```

> **`created_by="admin"` caveat — why two tokens.** The admin key is recognised
> by the middleware **before** the data-identity resolver, so any request bearing
> the admin token is attributed `created_by="admin"`. If you reuse one token for
> both capture and `/admin/*`, your captured sessions are stamped `admin` instead
> of your real contributor id. **Use a distinct `admin_api_key` vs your data
> `api_keys`** to preserve per-user attribution.

**5. Run it** — directly for a quick check (or install it as a service via §5/§6):

```bash
AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_CONFIG_FILE=$HOME/.config/context-intelligence/server-config.yaml \
  context-intelligence-server
```

**6. Verify**:

```bash
curl -sS http://localhost:8000/status | jq '.auth'
# → {"mode":"static","admin_api_enabled":true}
curl -sS http://localhost:8000/version
# → {"version":"6.0.0"}
curl -s -o /dev/null -w "%{http_code}\n" -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" -d '{}'
# → 401   (auth is enforced)
```

Explore the API interactively at `http://localhost:8000/docs` (Swagger UI, always
on and unauthenticated); data endpoints still require the **DATA token** as
`Authorization: Bearer <token>`.

**7. Use the admin API** (static — the bearer is the **ADMIN token**):

```bash
# List current key entries (hash + contributor id; never raw keys):
curl -sS http://localhost:8000/admin/keys -H "Authorization: Bearer $ADMIN_TOKEN"

# Onboard a peer at runtime (register the HASH of their key, never the raw key):
PEER_HASH=$(printf '%s' "<peer-raw-key>" | sha256sum | cut -d' ' -f1)
curl -sS -X PUT "http://localhost:8000/admin/keys/$PEER_HASH" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"id": "<contributor>"}'
```

Full onboarding/offboarding runbook and status-code matrix:
[identity-management.md](identity-management.md).

---

## 1. Prerequisites

### Install uv

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Ensure `~/.local/bin` is in your `PATH`:

```bash
export PATH="$HOME/.local/bin:$PATH"   # add to ~/.bashrc or ~/.zshrc
```

### Neo4j

The server needs **Neo4j 5.x** reachable over **Bolt**, with the **APOC**
procedures available (and **GDS** for graph-analytics features). Install and run
it locally per [local-development.md](local-development.md) §1. This service guide
does not require Docker for Neo4j.

---

## 2. Start Neo4j

Install and start **Neo4j 5.x** locally with **APOC** (and **GDS** if you use
graph-analytics features), following [local-development.md](local-development.md)
§1 (Neo4j Desktop, or a package/tarball install with the plugin JARs).
Authentication is **always required** — the server refuses to connect to an
unauthenticated Neo4j instance, so set an initial password:

```bash
# Adjust these three values before running
NEO4J_HTTP_PORT=37474      # browser UI  (standard would be 7474)
NEO4J_BOLT_PORT=37687      # bolt driver (standard would be 7687)
NEO4J_PASSWORD="<your-strong-password>"

DATA_DIR="$HOME/amplifier-context-intelligence-server-data-store"
mkdir -p "${DATA_DIR}/neo4j"

docker run -d \
  --name amplifier-context-intelligence-neo4j \
  --restart unless-stopped \
  -p ${NEO4J_HTTP_PORT}:7474 \
  -p ${NEO4J_BOLT_PORT}:7687 \
  -e NEO4J_AUTH=neo4j/${NEO4J_PASSWORD} \
  -e 'NEO4J_PLUGINS=["apoc","graph-data-science"]' \
  -e 'NEO4J_dbms_security_procedures_unrestricted=apoc.*,gds.*' \
  -v "${DATA_DIR}/neo4j:/data" \
  neo4j:5.26.22-community
```

> **APOC + GDS plugins:** `-e 'NEO4J_PLUGINS=["apoc","graph-data-science"]'`
> enables both. Neo4j 5.x auto-installs the bundled `apoc-core` jar at startup
> (from `/var/lib/neo4j/labs` into `/var/lib/neo4j/plugins`) with no network
> fetch required — it re-installs on every container start. GDS is NOT bundled in
> the image, so the installer resolves and downloads the Community build matching
> this Neo4j release from the official compatibility matrix (2.13.x for 5.26.x) —
> this DOES require network egress at container start. Set only
> `NEO4J_dbms_security_procedures_unrestricted=apoc.*,gds.*` (do NOT set an
> `allowlist` of `apoc.*,gds.*` — it would block the built-in `db.*`/`dbms.*`
> procedures). Verify with
> `docker exec amplifier-context-intelligence-neo4j cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" "RETURN apoc.version();"`
> and `"RETURN gds.version();"`. See
> [local-development.md](local-development.md) §1 for the local-dev variant.
> Hosted AuraDB has APOC Core preinstalled.
>
> **Air-gapped hosts:** `NEO4J_PLUGINS=["apoc","graph-data-science"]` needs
> internet egress at startup for the GDS half (APOC alone works offline — it's
> bundled in the image at `/var/lib/neo4j/labs/`). For a host with no egress,
> build your own Neo4j image with the matching GDS jar baked into
> `/var/lib/neo4j/plugins/` at build time (the build step needs network; the
> resulting container runs egress-free), or serve the jar from an internal
> mirror. On a fully disconnected host, pre-load the base image too:
> `docker save neo4j:5.26.22-community -o neo4j.tar` on a connected machine, then
> `docker load -i neo4j.tar` on the air-gapped host.

**Wait for Neo4j to be ready** (usually 15–30 seconds), then verify APOC:

```bash
cypher-shell -u neo4j -p '<your-strong-password>' "RETURN apoc.version();"
```

> **Important:** use `bolt://` (not `neo4j://`) for the server connection URL.
> The routing protocol (`neo4j://`) fails on Community Edition single-node installs.
> Set `neo4j_url` to `bolt://localhost:<NEO4J_BOLT_PORT>` in your config.
>
> Neo4j exposes **two ports**: the bolt driver port used for all data operations,
> and the HTTP browser UI port used only for the Neo4j Browser web interface. Both
> must be configured separately — `neo4j_url` for the driver connection,
> `neo4j_browser_url` for the Neo4j Browser link surfaced in the `/status`
> response. Both are displayed verbatim from the config, so if Neo4j is on a
> remote machine, use that machine's hostname in both values.

---

## 3. Install the Server

```bash
uv tool install git+https://github.com/microsoft/amplifier-context-intelligence
```

One binary is placed at `~/.local/bin`:

| Binary | Purpose |
|--------|---------|
| `context-intelligence-server` | Runs the FastAPI server |

**Upgrade later:**

```bash
uv tool upgrade context-intelligence-server
```

---

## 4. Configuration

There is **no `init` subcommand.** Write `server-config.yaml` by hand from the
annotated template, then add authentication.

```bash
mkdir -p ~/.config/context-intelligence
curl -o ~/.config/context-intelligence/server-config.yaml \
  https://raw.githubusercontent.com/microsoft/amplifier-context-intelligence/main/server-config.example.yaml
```

Edit the file and set values for your machine — at minimum `neo4j_url` (use the
`bolt://` scheme and your `NEO4J_BOLT_PORT` from Step 2), `neo4j_browser_url`
(your `NEO4J_HTTP_PORT`, surfaced in the `/status` response), and
`neo4j_password`. Configuration keys are grouped into three categories below.

### Authentication

Set up an API token so the server requires `Authorization: Bearer <token>`.
Generate a token, derive its SHA-256 digest, and add an `api_keys` entry (the
file stores the **digest**; clients send the **raw token**):

```bash
TOKEN=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
DIGEST=$(python3 -c "import hashlib,sys; print(hashlib.sha256(sys.argv[1].encode()).hexdigest())" "$TOKEN")
printf 'api_keys:\n  "%s":\n    id: owner\n' "$DIGEST" >> ~/.config/context-intelligence/server-config.yaml
echo "API token (use in Step 7): $TOKEN"
```

**Copy the API token** — you need it in Step 7 (Amplifier settings), and it is not
recoverable from the config file afterward. The legacy single-key mode
(`api_key: "<secret>"`) also still works. Full guide — adding/revoking/rotating
peers, the empty-`{}` hard-error rule, and the raw-token-vs-digest guardrail — in
[managing-api-keys.md](managing-api-keys.md).

> Prefer a one-shot bootstrap? `python scripts/prime-local-config.py` generates the
> `api_keys` keystore and prints the token once, then writes a ready-to-use
> `server-config.yaml` — see [local-development.md](local-development.md) §2.

> **Microsoft Entra JWT auth.** Instead of pre-shared keys, the server also supports
> `auth_mode=entra`, where clients authenticate with Azure AD bearer tokens and the
> server maps each token's `oid` to a contributor. Set `auth_mode`, `azure_client_id`,
> `azure_tenant_id`, and `entra_identities` (see the table below). Full guide:
> [entra-auth-setup.md](entra-auth-setup.md).

> **Runtime identity-map management (no restart).** Adding or removing a key/identity
> by editing config requires a restart. To onboard/offboard at runtime, enable the
> admin API — set `admin_api_key` (static mode) or the `IdentityAdmin` App Role
> (entra mode) — and use the `/admin/*` endpoints. Full runbook:
> [identity-management.md](identity-management.md).

---

### Admin API and identity-map stores (the local-static essentials)

These cover the three things a local static-mode run usually needs turned on or
pointed somewhere writable. All are plain `server-config.yaml` keys (or the
matching `AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_*` env var; env wins).

| Key | Example | Purpose |
|-----|---------|---------|
| `admin_api_key` | *(a raw admin token)* | **Enables the `/admin/*` runtime identity-map API in static mode.** A request whose bearer token equals this value is recognised as admin — the middleware checks it **before** the data keystore. Unset/empty → every `/admin/*` call returns **503**; a valid *data* key gets **403**. The admin key cannot be deleted or shadowed via the API (**409**). **Use a token DISTINCT from your data keys** (see caveat). Env: `…_ADMIN_API_KEY`. |
| `api_keys_store_path` | *(local writable path)* | Durable JSON file backing the static `sha256(key) → contributor` map that `/admin/keys` edits. **The default `/data/identity/api-keys.json` is not writable on a normal box — point it at your data store** (e.g. `…/identity/api-keys.json`). It is **seeded from `api_keys` on first boot**, then this file is the source of truth for runtime edits. |
| `entra_identities_store_path` | *(local writable path)* | The entra equivalent (`oid → contributor`), used only in `auth_mode=entra`. Same default-not-writable caveat; set it to a writable path even in static mode if you want a clean layout. |

> **`created_by="admin"` caveat — use two distinct tokens.** The admin key is
> recognised by the middleware **before** the data-identity resolver, so any
> request bearing the admin token is attributed `created_by="admin"`. The
> session-capture hook uses a *data* token; if you reuse that same token as the
> admin key, your captured sessions are stamped `admin` instead of your real
> contributor id. **Keep `admin_api_key` distinct from your data `api_keys`** to
> preserve per-user attribution.

Runtime onboarding/offboarding via `/admin/keys` (static) or `/admin/identities`
(entra), the full status-code matrix (401/403/409/422/503), and how the live map
stays fresh without a restart: [identity-management.md](identity-management.md).

---

### Server settings

| Key | Example | Purpose |
|-----|---------|---------|
| `server_host` | `0.0.0.0` | Bind address. `0.0.0.0` = all interfaces; `127.0.0.1` = localhost only |
| `server_port` | `8000` | Listen port |
| `log_level` | `INFO` | Verbosity (`DEBUG` / `INFO` / `WARNING` / `ERROR`) |
| `api_key` | *(your secret)* | Legacy single bearer token (folds to contributor id `owner`). All endpoints except `/status` and static routes require `Authorization: Bearer <value>`. The server verifies it as `sha256(token)`. |
| `api_keys` | *(map)* | Per-contributor keystore: `sha256_hex(token) -> {id: <contributor>}`. The file holds digests; clients send raw tokens. `api_keys: {}` is a hard startup error (omit/`null` to disable auth). See [managing-api-keys.md](managing-api-keys.md). |

### Neo4j settings

| Key | Example | Purpose |
|-----|---------|---------|
| `neo4j_url` | `bolt://localhost:37687` | Bolt/driver URL for all graph operations. Use `bolt://` scheme. Port must match `NEO4J_BOLT_PORT` from Step 2. **Surfaced verbatim in the `/status` response** — use the address reachable by the server process, which may differ from what your browser can reach. |
| `neo4j_browser_url` | `http://localhost:37474` | Neo4j Browser HTTP UI URL. Port must match `NEO4J_HTTP_PORT` from Step 2. **Surfaced verbatim in the `/status` response** (`neo4j_browser_url`). Use the address reachable from your browser — if Neo4j is on a remote machine this will be that machine's hostname or IP, not `localhost`. Never used for driver connections. |
| `neo4j_user` | `neo4j` | Auth username (legacy single-credential form). |
| `neo4j_password` | *(your password)* | Auth password. Always required — the server refuses an unauthenticated Neo4j. Must match the password you set on Neo4j (e.g. via `neo4j-admin dbms set-initial-password`). |

> **Optional — separate read/write credentials or URLs (two-client split).** The
> four flat keys above are the legacy single-credential form and keep working
> unchanged. The `/cypher` endpoint reads run through an internal
> **read** client; ingest and schema changes run through an **admin/write**
> client. To give them separate credentials (and optionally separate URLs, e.g.
> a read replica), replace the flat keys with a structured `neo4j:` block:
>
> ```yaml
> neo4j:
>   admin:
>     url: bolt://localhost:7687
>     username: neo4j
>     password: "<write-password>"
>     access_mode: WRITE        # MUST be WRITE
>   cypher_query:
>     url: bolt://localhost:7687   # or a read replica URL
>     username: reader
>     password: "<read-password>"
>     access_mode: READ         # MUST be READ — default is WRITE, so this is required
> ```
>
> When the `neo4j:` block is present both sub-clients are required, and
> `access_mode` is validated at startup (`admin` MUST be `WRITE`,
> `cypher_query` MUST be `READ`) — a wrong or missing `access_mode` is a hard
> boot failure. Full migration guide and the Community-vs-Enterprise enforcement
> caveat: [auth-troubleshooting-and-upgrades.md](auth-troubleshooting-and-upgrades.md) § "Neo4j two-client split".

### Storage settings

| Key | Example | Purpose |
|-----|---------|---------|
| `blob_path` | `~/amplifier-context-intelligence-server-data-store/blobs` | Event payload storage (binary blobs from tool outputs) |
| `log_path` | `~/amplifier-context-intelligence-server-data-store/logs/server.jsonl` | Structured JSONL server log |
| `queues_path` | `~/amplifier-context-intelligence-server-data-store/queues` | Durable per-session ingest queues (`.log`/`.offset`/`.dead.jsonl`) |

### Create storage directories

```bash
DATA_DIR="$HOME/amplifier-context-intelligence-server-data-store"
mkdir -p "${DATA_DIR}/blobs" "${DATA_DIR}/logs" "${DATA_DIR}/queues"
```

---

## 5. Linux — systemd User Service

> ⚠️ **Single-instance invariant — run the server ONLY via this service.**
> Exactly **one** `context-intelligence-server` process may serve a given
> `(server_port, neo4j_url)` at a time. Once it is installed as a service, start,
> stop, and restart it **only** through `systemctl` (or launchd on macOS). Do
> **not** also launch it by hand — `uv run uvicorn …`, `python -m uvicorn …`, or a
> binary from a stray venv (`/opt/…`, a leftover `.venv`). The `--reload` dev
> command in the README is for throwaway local boxes only.
>
> **Why it matters:** extra copies silently bind-race the same port and share the
> same Neo4j + queue store. The kernel gives the socket to one; the rest keep
> running as **orphans on possibly-older code**, still draining events into the
> same graph. Real incidents this caused: an old orphan re-stamping
> `created_by="admin"` *after* an auth fix was deployed (corrupting attribution),
> and the event hook getting spurious **HTTP 401** floods from an orphan with a
> stale keystore. When behavior contradicts the code you just deployed, the
> question is **"which running copy answered this?"** — `ss` (who holds the
> socket) beats `ps` (who's merely alive).
>
> **Restart safely and verify a single listener:**
> ```bash
> sudo systemctl restart context-intelligence-server.service   # or: systemctl --user restart …
> ss -ltnp | grep ':8000'          # expect ONE pid (+ its worker), nothing else
> ps -eo pid,args | grep 'context_intelligence_server.main:asgi_app' | grep -v grep   # expect NONE outside the service
> # kill -TERM <pid> any orphan found, then re-check; SIGKILL only if it lingers
> curl -s -o /dev/null -w '%{http_code}\n' -X POST http://localhost:8000/events -d '{}'   # → 401 = up + auth enforced
> ```
> If orphans exist, fix whatever launched them (a manual `uv run`, an old deploy
> script, a duplicate unit) so this service is the **only** entry point.

### Create the unit file

```bash
mkdir -p ~/.config/systemd/user
cat > ~/.config/systemd/user/context-intelligence-server.service << 'EOF'
[Unit]
Description=Context Intelligence Server
After=network.target
# Crash-loop guard: refuse to start again after more than 5 starts within
# 10 minutes, instead of restarting forever. These two directives belong in
# [Unit], NOT [Service] -- systemd silently ignores them in the wrong section
# (they are documented in systemd.unit(5)). See docs/operational-hardening.md §3.
StartLimitIntervalSec=600
StartLimitBurst=5

[Service]
Type=simple
ExecStart=%h/.local/bin/context-intelligence-server
Environment=AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_CONFIG_FILE=%h/.config/context-intelligence/server-config.yaml
Restart=on-failure
RestartSec=5s
# Memory ceiling: MemoryHigh throttles/reclaims, MemoryMax is the hard wall.
# Without these the unit runs at MemoryMax=infinity and a crash-recovery boot
# over a large queue spool can OOM the whole host. Size to your machine --
# these values suit a host with >= 32 GB RAM. See docs/operational-hardening.md §3.
MemoryHigh=20G
MemoryMax=24G
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=default.target
EOF
```

`%h` is systemd's specifier for the user home directory — no hardcoded paths.

> **Verify the guards actually took.** `systemd-analyze verify` only *warns*
> about a misplaced directive (it exits 0 either way), and `MemoryMax` on a
> `--user` unit is enforced only if the memory controller is delegated to your
> user slice:
> ```bash
> systemd-analyze verify --user ~/.config/systemd/user/context-intelligence-server.service
> #   silence = good; "Unknown key name 'StartLimitIntervalSec' in section 'Service'" = misplaced
> cat /sys/fs/cgroup/user.slice/user-$(id -u).slice/cgroup.controllers   # must include: memory
> systemctl --user show context-intelligence-server -p MemoryHigh -p MemoryMax
> #   → MemoryHigh=21474836480 / MemoryMax=25769803776  (NOT "infinity")
> ```
> Full rationale, the incident that motivated these guards, and the Neo4j-side
> limits: [operational-hardening.md](operational-hardening.md).

### Enable and start

```bash
systemctl --user daemon-reload
systemctl --user enable context-intelligence-server
systemctl --user start context-intelligence-server
```

### Auto-start on boot

```bash
loginctl enable-linger $USER
```

### Check status and logs

```bash
systemctl --user status context-intelligence-server
journalctl --user -u context-intelligence-server -f
```

---

## 6. macOS — launchd User Agent

The repository ships a plist template at
`service/macos/com.context-intelligence.server.plist.template`. Expand it
with `sed` (launchd does not expand `~` in paths):

```bash
mkdir -p ~/Library/LaunchAgents
sed "s|HOME_DIR|$HOME|g" \
  /path/to/repo/service/macos/com.context-intelligence.server.plist.template \
  > ~/Library/LaunchAgents/com.context-intelligence.server.plist

launchctl load ~/Library/LaunchAgents/com.context-intelligence.server.plist
```

```bash
# Check status
launchctl list | grep context-intelligence

# Stop
launchctl unload ~/Library/LaunchAgents/com.context-intelligence.server.plist

# Logs
tail -f ~/.local/share/context-intelligence/logs/server.stdout.log
tail -f ~/.local/share/context-intelligence/logs/server.stderr.log
```

---

## 7. Install the Amplifier Bundle and Configure settings.yaml

The `amplifier-bundle-context-intelligence` bundle hooks into the Amplifier
CLI and forwards all session events to the server in real time.

### Add the bundle

Add it to the `app` list in `~/.amplifier/settings.yaml`:

```yaml
bundle:
  app:
    - git+https://github.com/microsoft/amplifier-bundle-context-intelligence@main
```

Or use the CLI:

```bash
amplifier bundle add git+https://github.com/microsoft/amplifier-bundle-context-intelligence@main
```

### Configure the hook

Add the server URL and the API token (the raw token you saved in Step 4) to
`~/.amplifier/settings.yaml`:

```yaml
overrides:
  hook-context-intelligence:
    config:
      context_intelligence_server_url: "http://localhost:8000"
      context_intelligence_api_key: "<api-key-from-step-4>"
```

### What the config keys do

| Key | What it does |
|-----|-------------|
| `context_intelligence_server_url` | URL of the running server. The hook POSTs all session events here. |
| `context_intelligence_api_key` | Raw bearer token. The server verifies it as `sha256(token)` against its keystore (a legacy `api_key`, or an `api_keys` entry). If this token is missing or wrong, the hook logs a warning once and disables HTTP dispatch for the session. |

### Complete `~/.amplifier/settings.yaml` example

```yaml
bundle:
  active: <your-active-bundle>
  app:
    - git+https://github.com/microsoft/amplifier-bundle-context-intelligence@main
    # ... other bundles ...

overrides:
  hook-context-intelligence:
    config:
      context_intelligence_server_url: "http://localhost:8000"
      context_intelligence_api_key: "<api-key-from-step-4>"
```

---

## 8. Verification

```bash
# Health check (always unauthenticated)
curl http://localhost:8000/status
# → {"status":"ok","neo4j_connected":true,"neo4j_query_connected":true,"neo4j_url":"bolt://localhost:37687","neo4j_browser_url":"http://localhost:37474",...}
#
# Both neo4j_url and neo4j_browser_url are read verbatim from server-config.yaml.
# If Neo4j is on a remote host the response will show those remote addresses.

# Confirm auth is enforced — must return 401
curl -s -o /dev/null -w "%{http_code}" \
  -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" -d '{}'
# → 401
```

If `neo4j_connected` is `false`, check:
1. Neo4j is running (e.g. `neo4j status`, or check Neo4j Desktop)
2. Bolt port in `server-config.yaml` matches the port Neo4j listens on (and the URL uses the `bolt://` scheme)
3. Neo4j password in config matches the password you set on Neo4j

**API docs:** the server is headless (no browser dashboard). Explore the API
interactively at `http://localhost:8000/docs` (Swagger UI) — always on and
unauthenticated. The raw spec is at `http://localhost:8000/openapi.json`. Data
endpoints still require the API token from Step 4 as `Authorization: Bearer`.

---

## 9. Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `command not found: context-intelligence-server` | `~/.local/bin` not in `PATH` | Add `export PATH="$HOME/.local/bin:$PATH"` to your shell profile |
| `neo4j_connected: false` | Bolt port mismatch or wrong scheme | Set `neo4j_url` to `bolt://localhost:<NEO4J_BOLT_PORT>` in config — must use `bolt://` not `neo4j://` |
| `neo4j_connected: false` (connection refused) | Neo4j not running | Check with `neo4j status` (or Neo4j Desktop); start it with `neo4j start` |
| `neo4j_query_connected: false` | The read/cypher_query driver is not connected (ingest via the admin driver may still work) | Check the cypher_query URL/credentials and, if using a cluster/read-replica, its reachability |
| `neo4j_browser_url` in `/status` points at the wrong host/port | `neo4j_browser_url` misconfigured | Update `neo4j_browser_url` in `server-config.yaml` to the address reachable from your browser — if Neo4j is remote, use the remote hostname, not `localhost` |
| Service starts then immediately stops | Config file missing or bad path | `journalctl --user -u context-intelligence-server` to see the error |
| `Permission denied` on blob/log path | Directories don't exist | `mkdir -p` the paths listed in your config |
| Port 8000 already in use | Conflict with another process | Change `server_port` in config and update the systemd unit |
| Linux: service doesn't start on boot | Lingering not enabled | `loginctl enable-linger $USER` |
| macOS: plist loaded but service not running | launchd silently failed | Check `server.stderr.log` for startup errors |
| Events stop dispatching, circuit breaker tripped | `context_intelligence_api_key` missing from `~/.amplifier/settings.yaml` | Add `context_intelligence_api_key: "<key>"` under `overrides.hook-context-intelligence.config` |
| Data attributed to the wrong `created_by`, client gets **HTTP 401** floods, or behavior contradicts the deployed code | **Multiple server instances** running at once (an orphan from a manual `uv run`/old deploy racing the service on the same port + Neo4j — see the single-instance invariant at the top of §5) | `ss -ltnp \| grep ':8000'` and `ps -eo pid,args \| grep asgi_app \| grep -v grep`; `kill -TERM` every process **not** owned by the service manager, then `sudo systemctl restart context-intelligence-server.service` and re-verify a single listener. Fix whatever launched the extra copies so the service is the only entry point. |
| **Graph silently stops updating** while clients still get `202` from `POST /events` | The drainer is not draining — usually the server is crash-looping (OOM) or Neo4j is unreachable. `202` only means the event was durably appended, never that it reached the graph. | `curl -s http://localhost:8000/status` and check `metrics.in_queue_total` (climbing?), `metrics.degraded`, `orphaned_sessions`, and each session's `last_successful_flush`; then `du -sh <queues_path>` and `systemctl --user show context-intelligence-server -p NRestarts -p Result`. Full symptom/command table: [operational-hardening.md](operational-hardening.md) §6 |
| Service restarts every few minutes forever, serving nothing; host memory pressure | **Unbounded crash loop.** `Restart=on-failure` with no start limit + `MemoryMax=infinity` + a large queue spool: crash recovery OOMs mid-startup and restarts before it can ever finish. A real incident burned 9.5 CPU-hours over two days this way. | Add `StartLimitIntervalSec`/`StartLimitBurst` (in `[Unit]`) and `MemoryHigh`/`MemoryMax` (in `[Service]`) — see §5 — cap Neo4j's memory, and archive the oversized spool out of the boot path. Full procedure: [operational-hardening.md](operational-hardening.md) |
| Neo4j process grows to many GB / crowds out the server | No container memory limit and no explicit heap — Neo4j auto-sizes from **host** RAM | `docker update --memory 24g --memory-swap 24g amplifier-context-intelligence-neo4j && docker restart amplifier-context-intelligence-neo4j` (the JVM only re-sizes at startup), then set explicit heap/page-cache env vars — see Step 2 and [operational-hardening.md](operational-hardening.md) §2 |
| Server refuses to boot / crash-loops with `RuntimeError: Neo4j graph has N node(s) lacking the :Node label (un-migrated). Cold start refuses to boot to avoid duplicating them on write. Run: context-intelligence-server doctor --fix` (or an equivalent `:Node` constraint data-conflict error) | **Un-migrated graph.** Cold start no longer self-heals untagged/duplicate legacy nodes, and it now FAILS LOUD on either shape (behavior change — see the [README upgrade note](../README.md#upgrading-cold-start-no-longer-auto-migrates)): nothing has been written yet at boot, so refusing to start is the safest point to surface the problem. The mid-flight flush path is unaffected and still self-heals if a conflict is only discovered after the server was already serving. | Run `context-intelligence-server doctor --fix` to repair the graph, then restart the service |

---

## 10. HTTPS / TLS

The server speaks plain HTTP; terminate TLS in front of it. In production, the
[Azure Container Apps](azure-deployment.md) platform edge handles HTTPS
automatically. For a self-hosted run that needs TLS, put your own reverse proxy
(nginx, Caddy, etc.) in front of the server and point it at
`http://localhost:8000`, then update `settings.yaml` with the HTTPS URL — same
pattern as the [Azure deployment guide](azure-deployment.md).
