# Context Intelligence Server

Event-driven telemetry platform for [Amplifier](https://github.com/microsoft/amplifier) sessions.
Captures session events as structured data and builds a property graph in Neo4j.

## Quick Overview

```
Amplifier CLI → hook (POST /events) → Ingestion Server (:8000) → Neo4j graph + blob storage
```

See [README.md](README.md) for full setup instructions.

---

## Container and Documentation Guidance

- The shipping server `Dockerfile` uses an approved MCR Azure Linux base to meet
  S360 / Qualys SCA requirements. Do not switch it to an unapproved base or add
  production containers on unapproved bases; test containers are fine.
- Preserve `.dockerignore` and `docker-entrypoint.sh` with the server image build
  and first-run flow. Before editing the `Dockerfile`, read
  `docs/azure-deployment.md` → "Container base image policy (S360 / SCA compliance)".
- `docs/` contains product documentation only. Put plans and fix designs in the
  workspace-root `docs/`, not in this repository's `docs/`.

### Neo4j VMSS Flex cloud-init

`deployment/neo4j/vmss-cloud-init.yaml` rebuilds the OS around an initialized
data disk. See Step 2c of `docs/azure-deployment.md` for rebuild, snapshot
restore, and the separate greenfield path. Only the `neo4j` systemd unit is
gated; do not add a machine-wide package startup policy. Keep the readiness
marker behind config validation and the nonempty `neostore` checks for both
retained databases. Keep filled inputs out of Git. Validate the template with
`cloud-init schema`; never execute its provisioner on the host or use a live
disk for tests.

---

## Project Structure

```
context_intelligence_server/      # FastAPI ingestion server
├── main.py                       # App factory, routes, lifespan
├── config.py                     # Settings (YAML + env vars via Pydantic)
├── queue_manager.py              # Durable per-session append-log (persist-then-202)
├── registry.py                   # Per-session drainers (drain_worker, write semaphore, retry/dead-letter)
├── pipeline.py                   # Per-event dispatch spine (invoked by the drainer)
├── neo4j_store.py                # Managed-transaction Neo4j writes
├── blob_store.py                 # Async disk blob storage
├── handlers/                     # Event handlers (data_layer_1/2/3)
│   ├── data_layer_1/             # Session/tool-call handlers
│   ├── data_layer_2/             # Graph enrichment handlers
│   └── data_layer_3/             # High-level insight handlers
├── routers/                      # API routers (queues.py = dead-letter inspect/replay/purge; admin.py = /admin/* identity-map CRUD)
├── auth.py                       # Bearer-token auth middleware (StaticKeyResolver / EntraResolver via PrincipalResolver; BearerTokenMiddleware; admin-key recognition)
├── identity_store.py             # Durable JSON identity map (write-file-then-swap, fail-closed load, live flat_dict)
├── status.py                     # Status/version plumbing (EventRingBuffer, build_status_response, SERVER_VERSION, ring_buffer)
└── models.py                     # Pydantic request/response models

docs/                             # ⚠️ PRODUCT DOCUMENTATION ONLY
├── architecture/                 # DOT diagrams: pipeline, handlers, graph model
└── service-setup.md              # Running as a system service

tests/
├── handlers/                     # Handler unit tests
├── integration/                  # Pipeline integration tests
└── neo4j/                        # Tests requiring a live Neo4j instance
```

**`docs/` is product documentation only.** Architecture diagrams and operational guides
that ship with the server. Plans, fix designs, and Superpowers-generated documents go in
the **workspace root `docs/`** (one level up from this repo), never here.

---

## Running Tests

Requires Python 3.11+ and [uv](https://github.com/astral-sh/uv).

```bash
uv sync --locked --dev
uv run pytest tests/ -q -m "not neo4j and not integration"  # CI service-free selector
uv run pytest tests/ -q                    # Full suite: isolated test services required
uv run pytest tests/neo4j/ -q              # Neo4j container fixtures require local Docker
```

Most tests use in-memory fakes; the CI selector above is not the full suite.
Full-suite runs need isolated Neo4j test services and local Docker for container
tests; enable APOC for server integration paths that require it. Follow
`.github/workflows/ci.yml` for CI selectors and `tests/neo4j/conftest.py` for
container fixtures. Never point tests at a shared/production Neo4j URI or set a
global production URI to satisfy test setup.

---

## Running the Server Locally

```bash
# 1. Start Neo4j (Docker, easiest) — NEO4J_PLUGINS enables APOC (see "Neo4j / APOC setup" below)
docker run -d --name neo4j-ci \
  -p 7474:7474 -p 7687:7687 \
  -e NEO4J_AUTH=none \
  -e 'NEO4J_PLUGINS=["apoc"]' \
  neo4j:5.26.22-community

# 2. Configure and start the server
cp server-config.example.yaml server-config.yaml
# Edit server-config.yaml with your Neo4j connection details

# 3. Start  (asgi_app, NOT app -- `app` has no auth middleware)
uvicorn context_intelligence_server.main:asgi_app --reload
```

Or use Docker Compose to run everything together:

```bash
./start.sh
```

> ⚠️ **The `uvicorn … --reload` command above is DEV-ONLY.** For any persistent /
> shared server, start it **only** through its service manager (systemd / launchd)
> — never with an ad-hoc `uvicorn` or `uv run` invocation. See
> **[Single-instance invariant](#single-instance-invariant--one-server-per-port-neo4j)**
> below for why, and `docs/service-setup.md` §5 for the how.

---

## Key Conventions

### Single-instance invariant — one server per (port, Neo4j)

**Exactly ONE `context-intelligence-server` process may serve a given
`(server_port, neo4j_url)` pair at a time. Start and stop it ONLY through the
service manager** (systemd unit `context-intelligence-server.service`, or the
macOS launchd agent). **Never** launch a second copy by hand —
`uv run uvicorn …`, `python -m uvicorn …`, or a binary from an ad-hoc venv
(`/opt/…`, a stray `.venv`). The `--reload` dev command is the only exception,
and only on a throwaway local box that nothing else talks to.

**Why this is load-bearing, not style.** Multiple processes silently bind-race
the same port and share the same Neo4j + queue store. The kernel hands the socket
to whichever process grabbed it; the losers keep running as orphans. Consequences
observed in production:

- **Mixed code versions serving one database.** An old orphan still running
  *pre-fix* code drains buffered events and writes graph data under the wrong
  rules — e.g. re-stamping `created_by="admin"` after an auth fix
  (`0e87f35`) was deployed. A corrected binary and a broken one fight over the
  same graph.
- **Spurious client `401` floods.** The event-shipping hook may hit an orphan
  with a stale keystore / different config and get rejected, even though the
  correct listener would accept the same token.
- **Symptoms that contradict the code you're reading** — because "the server"
  was never one process. When behavior makes no sense, ask **"which running copy
  answered this request?"** `ss -ltnp` (who holds the socket) beats `ps` (who's
  merely alive).

**Restart safely — always verify a single listener:**

```bash
# 1. Restart the ONE managed instance (Linux systemd shown; use launchctl on macOS)
sudo systemctl restart context-intelligence-server.service     # system service
#   systemctl --user restart context-intelligence-server        # user service

# 2. Confirm exactly ONE process family owns :8000
ss -ltnp | grep ':8000'          # expect a single pid (+ its worker)

# 3. Hunt strays — there should be NONE outside the service manager
ps -eo pid,args | grep 'context_intelligence_server.main:asgi_app' | grep -v grep

# 4. Kill any orphan found in step 3 (SIGTERM; SIGKILL only if it lingers), then re-verify
#    kill -TERM <pid>

# 5. Health: unauthenticated POST must return 401 (auth enforced AND server responding)
curl -s -o /dev/null -w '%{http_code}\n' -X POST http://localhost:8000/events -d '{}'   # → 401
```

If you find orphans, whatever launched them (a manual `uv run`, an old deploy
script, a duplicate service unit) must be fixed so the service manager is the
**only** entry point — otherwise they regrow.

### Neo4j / APOC setup

Neo4j runs with the **APOC** plugin enabled. Whenever you provision or document a
Neo4j instance for this server — Docker Compose, a standalone `docker run`, a
systemd-managed container, or a test fixture — APOC must be turned on the same way:

```yaml
# docker-compose.yml — neo4j service
environment:
  NEO4J_PLUGINS: '["apoc"]'
```

```bash
# standalone docker run
-e 'NEO4J_PLUGINS=["apoc"]'
```

Neo4j 5.x auto-installs the bundled `apoc-core` jar from `/var/lib/neo4j/labs`
into `/var/lib/neo4j/plugins` at every startup and applies APOC's default config
(including `dbms.security.procedures.unrestricted=apoc.*`). **No volume mount and
no manual jar download are required** — the jar lives on the image layer and
re-installs on each container start. `neo4j:5.26.22-community` bundles APOC Core;
APOC Extended is neither included nor needed. Hosted **AuraDB** already has APOC
Core preinstalled.

Verify: `cypher-shell -u neo4j -p <pw> "RETURN apoc.version();"` → matches the
Neo4j version (e.g. `5.26.22`). Canonical setup docs: `README.md`
("Neo4j Plugins (APOC)") and `docs/service-setup.md` (Step 2).

**Air-gapped / offline provisioning.** When provisioning Neo4j in an environment
with no internet egress, do NOT rely on a download. Two facts:

1. `NEO4J_PLUGINS=["apoc"]` is already offline-safe for APOC **Core** — Neo4j
   5.x copies the jar from the in-image `/var/lib/neo4j/labs/` dir, never the
   network. (Confirmed: the install happens even with networking disabled.)
2. For an air-tight guarantee that skips the installer entirely, use the baked
   image: **`neo4j.Dockerfile`** (copies the bundled APOC Core jar into
   `/var/lib/neo4j/plugins/` at build time + sets `unrestricted=apoc.*`) via the
   **`docker-compose.airgap.yml`** override:
   `docker compose -f docker-compose.yml -f docker-compose.airgap.yml up -d --build`.

On a fully disconnected host, also pre-load the **base image** itself
(`docker save neo4j:5.26.22-community` → `docker load`, or an internal registry
mirror) — you cannot `docker pull` it either. Do NOT set
`dbms.security.procedures.allowlist=apoc.*`; that blocks built-in `db.*`/`dbms.*`
procedures. Only `unrestricted=apoc.*` is needed. This path was validated in an
isolated environment with the Neo4j container cut off from the internet.

### Manual blob retention safety

Scoped claims bind both blob-session and queue-worker physical names to the
original session in the existing claim database. Reuse the storage folding
helpers; never authorize a canonical blob URI by exact-literal claim lookup.
Backfill includes provisional reservations and marks collisions ambiguous
(NULL binding), without guessing from disk or graph contents. Claim/reservation
admission and recovery dispatch must fail closed on conflicting bindings.
Summary and deletion preflight every resolved original session through the
request-bound storage guard before reading or mutating blob/queue storage;
authorizing only the requested root does not protect ambiguous descendants.
Graph/session identities remain original, and blob authorization still applies
workspace/capability grants, not owner-only access. Regression checks:
`tests/test_storage_bindings.py` and `tests/test_retention_name_integration.py`.

`context-intelligence-server blobs prune --older-than 30d` previews storage-mtime
expiry; `--apply` requires a terminal and explicit `prune` confirmation. The
manual command never schedules or restarts services. Stop old unpatched writers through the
service manager before apply: they do not honor the new shared/exclusive
`root/.ci-blob-retention.lock`. Never unlink that lock or the private expiry
ledger. Upgraded workers hold the shared root lock across their entire lifespan;
standalone BlobStore operations hold it inside their I/O thread. Preserve
physical-first reads, `BlobExpiredError` / HTTP 410 `blob_expired`, and replay's
successful no-rehydrate behavior. Never prune graph/session or queue state.
Guide: `docs/service-setup.md` → "Manual blob retention — preview first".
Tests: `uv run pytest tests/test_blob_retention.py tests/test_blob_store.py -q`.

Online retention uses `blobs prune --online --older-than 30d [--apply]`, existing
admin authority, and only the configured root. Long previews can be confirmed
with `--job-id UUID --apply`; status/cancel commands never scan storage. All
BlobStore instances MUST use the canonical-root FIFO thread coordinator; acquire
leases inside real I/O threads and keep admitted work protected after await
cancellation. Keep online EX batches bounded (32 candidates, ceiling 64), yield
50 ms between batches, and use the dedicated maintenance executor. Never upgrade
the lifetime shared flock or allow separate-process writers to bypass it. Online
scan cookies require 64-bit Linux; offline mode stays portable. No descriptor or
lease crosses a scan yield, and recovery pages filter at most 512 PRIMARY KEY
rows in memory, not SQL-filtered full scans. New online jobs use protocol 4
automatically, without a retention configuration block. Existing protocol-2/3
jobs retain their original semantics: resume only the unconfirmed preview,
under its original scan deadline and ready expiry. Persist unconfirmed state in
`current-preview.json`; keep `current-job.json` readable by the previous release.
Legacy protocol-3 previews use the separate private `preview-inventory.sqlite3`
(`preview_inventory.py`); it is not the expiry ledger or an apply manifest.
Commit discovered names, counters, EOF and activity together; publish progress
only after commit. Checkpoint EOF before reclaiming per-file rows in batches of
at most 512; do not resume discovery until cleanup durably finishes the session.
Completed sessions retain only their session marker. Discard directory offsets
on **every** process replacement, including the same mount. Recovery revalidates
supported formats, frozen scope,
nonregressing counters and rolling 168-hour activity; only committed progress or
successful recovery refreshes activity. Never renew the scan deadline or READY expiry.
Keep protocol-2 previews on their existing path without opening the inventory.
Bound inventory space separately from JSON checkpoints and preserve journal/JSON
headroom; exhaustion fails maintenance, never drops deduplication state. Session
compaction does not guarantee that one oversized unfinished session fits. Retry
transient inventory units only after rollback, never an uncertain commit. Repeated
prefix-only enumeration cannot guarantee progress: require discovery of unseen
names and a committed EOF traversal before READY.
Confirmation must durably supersede the preview before acknowledgement or
deletion. All unfinished **legacy** confirmed jobs become interrupted on restart;
the new default never migrates their approval.
On that legacy path, public `completed` only after the final `_save` fully succeeds (stay
`running`/`finalizing` until then); a post-replace
directory fsync failure reports `failed` yet a reopen may still read the replaced
terminal snapshot, an uncertain outcome that is not a durability guarantee. Shutdown
must finish maintenance and drainers/real I/O before releasing external exclusion.
Tests: `uv run pytest tests/test_preview_inventory.py tests/test_online_retention.py tests/test_retention_client.py -q`.

[RET-2](CONTRACTS.md#ret-2--automatically-resume-eligible-unfinished-jobs) is the
default for new online jobs. Do not add manual qualification, provider labels,
identity pinning or an enablement setting. At maintenance admission the server
observes the root's device, inode and real Linux `STATX_BTIME`, persists them as
`storage_identity`, and revalidates that generation on recovery and mutation.
Check device IDs on the live mount, not as stable IDs across process restarts.
Require root inode and birth-time continuity for unfinished work. Valid terminal
history must not pin the next job to the previous mount. Clean partial sessions
in bounded batches. Count isolated session access failures, not inventory faults.
Payload birth time plus the full fingerprint protects sealed candidates.
There is no ctime-only fallback. Missing birth times, changed identity or
unavailable maintenance ownership must fail pruning closed, not crash HTTP
startup or disable unrelated foreground I/O. Runtime identity checks detect
mismatches; they do not certify provider durability or arbitrary external writers.

Protocol 4 keeps an immutable admission anchor in `current-preview.json` and
authoritative job/approval/cancellation/settlement state in the separate
`retention-inventory.sqlite3` (schema 4, `retention_inventory.py`); it never writes
new-format approval into legacy `current-job.json`. Preserve the root-side
`.ci-retention-owner.lock`, the existing root lock, all private metadata and
SQLite journals. Revalidate the observed root identity and exclusive owner on mutation.
Keep candidates when temporary discovery names compact; seal before READY.
Approve once within the original 15 minutes, committing job/cutoff/generation/
storage identity together before acknowledgement or deletion. A repeated exact
start on the confirmed UUID is observational only, never a new worker or renewal.
Apply only sealed candidates, never a live rescan or imported legacy pending rows.
Validate fingerprint and birth time through unlink under the same exclusive
coordinator lease. Online writers must use the same in-process coordinator;
advisory root locks alone do not exclude arbitrary external writers.

Persist intent, then expiry tombstone, then unlink and directory fsync, then
settlement/accounting. These are **not** one atomic filesystem/SQLite operation.
Missing post-intent files settle unresolved with zero deletion credit; unresolved
work ends `interrupted`, never `completed`. Changed replacements remain; settled
rows are not counted again. Recovery commits activity before work, increments
confirmed `resume_count`, and keeps the rolling inclusive 168-hour gate without
renewing cutoff/approval. READY expiry gates only initial approval, not a confirmed
job. Cancel serializes after admitted I/O and commits before acknowledgement;
terminal decisions never revive. Unavailable generation checks, changed root
identity, incompatible state or a changed legacy-confirmed anchor fence
maintenance, not foreground I/O. Never clear metadata or edit identity to force
recovery.

Use one maintenance thread, indexed pages of at most 32 intent/pending candidates,
a soft 10 ms batch admission budget and 50 ms yields; fsync is not preemptible.
The 2 GiB inventory/journal-headroom limits also apply to v4, whose candidate rows
survive session compaction and are reclaimed in batches of at most 512 before
the next preview. Before publishing a successor's JSON anchor, commit an admission
handoff with the inventory and prior terminal decision. Recovery may finish that
exact handoff, never infer a successor from mismatched IDs. Retain real
process-exit boundary, repeated-lifetime,
cancellation, compatibility, ENOSPC and foreground comparisons in
`tests/test_retention_resume.py`; local graph-double tests and Lean models are not
deployment evidence. Runtime checks, limits and rollback:
`docs/service-setup.md` → "Protocol 4 — automatic continuation".

Nightly scheduling is an explicit online-only client opt-in:
`blobs prune-scheduled --online --older-than 30d --server-url URL --admin-key-file PATH`.
`--dry-run` previews then cancels only its owned UUID; busy manual jobs are skipped.
Keep the runner in `retention_scheduler.py`, with the CLI as a thin wrapper.
Freeze validated identity, start once, check clean confirmed completion, and
cancel/observe owned work on deadline or interruption; never cancel "current".
Preserve sanitized JSON receipts, finite work/cleanup budgets, scoped SIGTERM
handling, and the interactive command's TTY/no-`--yes` guard. No server/schema
changes, scheduler auto-install, or ingestion stop/restart hooks. User-unit setup:
`docs/service-setup.md` → "Nightly online pruning — explicit unattended opt-in".
Azure setup: [explicit opt-in runbook](docs/azure-deployment.md#azure-scheduled-blob-retention--explicit-opt-in).
Manual online retention does not depend on Azure scheduling. Verify filesystem
and single-writer compatibility at deployment; do not make it a per-run operator
task. SMB `dir_mode`/`file_mode` set the permissions the API sees on `/data`;
verify ownership and stable identity separately. Unattended Entra credential bootstrap is external.
Tests: `uv run pytest tests/test_retention_scheduler.py tests/test_retention_client.py -q`.

### Blob migration and startup recovery invariants

- Treat [RST-1](CONTRACTS.md#rst-1--optional-maintenance-does-not-gate-startup)
  as a release gate: keep retention checkpoint I/O and scanning off the HTTP
  startup path, fail closed on the prune API while it recovers, and do not
  add a shutdown-only preview write. Retain blocked read/decode and alternating
  no-recovery/active-recovery load comparisons in `tests/test_retention_foreground.py`;
  health alone is insufficient. These local ASGI tests are not storage qualification.
- Never publish an unchecked private expiry directory: ordinary blob writes
  consult it even if no preview UUID was saved. Leave existing state untouched;
  an untrustworthy expiry lookup is a retryable storage fault, not a field to
  acknowledge as `$blob_error`. Bound backoff arithmetic before exponentiation.
  Retry checkpoint reads only on explicit admin request before decode/rewrite;
  a read retry cannot authorize deletion. Retain the disposable rollback and
  admission-to-drain regressions in `tests/integration/`.
- Check refused preview diagnostics at the first `POST /admin/blobs/prune`,
  not just at startup. Log the checkpoint step and numeric errno, never request
  data, exception text, or dynamic paths. Retry only `EAGAIN`/`EWOULDBLOCK` for
  a bounded number of attempts, rewriting the same atomic checkpoint; all other
  failures stay fail-closed and must not publish `ready` or start deletion.
- In preview scans, retry transient root-entry `stat` before advancing the
  directory cookie. Inventory-backed units may replay only after rollback of
  names and accounting together; never retry close, an uncertain commit or deletion.
  Log the primary failure stage and errno even if the terminal checkpoint succeeds.
- Parse blob URI paths as components without URL-decoding literal `%`, `?`, or `#`; retain structural, unsafe-component, metadata, and symlink guards.
- A receipt `working_dir` scrub alone is not grounds for unsafe quarantine; refresh its digest and rebuild against the current DB. Legacy/v1 origin matching uses canonical source handle, ordinal, and line SHA without rewriting the old spool.
- Both receipt DB rebuild paths preserve the existing ordinary file mode before payload copy; do not impose a fresh-DB mode policy or UID-folder rule.
- Reject malformed or active foreign-root retention snapshots; ignore valid terminal foreign-root history while preserving expiry DB state.
- Startup recovery skips invalid legacy keys before applying the cap and isolates per-key `OSError`/`ValueError` so other keys continue.
- On shutdown, an abandoned recovery worker must discard its buffered events before graph close, so quarantined/paused data cannot flush; eligible queued work stays durable for replay. Preserve the live worker's final flush unchanged.
- Live-backlog admission must treat strict `scandir` failures (`EACCES`, `ENOTDIR`, `EIO`, or a missing initialized directory) as unavailable and block recovery. Keep the separate startup scan lenient.
- Blob-key migration: ordinary two-part `ci-blob://<session>/<name>` keys keep their historical `.json` paths; unsafe logical keys map to `ci-blob://<session>/~ci-key-v1/<full-domain-SHA256>` and flat `~ci-key-v1~<digest>.blob` filenames.
- Keep mapped keys structurally disjoint from ordinary raw keys (three URI parts and `.blob` suffix); never URL-decode. Do not change graph/session/node IDs.
- On POSIX, read a legacy literal-backslash `.json` path exactly first (never follow symlinks), then try its mapped address only after `FileNotFoundError`. Check legacy expiry before mapping on writes; expired data must not be rehydrated.
- Listing, sizing, dump, retention (offline/online), and session deletion must recognize exact ordinary, mapped, and legacy-backslash forms. Mapped HTTP reads retain the same exact-claims authorization; do not add catch-all access.

### Temporal properties are `ZONED DATETIME`

All temporal properties are stored as native Neo4j ZONED DATETIME, not ISO strings.
The single source of truth is the `TEMPORAL_PROPS` frozenset in `neo4j_store.py`.
Adding a temporal property to any handler requires adding its name to `TEMPORAL_PROPS` — forget
and the value lands as a plain string silently; no error, no warning; temporal predicates
`WHERE`/`duration.between` then behave inconsistently.

`last_updated` (on Session) is the only temporal field not ending in `_at` and is listed
deliberately. Do not replace the registry with a `*_at` suffix heuristic — it silently misses
`last_updated`. Edge `occurred_at` on `HAS_EVENT`, `HAS_SUBSESSION`, `FORKED` is covered by the
same registry and conversion path; no special-casing needed.

### `neo4j_store.py` is the type boundary

`neo4j.time` driver types (`DateTime`, etc.) must never leave `neo4j_store.py`.
`_convert_temporal_props` converts Python `datetime` → ZONED DATETIME on write.
`_normalize_temporal` converts `neo4j.time.DateTime` → Python `datetime` on read.
`services.py`, `pipeline.py`, and handlers deal in Python stdlib types only and never import
or reference `neo4j.time`.

### Setting up / deploying auth (per-user API keys)

If you are setting up or deploying this server, do NOT look for an `init`
subcommand — **it has been removed.** Use one of:

- **Docker bootstrap (default):** `./start.sh` (or the container entrypoint)
  generates credentials on first run, writes an `api_keys` keystore, and **prints
  the raw API token ONCE** behind a "SAVE THIS TOKEN" banner. Capture it then — the
  file stores only the SHA-256 digest, so you cannot grep the token back.
- **Manual:** follow [`docs/managing-api-keys.md`](docs/managing-api-keys.md).

Auth model facts:
- `api_keys` is the per-contributor keystore: `sha256_hex(token) -> {id: <contributor>}`.
  The server stores digests; the peer sends the raw token; the server hashes it to
  look up the contributor. The matched `id` surfaces as `created_by` on graph nodes.
- Legacy single `api_key` still works (folds to id `owner`) — back-compat.
- **`api_keys: {}` (empty map) is a HARD startup error** (fail-closed). To disable
  auth, omit `api_keys`/use `null` and set no `api_key` (dev only).

Canonical guide: `docs/managing-api-keys.md`. Design record:
`docs/designs/per-user-api-keys.md`.

### Entra (Azure AD) JWT auth (`auth_mode=entra`)

The server also supports **Microsoft Entra** authentication as an alternative to
static keys. `auth_mode` (in `config.py`) selects the active resolver — `static`
(default, the api_keys keystore above) or `entra` (JWT validation via Entra JWKS).
Exactly one mode is active; switching is a config change, no code change.

Auth model facts (the canonical statement of "which tokens are accepted" lives in
`docs/entra-auth-setup.md` — this is a pointer, not a restatement):
- Entra mode is **dual-path** (M2): after shared RS256 validation (audience
  `[<client_id>, api://<client_id>]`, issuer `…/<tenant_id>/v2.0`, explicit `tid`),
  a `scp`/`idtyp` discriminator selects the path:
  - **User (delegated)** — `scp` present: must contain `access_as_user`, then
    `oid` → contributor via `entra_identities`. *Unchanged.*
  - **Service (app / managed-identity)** — `scp` absent: authorized by an Entra
    **App Role** alone — `Contributor` (write+read) or `Reader` (read-only:
    `POST /cypher`, `GET /blobs/*`). `created_by` = the contributor id mapped
    for `oid` in the **shared identity store** (same store `entra_identities`
    uses). A service
    `oid` with no mapping is **403** (fail-loud, names the principal) —
    `created_by` is **never** `appid`/`azp`/`oid`/display name. App-only / MI
    tokens (which carry `roles`, not `scp`) **are now accepted** on this path.
  - `scp` + `idtyp=="app"` → 401 (ambiguous, fail-closed).
- The matched `created_by` surfaces on graph nodes — same provenance path as static
  mode.
- Config fields: required for boot — `azure_client_id`, `azure_tenant_id`,
  `entra_identities`. Optional service-path — `service_identities` (a
  **first-boot-only seed** into the same shared identity store; may be empty —
  service oids are onboarded/removed at runtime via `/admin/identities`,
  no redeploy needed),
  `service_data_role` (default `Contributor`), `reader_role` (default `Reader`).
  Env prefix `AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_`.
- **Fail-closed:** malformed identity-store data remains a loud load failure; expected store I/O failure leaves the listener available but protected, with identity-dependent auth/admin requests returning `503` rather than accepting stale credentials. `allow_unauthenticated` defaults to `false`.
- **401** = bad/expired/wrong-audience/missing/ambiguous token; **403** = valid
  token lacking authorization — a user or service principal whose `oid` is
  unmapped, or a service token with no qualifying App Role (the 403 body names
  the principal + reason/required roles). **Behavior change (M2):** a token
  with no `scp` and no qualifying role now returns **403** (was **401**).

> 🔒 **Secret hygiene — NO real identifiers in this product repo.** An `oid` is a
> persistent personal identifier (PII). Never commit real oids, client IDs, or
> tenant IDs here — **placeholders only** (e.g. `aaaaaaaa-0000-0000-0000-…`). Inject
> the real `entra_identities` map via env/secret or a git-ignored config file.

Canonical guide: `docs/entra-auth-setup.md` (operator + developer + ops runbook).

### Runtime identity-map admin API (`/admin/*`)

Both auth modes can add/remove identities **at runtime, no restart**, via the
`/admin/*` router (`routers/admin.py`). Facts:

- App-factory setup constructs empty managed identity stores without reading or seeding their files. Lifespan starts a one-shot background initializer that acquires ownership, loads the selected store, and applies any configured first-boot seed only when the file is absent, without blocking listener startup. Protected auth and identity-admin requests return `503` before initialization and until ready. `/status` reports cached top-level `identity_ready` and `identity_reason` (`initializing`, `store_unavailable`, or `null`), without a fresh identity-store filesystem probe. Expected store failure keeps status/listener available but protected auth and identity-admin requests return `503`, never stale credentials; corrupt data remains fail-closed and loud.
- Use one stable canonical identity-store path and nonblocking exclusive sidecar ownership, selected even when unseeded; it prevents stale auth across roots. Hold ownership until shutdown has settled real I/O. The configured private storage directory is trusted and locks are cooperative advisory locks: never manually unlink the sidecar or impose new chmod/UID profiles. Keep the live queue, claim ledger, recovery queue and receipt ledger as direct children of the live queue's parent (the identity store is NOT part of that root and may live anywhere, e.g. the default `~/.local/share/ci-server/identity/` beside the default `/data` queue root; only its own lock guards it, and it is never relocated or migrated), so every contender of a shared resource takes the same root lock; a bad layout is a startup config error. On a managed store, an ordinary I/O error reading the file or persisting the first-boot seed must propagate (identity unavailable, `/status` up), never become an empty or memory-only credential map; only corrupt content stays the loud empty-map fallback.
- `entra_identities_store_path` backs **both** user and service identities — one shared store, disjoint oid space; there is no separate `/admin/services` endpoint. Mutations remain write-file-then-swap-memory.
- **Admin authority** is separate from data auth: static mode uses a dedicated
  `admin_api_key` (recognized by the middleware, not in the data keystore); entra
  mode uses the App Role named by `entra_admin_role` (default `IdentityAdmin`) in
  the token's `roles` claim (**never `groups`**). Data credentials get `403` on
  `/admin/*`; an unconfigured admin credential → `503`. The admin key cannot be
  deleted/shadowed via the API (`409`).

Canonical guide: `docs/identity-management.md`.

### Deploying to Azure / Amplifier Online — post-deploy identity seed

The deployment manifest is `amplifier-online.yaml` (stack `web-app-aca`). The
`entra_identities` oid→handle map is **PII and is intentionally NOT in the manifest
or this repo** — see the secret-hygiene note above.

**One-command deploy** — use the repo-root wrapper, which runs `amplifier-online up`
and then onboards the identity map in a single shot:
```bash
export SERVER_URL="https://<server-fqdn-or-apim-gateway>"   # for the seed step
export AUTH_RESOURCE="api://<client_id>"                    # token audience
export SEED_FILE="scripts/entra-identities.local.json"     # uncommitted map
./deploy.sh
```
`deploy.sh` = `amplifier-online up` **+** `scripts/seed-entra-identities.sh`. The
seed is **idempotent and no-ops once `/data` is populated**, so it is safe on every
deploy: a fresh/empty `/data` gets onboarded, an existing one is left untouched.
Use `./deploy.sh --no-seed` for a deploy-only run.

**Why a wrapper and not the manifest:** `amplifier-online up` ships
`amplifier-online.yaml` verbatim (no `${VAR}`/shell/secret expansion), so the
`entra_identities` map — **PII, intentionally NOT in the manifest or this repo** —
cannot be supplied through `up` itself. The map lives in an **uncommitted,
git-ignored** local file (`scripts/entra-identities.local.json`, from
`scripts/entra-identities.example.json`) and is applied over the admin API
(`PUT /admin/identities/{oid}`) right after `up`. Identity-store I/O initializes in the background; until the store is ready, protected auth/admin requests return `503` and `/status` reports the cached identity readiness reason.

Under the hood the seeder can also be run alone (`./scripts/seed-entra-identities.sh
--check` for a dry run) — see `docs/azure-deployment.md`.

Full runbook: `docs/azure-deployment.md` → "Seeding the identity map on a FRESH
`/data`". Tooling: `scripts/seed-entra-identities.sh` (idempotent, fail-loud, no
real oids committed).

### Local static run (admin) — the common single-box setup

The server is **headless** (API-only — no browser dashboard). For a local server with static keys and runtime onboarding (no restart),
set these in `server-config.yaml`:

- `auth_mode: static` (default) **+** an `api_keys` entry
  (`sha256(token) -> {id: <contributor>}`) — the data credential.
- `admin_api_key: "<raw token>"` — **enables `/admin/*` in static mode** (unset →
  `503`; a data key → `403`). Use a token **DISTINCT** from any data key: the
  admin key is recognized *before* the data resolver, so requests bearing it are
  attributed `created_by="admin"` — reusing the capture hook's token stamps your
  captured sessions `admin` instead of the real contributor.
- `api_keys_store_path` — point at a **writable** dir; the `/data/...` default is
  not writable on a normal box. Seeded from `api_keys` on first boot, then it is
  the source of truth for `/admin/keys` edits.

The OpenAPI docs surface (`/docs` + `/openapi.json`) is **always on** and
auth-exempt — it is not a dashboard and has no toggle.

Copy-paste quickstart: `docs/service-setup.md` ("Local quickstart — static mode
with admin"). Runtime runbook: `docs/identity-management.md`.

---

## Key Concepts

- **Event pipeline** — `POST /events` persists the raw event to a durable per-session append-log (`queue_manager.py`) and returns `202` immediately (persist-then-202). A single drainer per session (`registry.py`) processes batches and flushes them to Neo4j under a global write semaphore, with transient/deadlock retry, dead-letter isolation of poison events, and crash recovery (replay + counter re-seed) on startup. Each handler invoked by the per-event dispatch spine is a Python class in `handlers/data_layer_*/`.
- **Graph model** — session sub-labels: `RootSession`, `SubSession`, `ForkedSession`, `IncompleteSession` (health marker; not a terminal). Full schema with all node and edge types: see `docs/architecture/03-graph-model.dot` and `docs/architecture/README.md`.
- **Blob storage** — Large event payloads are written to disk and referenced by URI to avoid graph bloat.
- **Configuration** — Pydantic Settings reads from `server-config.yaml` first, then environment variables. See `config.py`.

---

## Making Changes

- **New handler**: Add a class to the appropriate `handlers/data_layer_*/` directory, register it in `handlers/__init__.py`.
- **New API endpoint**: Add a route to `main.py` or a new router under `routers/`.
- **Configuration**: Add fields to `ServerConfig` in `config.py`. Keep defaults conservative.
- **Tests**: Every handler should have a unit test in `tests/handlers/`. Integration tests live in `tests/integration/`.
- Durable append-framing regression fixtures are generated deterministically in `tests/test_durable_append_framing.py`; they must be self-contained and must not depend on external ancestor-capture seed files. These synthetic fixtures are not production captures, and the framing tests should run without seed-related skips.
- **Idle queue workers**: Append notifications belong to `QueueManager`, covering live ingress, recovery and replay alike. Hold the same key guard across clear-before-read and notification wait; never replace that guard while a waiter references it. Signal after a write attempt settles, including cancellation or failure, since readable bytes may remain. Keep notification waits outside dispatch/finalization, preserve periodic stale/trim maintenance, and test both lost-wakeup windows plus cancellation-safe guard cleanup (`tests/test_queue_wakeups.py`). The queue remains crash-durable, not power-loss-durable. Recovery eligibility includes the full batch, including terminal events; acquire locks in the documented order, and retry leases only after proof of a real flush, failing closed on corrupt retry audit.
- **Server process**: Gunicorn runs one `uvicorn_worker.UvicornWorker` (`worker_class` in `main.py` `run()`), from the `uvicorn-worker` package. Do not use the deprecated `uvicorn.workers` module.

Run `uv run pytest tests/ -q` to verify before committing.
