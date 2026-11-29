# Context Intelligence Server contracts

## RST-1 — Optional maintenance does not gate startup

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
extra checkpoint is written.

## RET-1 — Preview recovery is bounded and cannot authorize deletion

On a supported, persistent volume with one checkpoint writer per canonical
blob root, a valid unconfirmed checkpoint resumes the same UUID, cutoff, and
original scan deadline. Recovered `ready` state retains its original expiry.
Neither recovery nor expiry authorizes deletion. Confirmed work is never
resumed automatically. A preview is a live estimate: remount and crash
recovery may replay work after the last committed checkpoint.

There are at most two service-owned checkpoint names per root: one current
file and one staging file, each capped at 1 MiB. This is a bound on their
live logical contents, not on filesystem metadata, provider-held snapshots,
or disk use by the rest of the server. The deadline assumes a correct clock
across replicas. Checkpoint durability depends on the volume honoring atomic
replacement and synchronization.

**Acceptance:** Run the subprocess crash, remount, deadline, and snapshot
checks in `tests/test_online_retention.py`. Check the abstract crash/space
and startup model with `lean tests/RetentionCheckpoint.lean` (Lean 4.8.0,
no extra packages). The model does not prove Python, filesystem behavior, or
an end-to-end restart time.