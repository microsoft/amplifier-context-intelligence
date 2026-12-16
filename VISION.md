# Context Intelligence Server vision

Help people and agents investigate Amplifier work using the session data
they can access. For example, a maintainer investigating a failed run can
find the recorded tool call, inspect its result if retained, and compare
it with related runs.

## What that experience depends on

- **Find related work.** Readers can follow recorded relationships between
  sessions, agents and tool calls across the history the server retains.
- **Keep collecting through restarts.** When the queue survives a restart,
  the server continues processing pending events while accepting new ones.
- **Control retention.** Operators can preview cleanup, approve its scope
  once and follow the same eligible job across restarts without starting over.

## Choices and assumptions

We favor durable acceptance over immediate visibility and restoring ordinary
service over finishing maintenance first. That leaves work in the queue and
can delay cleanup. We choose explicit control over deletion rather than
treating storage pressure or a restart as permission.

The graph can be partial. If it is deleted, a new event contributes what
it records; it cannot reconstruct the missing history.

We depend on persistent storage and enough time to make useful progress.
If a busy server repeatedly revisits the same files, or an operator cannot
tell whether to wait or intervene, revisit the design even if probes pass.

See [product contracts](CONTRACTS.md) for what callers can rely on today
and which changes are still under review.