# Context Intelligence Server vision

Make Amplifier session events durable, queryable, and governed by the server's
access policy without making optional maintenance part of serving traffic.

The server acknowledges ingestion only after durable enqueue. It recovers
interrupted ingestion without sacrificing that guarantee or waiting for the
entire backlog before opening HTTP. It exposes readiness honestly: serving
HTTP does not imply that every dependency or background task is ready.

**Core service restart takes priority over maintenance recovery.** An unhealthy,
slow, or interrupted maintenance job may make its own endpoints unavailable;
it must not make the server wait for maintenance before it can serve. Retention
is bounded, explicit about what it will delete, and never resumes a confirmed
delete on a replacement process.

See [CONTRACTS.md](CONTRACTS.md) for the restart acceptance criteria.