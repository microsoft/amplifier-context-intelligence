# Context Intelligence Server vision

People returning to an Amplifier session should be able to answer “what
happened, and what evidence supports that answer?” without reconstructing it
from several machines. A teammate or agent with the right access should be
able to follow the same trail, from a session to related work and the
supporting content still available to them.

## What that experience depends on

- **Contributors can move on.** Once the server accepts an event, a restart
  should not force someone to recreate it or send it again.
- **Readers can judge the evidence.** A query can lag behind accepted work.
  An unavailable attachment does not mean the event never happened. Access
  to one operation does not imply authority to change or remove data.
- **Operators can recover without guessing.** They can distinguish a serving
  API from a caught-up graph and a usable maintenance service. They can
  understand what cleanup would affect before committing to it and tell what
  remains unfinished after an interruption.

## Choices and assumptions

We favor durable acceptance over immediate visibility and restoring ordinary
service over finishing maintenance first. That leaves work in the queue and
can delay cleanup. We choose explicit control over deletion rather than
treating storage pressure or a restart as permission.

We depend on persistent storage and enough time to make useful progress.
If a busy server repeatedly revisits the same files, or an operator cannot
tell whether to wait or intervene, revisit the design even if probes pass.

See [product contracts](CONTRACTS.md) for what callers can rely on today
and which changes are still under review.