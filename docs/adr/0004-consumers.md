# ADR 0004 — Ordered at-least-once consumption

A fixed pool of one dedicated consumer thread per configured partition
(up to 32) keeps blocking SQLite operations off Tokio. Each pulls one record
through the existing bounded writer channel. The writer wakes it on append.
A 250 ms idle timeout also allows a consumer to notice shutdown. Weak senders
prevent the consumer from keeping a partition alive.

The writer checks the difference between log end and the committed next offset
before appending. At 256 outstanding records it returns overload. The limit
bounds new backlog by record count. It does not limit historical log growth.
A pre-existing larger backlog must drain below this threshold.

Each connection uses WAL and synchronous FULL. SQLite still serializes writers.
Use a local filesystem with shared memory support. Back up the database using
SQLite backup facilities or stop the service and preserve the whole data
directory including any journal files. Restore segments and database together.
A checkpoint beyond log end fails startup.

The demo sink commits before the checkpoint. A crash in between causes replay.
The event_id primary key makes repeated processing idempotent. The first
committed version wins across partitions. A conflicting topic, payload or
schema version is a permanent rejection. The dead letter includes the original
envelope and reason, keyed by source topic, partition and offset. Committing
that row also permits progress. Ordering is per partition only.

Read or database errors leave progress unchanged. Retries start at 25 ms,
double to 2 seconds and continue until recovery or shutdown. Operators must
resolve persistent failures. The health endpoint only reports liveness.
This delivery model offers no exactly-once guarantee for external side effects.

Run `cargo test -p flux-engine consumer::tests` to exercise the commit gap,
duplicate IDs, failed dead-letter persistence, ordered recovery and overload.
