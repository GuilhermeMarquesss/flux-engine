# ADR 0003 — Bounded producer API

Configured topics cap writer count at 32. Topic directories use hex-encoded
64-byte chunks to avoid reserved names and case folding. Each topic has four
partitions. IEEE CRC32 of the UTF-8 key modulo four routes equal keys consistently.
Changing the hash or partition count would require a migration. Clients can
deliberately target a hot partition, so this is suitable for trusted local use.

Each partition has a dedicated OS thread and a bounded Tokio channel of 32
commands. Blocking initialization and thread joins run outside the runtime.
Reads share the writer queue and observe prior completed appends. Long reads
can delay writes. Concurrent producers are ordered by queue admission.
A oneshot reply carries the result after storage sync. Client cancellation
does not withdraw an accepted append.

Axum admits up to 64 concurrent event handlers. Admission and queue submission
are nonblocking and both reject saturation with HTTP 429. These limits do not
bound open connections, buffered responses, disk growth or index memory.
Shutdown stops accepting connections, waits for handlers, drops senders and
joins writers after draining. A stalled client or disk may delay shutdown.

The Linux Docker smoke test published the README example, sent SIGTERM,
restarted with the same directory and read partition 2 offset 0 successfully.
Queue saturation and HTTP admission rejection are tested separately.
