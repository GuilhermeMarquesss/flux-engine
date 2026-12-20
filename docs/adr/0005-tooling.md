# ADR 0005 — Local tools and measurement

The CLI uses the loopback HTTP API with redirects and proxies disabled. It
validates topic path components, checks offset continuity, and prints records
as newline-delimited JSON. Replay reads forward without changing consumer
checkpoints. Consume polls the tail until interrupted. Neither automatically
retries a failed publication.

The server exports Prometheus text counters for event-route HTTP responses.
Counters restart with the process. They count requests, so a page containing
100 events contributes one read. No event identifiers or keys become labels.
Inspect prints this endpoint directly. Consumer lag is enforced by the engine
but is not included in these HTTP counters.

Compose publishes only to host loopback. The container listens on all internal
interfaces so only trusted services should share its network. The runtime runs
without root privileges, with a read-only root and a dedicated data volume.
Build from reviewed base images and lockfiles. Image tags can change over time.
