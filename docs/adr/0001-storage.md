# ADR 0001 — Synchronous partition storage

Accepted for Phase 1. ADR 0002 supersedes the restart limitations below.

A Partition owns a single file writer. Exclusive mutable access serializes appends.
The caller supplies a fresh directory under a trusted parent and a segment byte
budget. The directory is created exclusively. Topic names allow 1–128 ASCII
letters, digits, underscores or hyphens and never determine filesystem paths.

Each frame contains a little-endian u32 JSON byte length, that many UTF-8 bytes,
then a little-endian u32 IEEE CRC32 over the JSON alone. The body limit is
1,048,576 bytes including JSON escaping and metadata. Maximum frame size is
1,048,584 bytes. A frame must also fit in one segment. Reads validate length
before allocation, checksum before deserialization and identity before return.

The flat JSON object holds event_id (UUID), topic, partition (u32), offset (u64),
timestamp (signed Unix milliseconds), schema_version (u32) and payload (UTF-8
string). JSON simplifies inspection at the cost of escaping and metadata size.

Segment names use the zero-padded 20-digit decimal first offset plus .log.
Offsets start at zero. Exact fits stay in the current segment. The in-memory
index maps each offset to a segment and byte position. This costs linear memory
and a file open per read. Startup rebuilding belongs to Phase 2.

Each append calls sync_all before indexing and returning the offset. This favors
simple acknowledgement semantics over throughput. An I/O failure can leave
unknown bytes on disk, so the handle refuses further writes. Reads of earlier
offsets remain available. No directory sync, restart recovery or power-loss
guarantee is provided yet. Durability depends on filesystem and device flush
behavior and persistence of directory entries.