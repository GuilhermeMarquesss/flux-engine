# ADR 0002 — Recovery on open

Partition::open takes an exclusive OS lock on .lock before scanning. All writers
must cooperate. Keep the directory private and never replace the lock file.
The OS releases the lock on process exit. Use a local filesystem with reliable
locking, persistent directory entries and working sync_all semantics.

Scan canonical segment names in ascending order from zero. Verify base offsets,
record checksums, topic, partition and consecutive offsets. Reject unexpected
files, empty interior segments and segments larger than the supplied capacity.
Startup work scales with log bytes and index memory with record count.
An empty log has no embedded topic or partition identity.

Only an unexpected EOF in the last frame of the last segment permits repair.
Accept a partial header, unfinished JSON or a matching partial CRC. Reject a
complete JSON object inconsistent with the declared length. Truncate to the last
validated boundary and sync before resuming. Preserve complete records even if
the caller never received an acknowledgement. Retrying can produce duplicates.

The failure model covers process termination with prefix writes. A fully lost
final segment or external truncation of acknowledged bytes cannot be reliably
detected without separate metadata. Directory entries are not explicitly synced.
Power loss, controller failures and malicious modifications are outside this
guarantee. For corruption errors preserve the files and investigate the reported
segment and byte position before restoring from a known good backup.

Linux tests use a killed child process and /dev/full for write failure. The
boundary test cuts a synthetic final frame at every interior byte position.
