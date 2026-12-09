# Durable byte rope

A Python 3.11 standard-library storage component for incremental edits to a binary object. A data directory starts at version 0 with an empty byte sequence. A successful batch commits one version. The service takes an exclusive advisory lock on the directory and listens on IPv4 loopback for trusted local clients.

## Run

```sh
DATA=$(mktemp -d)
python3 -B -m durable_byte_rope serve --dir "$DATA" --port 0
```

The service prints a JSON record containing its actual `port`, `pid`, and module path after recovery. In another shell, set `PORT` to that port and submit newline-delimited requests through stdin or a request file.

```sh
printf '%s\n' '{"op":"splice","expected_version":0,"edits":[{"offset":0,"delete_length":0,"insert_b64":"AAH/"}]}' |
  python3 -B -m durable_byte_rope client --port "$PORT"
python3 -B -m durable_byte_rope client --port "$PORT" requests.jsonl
```

Run the client without a file to enter requests interactively. Use a single client invocation for a view's entire lifetime. Send `{"op":"open_view","version":1}`, use its returned handle in `{"op":"read","handle":"HANDLE","offset":0,"length":3}`, then send `{"op":"close_view","handle":"HANDLE"}`. The read returns `data_b64` of `AAH/`. Stop the server and restart it with the same `DATA`. After reconnecting to the new port, `status` reports version 1 and a newly opened view reads the same bytes. If an edit reply is lost, reconnect and check status and the version's bytes. Retrying with the original expected version returns `conflict` after that version has advanced.

Named recovery points use the same framed JSON protocol:

```sh
printf '%s\n' \
  '{"op":"create_recovery_point","name":"before-batch","expected_version":32}' \
  '{"op":"restore_recovery_point","name":"before-batch","expected_version":128}' \
  '{"op":"delete_recovery_point","name":"before-batch"}' |
  python3 -B -m durable_byte_rope client --port "$PORT"
```

Create and restore must carry the expected current version; restore commits one new version with the bookmarked bytes. The point survives restarts and window eviction until deleted. `python3 -B -m durable_byte_rope client --port "$PORT" requests.jsonl` replays a request file; each line is one request and responses are printed one per line.

## Protocol

Every message is an unsigned four-byte big-endian length followed by a UTF-8 JSON object. Body lengths are 1–524288 bytes, checked before allocation. One request and response are processed at a time per connection. Payloads use canonical standard Base64 with padding. Integers must be JSON integers, with booleans excluded. Extra request fields are rejected.

| Operation | Request fields besides `op` | Success fields besides `ok:true` |
| --- | --- | --- |
| `status` | None | `version`, `length`, `min_version`, `max_version`, `generation`, `committed_wal_bytes`, `managed_bytes`, `managed_files`, `active_views`, `pending_segments`, `pending_segment_bytes`, `recovery_points`, `recovery_point_versions`, `recovery_pinned_segments` |
| `splice` | `expected_version`, `edits` with 1–16 objects containing `offset`, `delete_length`, `insert_b64` | `version`, `length` |
| `open_view` | Optional `version`, defaulting to head | `version`, `length`, `handle`, `generation` |
| `read` | `handle`, `offset`, `length` | `data_b64`, `generation` |
| `close_view` | `handle` | No extra fields |
| `compact` | None | `generation`, `copied_bytes`, `pinned_segments`, `reclaimed_segments` |
| `create_recovery_point` | `name`, `expected_version` | `name`, `version`, `length` |
| `restore_recovery_point` | `name`, `expected_version` | `version`, `length`, `recovery_point` |
| `delete_recovery_point` | `name` | `name`, `reclaimed_segments` |
| `list_recovery_points` | None | `recovery_points`: list of `{name, version, length}` |

Offsets are zero-based and deletion ranges are half-open. Each splice item addresses the intermediate sequence left by preceding items. Empty insertions and zero-length reads at EOF are allowed. A view can open any of the eight retained versions including head. Connection close releases all its views. Older handles survive window eviction until closed. Physical disk counters in `status` reflect files at the time of sampling and may include an in-progress reservation's writes.

A **recovery point** is a named, durable bookmark of the complete byte sequence at the head version when it is created. Names are 1–64 characters from `[A-Za-z0-9_.-]` and start with an alphanumeric; at most 32 points are kept per directory. `create_recovery_point` and `restore_recovery_point` carry the client's expected current version: a stale expectation returns `conflict` and changes nothing. Creating a name that already exists returns `recovery_point_exists`; restoring or deleting an unknown name returns `recovery_point_not_found`. All such rejections leave the head version, readable bytes and the catalog untouched. Create and delete do not advance the version. A successful restore appends exactly one committed version whose bytes are identical to the bookmarked version: the bookmarked bytes are copied in bounded 256 KiB chunks into current-generation segments and committed with an image WAL record (`DBW2`). The recovery point itself is retained by a restore, so it can be restored repeatedly until deleted. Recovery points pin the segment records their pieces reference, across window eviction and compaction generations; deleting the last point releases those pins and the ordinary reclaim/compaction path removes data retained only for that point. Existing data directories (including ones with no `RP` catalog) open directly and can immediately use these operations.

Errors carry `ok:false`, `error`, and usually `message`. `invalid` covers malformed fields or bounds, `frame_limit` covers invalid frame length, `conflict` covers stale expected versions, `version_unavailable` covers evicted or future versions, and `invalid_handle` covers unknown or foreign handles. `recovery_point_exists` and `recovery_point_not_found` cover the named-point refusals above. `capacity` signals a resource ceiling. `busy` signals connection or mutation admission pressure. Invalid frame length or JSON ends the connection after the error. Ambiguous I/O failures stop the service and require reopening. The protocol also accepts `create_snapshot`, `restore_snapshot`, `delete_snapshot` and `list_snapshots` as aliases for the recovery-point operations.

## Storage and recovery

The `HEAD` file publishes generation, version, and committed WAL length. `GEN.cp` is a checkpoint of the eight retained directories and their segment extents. Generation zero has an implicit empty checkpoint. `GEN.wal` contains consecutive atomic edit batches with ordered spans and references to newly appended payloads; `DBW2` image records carry the complete piece layout of a restore-committed version. `GEN-INDEX.seg` contains immutable binary payload records, appended until segment rotation. Frames use distinct versioned four-byte magic tags `DBH1`, `DBC1`, `DBW1`, `DBW2`, `DBR1`, `DBP1`, a big-endian 32-bit payload length, and a 32-byte SHA-256 digest of the payload. The header is 40 bytes. `RP` is the atomic recovery-point catalog (`DBP1` frame of JSON point records with their piece lists); `RP.tmp` is its temporary publish file. Metadata and WAL bodies are JSON. Each piece identifies a segment, payload offset, and byte length. Cumulative piece ends index the logical offsets by binary search. The read response and view both identify the directory generation used for the read. Reads seek directly into the corresponding segment ranges.

The mutator validates the entire batch and reserves space before appending. It syncs segment records, WAL, and directory entries, then syncs and atomically replaces `HEAD` and syncs the parent directory. This is the durable publication boundary. In-memory head visibility and acknowledgement follow publication. Recovery validates authority, checkpoint and committed WAL (including `DBW2` restore images), loads and checksum-verifies the `RP` catalog and every recovery-point segment reference, preserves those segments across the unreachable-file sweep, rebuilds recovery-point pins, then truncates uncommitted tails and removes unreachable managed files. Create and delete publish the `RP` catalog by the same temp-file, fsync, atomic rename, directory-fsync sequence; their before/after publication hooks (`rp_create_before`/`rp_create_after`, `rp_delete_before`/`rp_delete_after`) and the restore hooks (`rp_restore_before`/`rp_restore_after`) drive the SIGKILL regressions. It reports corrupt locations and rejects startup while preserving the managed files on validation failure.

Compaction copies all eight retained versions in bounded chunks to a fresh generation. During copying, readers continue to address their immutable directories. Each open handle owns segment references until its last synchronous range read returns and the handle or connection closes. Publication switches the directories available to new readers. Old metadata can be removed after publication, and each old segment is removed only after its final reference is released. Copy space is reserved before candidate writes, including currently pinned storage. Close long-lived views and compact to reclaim space when append admission reaches the ceiling.

The durability contract depends on a local filesystem that supports file `fsync`, directory `fsync`, advisory `flock`, and atomic same-directory rename. The process-kill tests exercise recovery across publication with kernel and filesystem still running. Machine power-loss behavior depends on the filesystem and storage stack honoring those durability primitives.

## Limits

- 16 MiB sequence and 4096 pieces per version and intermediate state. Total insertion and maximum read are each 256 KiB. Version and generation IDs are capped at `2^53-1`.
- Eight connections, 16 open handles globally, eight waiting mutations and one executing mutation. Each connection has one request in flight. Wire reads have a 15-second total frame deadline and writes have a 15-second deadline. Mutator admission waits at most 10 seconds.
- 4 MiB target and ceiling per segment, 256 KiB per segment payload or copy chunk, 16 KiB per WAL record body, 8 MiB committed WAL, and 4 MiB per checkpoint or authority body. Compaction writes at most 64 chunks per retained version.
- At most 2048 managed files and 512 MiB total managed file length. Ordinary appends reserve against 352 MiB. Active and retired segments, WAL, checkpoint, the `RP` catalog and temporary authority files count. The advisory lock file and unrelated files are outside the managed budget.
- At most 32 named recovery points per directory; names are 1–64 validated characters and the catalog frame stays within the 4 MiB metadata limit. A restore re-chunks the bookmarked sequence into at most 64 payload records and reserves copy space against the 512 MiB ceiling (the same ceiling as compaction); create and delete only rewrite the small catalog.

## Offline verification

```sh
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
```

The baseline compiles the package into a temporary directory, runs the correctness and fault suite, and uses fresh directories and service processes for one warmup and three measured rounds. The last stdout line is the machine-readable `systems-baseline-v1` report, with complete test stdout/stderr and the source, input, and report digests. The raw run also emits subprocess diagnostics. Each measured lifecycle peak comes from a direct `wait4` of the individual service PID. The reported peak is the largest of those three values. The mixed-phase throughput includes the wave coordination and three compactions. Per-round p95 latencies measure complete request/response exchanges.

The same entry also runs the recovery-point regression (`tests/test_recovery_points.py`, discovered by the unittest step): protocol refusals preserve state; the fixed-seed 64127 workload builds RP1 at version 32 and RP2 at version 64 across the original 24 waves / 96 batches / 384 reads / three compactions; the headline restarts at version 128, holds the restore at its pre-publication barrier while a live v128 handle reads and a fresh default view still opens v128, then verifies v129 bytes, the unchanged v128 handle, RP1 deletion, a v130 edit plus compaction, restart readback and the RP2 restore to a new version; independent directories are SIGKILLed at `rp_restore_before`/`rp_restore_after` and `rp_delete_before`/`rp_delete_after`; and deleting both points with all handles closed followed by compaction reclaims RP-only generations while later edits survive restart. The verifier additionally runs one recovery warmup and three measured recovery rounds, each with one writer and two reader processes in a fresh directory and a sampling disk monitor; their results appear in the report's `recovery_regression` section (`kind: recovery-points-v1`), including per-round ordering, final versions, RSS and managed-file high-water marks bounded by 512 MiB and 2048 files.

The test harness prefers production TCP loopback. When the execution sandbox denies creation or binding of TCP sockets, the harness injects a private Unix socketpair listener into the same service loop. This still runs actual independent processes, framed requests, durable disk writes and SIGKILL recovery. The report labels the observed transport. TCP integration and socketpair timings belong to their respective runtime environments. Author measurements are distinct from the target Mac Runner measurements. Set `BASELINE_IMAGE`, `BASELINE_IMAGE_DIGEST`, and `BASELINE_HOST_PLATFORM` only when those details are known for the actual run.
