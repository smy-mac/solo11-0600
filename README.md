# Durable byte rope

A Python 3.11 standard-library storage component for incremental edits to a binary object. A data directory starts at version 0 with an empty byte sequence. A successful `splice` commits one version; a successful `commit_group` commits one atomic group of one to four consecutive batches, occupying one consecutive version per batch. The service takes an exclusive advisory lock on the directory and listens on IPv4 loopback for trusted local clients.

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

## Protocol

Every message is an unsigned four-byte big-endian length followed by a UTF-8 JSON object. Body lengths are 1–524288 bytes, checked before allocation. One request and response are processed at a time per connection. Payloads use canonical standard Base64 with padding. Integers must be JSON integers, with booleans excluded. Extra request fields are rejected.

| Operation | Request fields besides `op` | Success fields besides `ok:true` |
| --- | --- | --- |
| `status` | None | `version`, `length`, `min_version`, `max_version`, `generation`, `committed_wal_bytes`, `managed_bytes`, `managed_files`, `active_views`, `pending_segments`, `pending_segment_bytes` |
| `splice` | `expected_version`, `edits` with 1–16 objects containing `offset`, `delete_length`, `insert_b64` | `version`, `length` |
| `commit_group` | `expected_version`, `batches` with 1–4 items; each item is an `edits` array of 1–16 objects (a `{"edits": [...]}` wrapper is also accepted) | `results` (ordered `{version, length}` per batch), `versions`, `lengths`, plus head `version`, `length` |
| `open_view` | Optional `version`, defaulting to head | `version`, `length`, `handle`, `generation` |
| `read` | `handle`, `offset`, `length` | `data_b64`, `generation` |
| `close_view` | `handle` | No extra fields |
| `compact` | None | `generation`, `copied_bytes`, `pinned_segments`, `reclaimed_segments` |

Offsets are zero-based and deletion ranges are half-open. Each splice item addresses the intermediate sequence left by preceding items; inside a group each batch continues from the result of the previous batch and every edit addresses the intermediate content after the earlier edits of that batch. Empty insertions and zero-length reads at EOF are allowed. A view can open any of the eight retained versions including head. Connection close releases all its views. Older handles survive window eviction until closed. Physical disk counters in `status` reflect files at the time of sampling and may include an in-progress reservation's writes.

`commit_group` publishes one atomic group. The client supplies the version expected before the group; the response lists the consecutive versions (`expected_version + 1 … expected_version + batches`) and the exact byte length after each batch, in order. The service fully plans and validates every batch (including all offsets and deletion bounds against intermediate content and all capacity/frame/WAL/file budgets) before writing any candidate byte; a rejection — stale `expected_version` (`conflict`), an illegal later batch (`invalid`), or a request that cannot fit the protocol/capacity limits — leaves the head, the readable window and the managed directory untouched. All batch payload records and WAL frames are appended as one group and a single `HEAD` advance is the publication boundary: before it the default view and every `open_view` still see only the old version and none of the group versions can be opened; after the in-memory flip all group versions inside the eight-version window are immediately readable with the exact bytes of their batch. Group commits and compactions take the same mutation lock, so a compaction always observes a complete group or none of it, and every interleaving is consistent with one total order. The wire client exposes `Client.commit_group(expected_version, batches)` where each batch is a list of `(offset, delete_length, bytes)` tuples; the JSONL client can send the same request as a framed JSON object.

Errors carry `ok:false`, `error`, and usually `message`. `invalid` covers malformed fields or bounds, `frame_limit` covers invalid frame length, `conflict` covers stale expected versions, `version_unavailable` covers evicted or future versions, and `invalid_handle` covers unknown or foreign handles. `capacity` signals a resource ceiling. `busy` signals connection or mutation admission pressure. Invalid frame length or JSON ends the connection after the error. Ambiguous I/O failures stop the service and require reopening.

## Storage and recovery

The `HEAD` file publishes generation, version, and committed WAL length. `GEN.cp` is a checkpoint of the eight retained directories and their segment extents. Generation zero has an implicit empty checkpoint. `GEN.wal` contains consecutive atomic edit batches with ordered spans and references to newly appended payloads. `GEN-INDEX.seg` contains immutable binary payload records, appended until segment rotation. Frames use distinct versioned four-byte magic tags `DBH1`, `DBC1`, `DBW1`, `DBR1`, a big-endian 32-bit payload length, and a 32-byte SHA-256 digest of the payload. The header is 40 bytes. Metadata and WAL bodies are JSON. Each piece identifies a segment, payload offset, and byte length. Cumulative piece ends index the logical offsets by binary search. The read response and view both identify the directory generation used for the read. Reads seek directly into the corresponding segment ranges.

The mutator validates the entire batch and reserves space before appending. It syncs segment records, WAL, and directory entries, then syncs and atomically replaces `HEAD` and syncs the parent directory. This is the durable publication boundary. In-memory head visibility and acknowledgement follow publication. Recovery validates authority, checkpoint and committed WAL, verifies all required segment payloads and references, then truncates uncommitted tails and removes unreachable managed files. It reports corrupt locations and rejects startup while preserving the managed files on validation failure.

Compaction copies all eight retained versions in bounded chunks to a fresh generation. During copying, readers continue to address their immutable directories. Each open handle owns segment references until its last synchronous range read returns and the handle or connection closes. Publication switches the directories available to new readers. Old metadata can be removed after publication, and each old segment is removed only after its final reference is released. Copy space is reserved before candidate writes, including currently pinned storage. Close long-lived views and compact to reclaim space when append admission reaches the ceiling.

The durability contract depends on a local filesystem that supports file `fsync`, directory `fsync`, advisory `flock`, and atomic same-directory rename. The process-kill tests exercise recovery across publication with kernel and filesystem still running. Machine power-loss behavior depends on the filesystem and storage stack honoring those durability primitives.

## Limits

- 16 MiB sequence and 4096 pieces per version and intermediate state. Total insertion and maximum read are each 256 KiB. Version and generation IDs are capped at `2^53-1`.
- Eight connections, 16 open handles globally, eight waiting mutations and one executing mutation. Each connection has one request in flight. Wire reads have a 15-second total frame deadline and writes have a 15-second deadline. Mutator admission waits at most 10 seconds.
- 4 MiB target and ceiling per segment, 256 KiB per segment payload or copy chunk, 16 KiB per WAL record body, 8 MiB committed WAL, and 4 MiB per checkpoint or authority body. Compaction writes at most 64 chunks per retained version.
- At most 2048 managed files and 512 MiB total managed file length. Ordinary appends reserve against 352 MiB. Active and retired segments, WAL, checkpoint, and temporary authority files count. The advisory lock file and unrelated files are outside the managed budget.

## Offline verification

```sh
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
```

The baseline compiles the package into a temporary directory, runs the correctness and fault suite (including `tests/test_group.py`, which covers atomic group rejection with no managed-file growth, the three-valid/one-overrun group followed by a corrected resubmission, the two-connection same-version race, group commits racing compaction, the controlled pre-publication pause visibility, and SIGKILL group recovery at both publication boundaries with full window byte checks plus a post-compaction restart readback), and uses fresh directories and service processes for one warmup and three measured rounds. The mixed workload keeps seed 64127: 32 preloaded 64 KiB blocks, 24 waves, the four original dependent batches per wave submitted as one `commit_group` (four consecutive versions), two read connections each issuing eight 4 KiB range reads per wave, and explicit compactions on waves 8, 16 and 24. The harness asserts the fixed cgroup envelope (2 CPU quota, 2048 MiB memory, 128 PIDs). In each measured round wave 4 is paused at the `group_before` barrier (a file-controlled gate in `tests/support.py`): before release the reader connections complete their checkpoint range reads through already-open handles, a fresh connection opens the original default view and reads exact bytes, and `open_view` on the not-yet-published next group version returns `version_unavailable`. A sampling thread records the sum of actual managed file lengths (managed regex match, candidate payloads, WAL, checkpoint and `HEAD.tmp` included) across the whole group request; each measured round must stay at or below the pre-request baseline plus 17 MiB. The last stdout line is the machine-readable `systems-baseline-v1` report (protocol generation `group-commit-1`), with complete test stdout/stderr, per-round pause and space evidence, and the source, input, and report digests. The raw run also emits subprocess diagnostics. Each measured lifecycle peak comes from a direct `wait4` of the individual service PID. The reported peak is the largest of those three values. The mixed-phase throughput includes the wave coordination and three compactions. Per-round p95 latencies measure complete request/response exchanges (one group commit per wave and each range read).

The test harness prefers production TCP loopback. When the execution sandbox denies creation or binding of TCP sockets, the harness injects a private Unix socketpair listener into the same service loop. This still runs actual independent processes, framed requests, durable disk writes and SIGKILL recovery. The report labels the observed transport. TCP integration and socketpair timings belong to their respective runtime environments. Author measurements are distinct from the target Mac Runner measurements. Set `BASELINE_IMAGE`, `BASELINE_IMAGE_DIGEST`, and `BASELINE_HOST_PLATFORM` only when those details are known for the actual run.
