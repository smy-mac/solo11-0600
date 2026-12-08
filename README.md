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

## Protocol

Every message is an unsigned four-byte big-endian length followed by a UTF-8 JSON object. Body lengths are 1–524288 bytes, checked before allocation. One request and response are processed at a time per connection. Payloads use canonical standard Base64 with padding. Integers must be JSON integers, with booleans excluded. Extra request fields are rejected.

| Operation | Request fields besides `op` | Success fields besides `ok:true` |
| --- | --- | --- |
| `status` | None | `version`, `length`, `min_version`, `max_version`, `generation`, `committed_wal_bytes`, `managed_bytes`, `managed_files`, `active_views`, `pending_segments`, `pending_segment_bytes` |
| `splice` | `expected_version`, `edits` with 1–16 objects containing `offset`, `delete_length`, `insert_b64` | `version`, `length` |
| `fork` | `expected_version`, `target` (absolute path recommended; must not exist) | `version`, `length`, `target`, `generation`, `versions`, `copied_bytes`, `target_managed_bytes`, `target_managed_files` |
| `open_view` | Optional `version`, defaulting to head | `version`, `length`, `handle`, `generation` |
| `read` | `handle`, `offset`, `length` | `data_b64`, `generation` |
| `close_view` | `handle` | No extra fields |
| `compact` | None | `generation`, `copied_bytes`, `pinned_segments`, `reclaimed_segments` |

Offsets are zero-based and deletion ranges are half-open. Each splice item addresses the intermediate sequence left by preceding items. Empty insertions and zero-length reads at EOF are allowed. A view can open any of the eight retained versions including head. Connection close releases all its views. Older handles survive window eviction until closed. Physical disk counters in `status` reflect files at the time of sampling and may include an in-progress reservation's writes.

Errors carry `ok:false`, `error`, and usually `message`. `invalid` covers malformed fields or bounds, `frame_limit` covers invalid frame length, `conflict` covers stale expected versions and an existing or in-progress target, `version_unavailable` covers evicted or future versions, and `invalid_handle` covers unknown or foreign handles. `capacity` signals a resource ceiling. `busy` signals connection or mutation admission pressure. Invalid frame length or JSON ends the connection after the error. Ambiguous I/O failures stop the service and require reopening.

## Forking a working copy

The `fork` operation asks a running source service to materialize an independent, editable copy of its currently open version window at a caller-specified source version:

```sh
printf '%s\n' '{"op":"fork","expected_version":60,"target":"/path/to/new-copy"}' |
  python3 -B -m durable_byte_rope client --port "$PORT"
python3 -B -m durable_byte_rope fork --port "$PORT" --expected-version 60 --target /path/to/new-copy
```

Semantics:

- The request is accepted only when `expected_version` equals the source head under the same state check used by `splice`; a stale expected version returns `conflict` and creates nothing.
- The copy starts from that accepted head and inherits the **entire window that could newly be opened at that instant** (the eight retained versions, e.g. `53..60`). Every copied version keeps its number, length and all bytes; the success response lists the inherited `versions`.
- The source version, WAL and files are not modified by a fork. The handler pins the snapshot's immutable segment references and keeps strong references to its layouts, so the copy remains correct if the source advances, compacts or evicts versions while the request is in flight (for example at a test barrier).
- `target` must not already exist; an existing path (including a non-empty directory or symlink) is rejected with `conflict` and its contents are never touched. Concurrent forks against the same target on one source service are serialized by an in-process claim and the atomic exclusive `mkdir`; at most one succeeds. A fork to a different target is independent.
- The target is written as a standard generation-1 checkpoint store (`1.cp`, `1.wal`, `1-*.seg`, `HEAD`) with the same framed records, checksums and durability sequence as compaction. It obeys the same managed file/byte budgets (reservation against the 512 MiB ceiling and 2048 files; chunk/segment limits). After the success response it is opened with the ordinary `serve --dir <target>` entry, works without any access to the source directory, and accepts its own splices, views and compactions.
- The copy writes only the final target files (no full-size staging duplicate); for the seed workload's eight 2 MiB versions the peak target-plus-temp length is about 16.0 MiB, under the 20 MiB acceptance ceiling.
- Test controllers can pause the fork at two points through the existing barrier hook: `fork_snapshot` (aliases `fork_selected`, `fork_before_target`, `fork_before`, `fork`, …) after the snapshot is pinned and before the target directory is created, and `fork_committed` (aliases `fork_after_publish`, `fork_after`, `fork_complete`, …) after the target HEAD is durable but before the success reply. Setting `ROPE_TEST_BARRIERS` (or `PRI_TEST_BARRIERS`) to a directory enables the file-controlled protocol used by the acceptance harness: arm `<stage>.arm`, wait for `<stage>.entered`, then create `<stage>.release`.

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
python3 -B tools/verify_fork.py
```

`tests/test_fork.py` covers the fork contract in the offline regression: normal window copy with exact version numbers and bytes plus independent restart and divergent edits, stale-version and existing-target rejection without mutation, concurrent forks to one new target (exactly one success), the seed-64127 round-7 controlled pause (v60 snapshot while rounds 8–9 advance the source to v68 and evict v60; the released target still reads 53–60) with the 20 MiB peak file-length budget, and SIGKILL recovery at the pre-target and post-commit boundaries (target absent and re-forkable after the first; durable 53–60 target plus explicit re-fork rejection after the second). `tools/verify_fork.py` runs the same seed workload as `verify_baseline.py` through one functional acceptance, one warmup and three measured independent-directory rounds (one edit connection, two read connections, one fork connection; each round asserts all rounds-8/9 success responses precede barrier release and records the sampled target/temp byte peak), the two SIGKILL replays, and prints the machine-readable `systems-fork-acceptance-v1` report as its last stdout line (`--keep` retains the work root).

The baseline compiles the package into a temporary directory, runs the correctness and fault suite, and uses fresh directories and service processes for one warmup and three measured rounds. The last stdout line is the machine-readable `systems-baseline-v1` report, with complete test stdout/stderr and the source, input, and report digests. The raw run also emits subprocess diagnostics. Each measured lifecycle peak comes from a direct `wait4` of the individual service PID. The reported peak is the largest of those three values. The mixed-phase throughput includes the wave coordination and three compactions. Per-round p95 latencies measure complete request/response exchanges.

The test harness prefers production TCP loopback. When the execution sandbox denies creation or binding of TCP sockets, the harness injects a private Unix socketpair listener into the same service loop. This still runs actual independent processes, framed requests, durable disk writes and SIGKILL recovery. The report labels the observed transport. TCP integration and socketpair timings belong to their respective runtime environments. Author measurements are distinct from the target Mac Runner measurements. Set `BASELINE_IMAGE`, `BASELINE_IMAGE_DIGEST`, and `BASELINE_HOST_PLATFORM` only when those details are known for the actual run.
