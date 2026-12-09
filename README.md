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
| `status` | None | `version`, `length`, `min_version`, `max_version`, `generation`, `committed_wal_bytes`, `managed_bytes`, `managed_files`, `active_views`, `pending_segments`, `pending_segment_bytes`, `catchup_enabled`, `catchup_acked_version`, `catchup_pending_batches` |
| `splice` | `expected_version`, `edits` with 1–16 objects containing `offset`, `delete_length`, `insert_b64` | `version`, `length` |
| `open_view` | Optional `version`, defaulting to head | `version`, `length`, `handle`, `generation` |
| `read` | `handle`, `offset`, `length` | `data_b64`, `generation` |
| `close_view` | `handle` | No extra fields |
| `compact` | None | `generation`, `copied_bytes`, `pinned_segments`, `reclaimed_segments` |
| `catchup_enable` | `version` | `enabled`, `version`, `head_version` |
| `catchup_pull` | None | `pending`, `version`, plus `edits` when pending |
| `catchup_ack` | `version` | `version`, `head_version` |

Offsets are zero-based and deletion ranges are half-open. Each splice item addresses the intermediate sequence left by preceding items. Empty insertions and zero-length reads at EOF are allowed. A view can open any of the eight retained versions including head. Connection close releases all its views. Older handles survive window eviction until closed. Physical disk counters in `status` reflect files at the time of sampling and may include an in-progress reservation's writes.

Errors carry `ok:false`, `error`, and usually `message`. `invalid` covers malformed fields or bounds, `frame_limit` covers invalid frame length, `conflict` covers stale expected versions and catch-up acknowledgements that skip a version or name a future version, `version_unavailable` covers evicted or future versions, and `invalid_handle` covers unknown or foreign handles. `capacity` signals a resource ceiling. `backlog` signals that the 96-batch catch-up backlog is full, so the otherwise-valid `splice` is rejected without changing the version, bytes, or pending batches. `busy` signals connection or mutation admission pressure. Invalid frame length or JSON ends the connection after the error. Ambiguous I/O failures stop the service and require reopening.

## Catch-up replay

Each data directory supports at most one durable downstream consumption progress, independent of connections and service restarts. A downstream holding a complete copy of some version enables catch-up with `catchup_enable` naming that version; it succeeds only while that version is still the current head. Re-enabling never resets an existing progress. Before enabling, the directory behaves exactly as before and accepts ordinary edits.

Once enabled, `catchup_pull` returns the oldest committed batch not yet confirmed: its commit `version` and the original ordered `edits`, each with `offset`, `delete_length`, and canonical `insert_b64` — enough to apply the batch verbatim on the downstream copy. A pull never advances progress, so the same batch is re-fetchable on another connection or after a restart until it is confirmed. When nothing is pending the response is `{"pending":false,"version":<head>}`. `catchup_ack` advances the durable progress only to the next committed version. Re-confirming an already confirmed version succeeds and changes nothing; skipping a version or confirming a future version returns `conflict`. Acknowledging never moves the object version.

At most 96 unconfirmed batches may accumulate. When the backlog is full the next otherwise-valid `splice` returns `backlog` and changes nothing; invalid or stale edits are rejected earlier and never consume a slot. After confirming one batch, the same edit retried against the same expected version commits once. Compaction never confirms on the downstream's behalf and never makes an unconfirmed batch unreplayable: the catch-up journal is carried across generations. The eight-version opening window and existing historical views keep their original semantics. Once the downstream is caught up and any views pinning old generations are closed, a later compaction releases the data retained only for catch-up.

## Storage and recovery

The `HEAD` file publishes generation, version, committed WAL length and committed catch-up journal length. `GEN.cp` is a checkpoint of the eight retained directories and their segment extents. Generation zero has an implicit empty checkpoint. `GEN.wal` contains consecutive atomic edit batches with ordered spans and references to newly appended payloads. `GEN-INDEX.seg` contains immutable binary payload records, appended until segment rotation. `SUB` is the durable subscription state (enabled flag and confirmed version) and `SUB.cj` is the append-only catch-up journal holding each enabled commit's original ordered edit batch as Base64. Frames use distinct versioned four-byte magic tags `DBH1`, `DBC1`, `DBW1`, `DBR1`, `DBS1`, `DBJ1`, a big-endian 32-bit payload length, and a 32-byte SHA-256 digest of the payload. The header is 40 bytes. Metadata and WAL bodies are JSON. Each piece identifies a segment, payload offset, and byte length. Cumulative piece ends index the logical offsets by binary search. The read response and view both identify the directory generation used for the read. Reads seek directly into the corresponding segment ranges.

The mutator validates the entire batch and reserves space before appending. It syncs segment records, WAL, the catch-up journal when enabled, and directory entries, then syncs and atomically replaces `HEAD` and syncs the parent directory. This is the durable publication boundary; acknowledgement follows publication, so a kill after the effect is durable but before the reply still leaves a coherent, replayable state on restart. Subscription progress uses the same atomic replace publication for `SUB`. In-memory head visibility and acknowledgement follow publication. Recovery validates authority, checkpoint, committed WAL, subscription state and journal, verifies all required segment payloads and references, then truncates uncommitted tails and removes unreachable managed files. It reports corrupt locations and rejects startup while preserving the managed files on validation failure.

Compaction copies all eight retained versions in bounded chunks to a fresh generation. During copying, readers continue to address their immutable directories. Each open handle owns segment references until its last synchronous range read returns and the handle or connection closes. Publication switches the directories available to new readers. Old metadata can be removed after publication, and each old segment is removed only after its final reference is released. Copy space is reserved before candidate writes, including currently pinned storage. The catch-up journal survives every generation change while batches are unconfirmed and is deleted only by a compaction that observes a fully caught-up subscription. Close long-lived views and compact to reclaim space when append admission reaches the ceiling.

The durability contract depends on a local filesystem that supports file `fsync`, directory `fsync`, advisory `flock`, and atomic same-directory rename. The process-kill tests exercise recovery across publication with kernel and filesystem still running. Machine power-loss behavior depends on the filesystem and storage stack honoring those durability primitives.

## Limits

- 16 MiB sequence and 4096 pieces per version and intermediate state. Total insertion and maximum read are each 256 KiB. Version and generation IDs are capped at `2^53-1`.
- Eight connections, 16 open handles globally, eight waiting mutations and one executing mutation. Each connection has one request in flight. Wire reads have a 15-second total frame deadline and writes have a 15-second deadline. Mutator admission waits at most 10 seconds.
- 4 MiB target and ceiling per segment, 256 KiB per segment payload or copy chunk, 16 KiB per WAL record body, 8 MiB committed WAL, and 4 MiB per checkpoint or authority body. Compaction writes at most 64 chunks per retained version.
- At most 2048 managed files and 512 MiB total managed file length. Ordinary appends reserve against 352 MiB. Active and retired segments, WAL, checkpoint, catch-up subscription state and journal (including their temporary publication files), and temporary authority files count. The advisory lock file and unrelated files are outside the managed budget. A catch-up subscription retains at most 96 unconfirmed batches.

## Offline verification

```sh
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
```

The baseline compiles the package into a temporary directory, runs the correctness and fault suite, and uses fresh directories and service processes for one warmup and three measured rounds. The last stdout line is the machine-readable `systems-baseline-v1` report, with complete test stdout/stderr and the source, input, and report digests. The raw run also emits subprocess diagnostics. Each measured lifecycle peak comes from a direct `wait4` of the individual service PID. The reported peak is the largest of those three values. The mixed-phase throughput includes the wave coordination and three compactions. Per-round p95 latencies measure complete request/response exchanges.

The same command runs the catch-up regressions in independent data directories: with fixed seed 64127, 32 preloaded 64 KiB blocks and catch-up enabled at version 32, the service runs the full 24-wave / 96-batch / 384-read / three-compaction workload while the downstream never confirms. During each compaction's controlled pre-publication pause, an independent catch-up connection pulls the complete version-33 batch and an existing view connection completes one accurate 4 KiB range read; both full exchanges are recorded as finishing inside the pause window before publication resumes. At version 128 the backlog rejection is verified, version 33 is confirmed, the rejected edit retries against the same expected version and commits as 129, and a downstream replay from the version-32 copy reproduces the primary's exact bytes at 129. Separate fault suites SIGKILL the service before and after the durable publication of edits, acknowledgements and compactions, asserting that visible versions and replayable batches describe the same commit, the first pull matches the durable confirmation progress, and interrupted compactions change only the visible generation without losing batches or advancing progress. Managed space is sampled continuously against the 512 MiB / 2048-file budget, and a caught-up compaction is asserted to release the catch-up journal.

The test harness prefers production TCP loopback. When the execution sandbox denies creation or binding of TCP sockets, the harness injects a private Unix socketpair listener into the same service loop. This still runs actual independent processes, framed requests, durable disk writes and SIGKILL recovery. The report labels the observed transport. TCP integration and socketpair timings belong to their respective runtime environments. Author measurements are distinct from the target Mac Runner measurements. Set `BASELINE_IMAGE`, `BASELINE_IMAGE_DIGEST`, and `BASELINE_HOST_PLATFORM` only when those details are known for the actual run.
