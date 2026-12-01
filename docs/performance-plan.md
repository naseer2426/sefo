Prioritize reducing metadata durability overhead, then scanning, then server transactions. Keep the current recovery protocol and wire API intact in phase 1. The 41–42 ms Git result is the latency target, but matching it with stronger power-loss guarantees is an outcome to measure, not a promise.

I read the current Go client, server, client recovery tests, server regression tests, benchmark harness/report, and plugin persistence/recovery paths. No files changed, benchmarks run, delegates started, commits created, or pushes made.

**Evidence and constraints**

The [current report](/home/naseer/Desktop/projects/sefo/benchmarks/RESULTS.md) records 789.57/813.83 ms medians, 60.8/62.1 KiB combined client metadata, and approximately 24-second receiver clones.

The normal paths in [client.go](/home/naseer/Desktop/projects/sefo/client/client.go:700) explain the repeated barriers:

| Source submission | Receiver application |
|---|---|
| Frozen request + sequence | Downloaded response |
| Response | Prepared intent |
| Prepared intent | Applied + metadata + index event |
| Applied + metadata + index event | Pending removal after ACK |
| Pending removal after ACK | Cursor advancement |

The source cursor can add another snapshot, giving the supplied 11 metadata snapshots across both clients. Each currently replaces `state.json` through a synced temporary file and parent-directory sync.

Other findings:

- `importLocal` reads/hashes every file and searches the entire metadata map for each path: quadratic identity lookup plus full-vault reads.
- `Mutate` writes the source file, then scans the whole vault; canonical materialization writes that source again even when bytes already match.
- Server manifests return all files and preserve offers in a transaction. The cursor currently drives notification hints, not incremental manifest retrieval.
- SQLite uses WAL with `synchronous(FULL)` and one connection. Submission, offers, and ACKs retain versions needed for replay and offline bases.
- Plugin code is a separate TypeScript implementation. Go-only optimization will not automatically improve plugin latency.

The following is an ordered implementation brief for Luna.

**Phase 1A — combine safe checkpoints, entirely within `client/**`**

Keep atomic JSON replacement initially. This isolates state-machine changes from a storage-format change and gives an attributable measurement.

1. **Combine response persistence with Prepared persistence.**

   In `recoverOne`, validate the response, read current local bytes, calculate Expected/Target, then persist one complete Prepared record. Remove the preceding response-only snapshot.

   Apply the same approach to `applyRemote`: construct and persist a complete Prepared record rather than persisting a response-only pending record first.

   Required ordering:

   ```text
   frozen request + sequence durable → send submission
   validated response + Prepared intent durable → alter filesystem
   filesystem durable → Applied + metadata + index event durable → ACK
   ```

   A crash before Prepared persistence replays the frozen submission or re-fetches the still-pinned remote offer. No ACK has released the required version.

2. **Combine post-ACK pending removal with the next required checkpoint.**

   Following successful ACK, mark that Applied pending record removable in memory. Include removal in the next durable state write: final cursor update, the next operation’s frozen/Prepared record, or a final synchronization checkpoint.

   Rules:

   - `Sync`, `Flush`, managed mutation completion, and `Close` must flush outstanding state before successful return.
   - Never defer the Applied barrier until after ACK.
   - Never overwrite an uncompleted frozen request with a new sequence.
   - A crash before durable removal may replay an already successful ACK; the server supports equal-revision ACK replay.
   - Removal of an older pending record must be included durably before or together with a newer operation that supersedes it.
   - Cursor batching must retain the existing `More` drain behavior.

   Start with one final cleanup checkpoint per operation/sync. Cross-file batching can follow after recovery tests pass.

3. **Remove provably empty persistence.**

   Avoid writing for an unchanged cursor, an acknowledgement that removes nothing, and a clean `Close`. Track this explicitly rather than marshaling the whole state to compare it.

   Durable public acknowledgements must still complete persistence before returning success.

Expected structural result: remove roughly three to four of the eleven normal metadata snapshots, depending on cursor changes and call path. Measure the resulting count; do not assume a proportional latency reduction.

**Phase 1B — append-only latest-state journal**

Replace the implementation behind `persistLocked`, retaining the same durable state transitions. Suggested new files: `client/state_store.go` and focused recovery tests.

Use an append-only journal of **complete current-state snapshots** first. This is simpler to validate than introducing delta replay alongside state-machine changes. It trades extra bounded disk writes for fewer filesystem namespace barriers.

Each record should contain:

```text
magic/version | monotonic storage sequence | payload length | JSON diskState | checksum
```

Use a checksum covering framing fields and payload, explicit length limits, and a full-write loop.

Persistence behavior:

- Create the journal once, sync it, and sync its parent directory before relying on it.
- Subsequently append a complete framed snapshot and `Sync` the existing file.
- No parent-directory sync is needed for an ordinary append to that already durable file.
- Hold `c.mu` through state capture and persistence; return success only after sync succeeds.
- On write/sync failure, stop further mutation and network side effects until reopen/recovery. The in-memory state may already be ahead of durable state.
- Treat uncertain compaction/rename failures similarly; do not keep writing through a descriptor that may refer to an unlinked old journal.

This removes repeated temporary-file creation, rename, and directory sync. It does **not** eliminate the required metadata file-sync barriers.

Recovery:

- Stream records sequentially; retain only the latest valid snapshot and current record buffer.
- Do not load the log or historical snapshots into RAM.
- Enforce supported format version, increasing sequence, sensible lengths, checksum validity, and state validation.
- Recover from an incomplete terminal append by truncating to the last valid boundary and syncing that truncation before further writes.
- Define terminal checksum failure handling explicitly. A torn final record and corruption of a previously durable final record cannot always be distinguished. Interior corruption must fail closed; never search forward and silently skip it.
- Recovery must produce a complete prior or newer snapshot, never a mixture of fields.

Migration:

- If no journal exists, read existing `state.json` and atomically install a synced journal containing that state.
- Keep the legacy file until the journal installation is directory-durable; then remove it durably.
- Once installed, the journal is authoritative. Never fall back silently to stale JSON after journal corruption.
- Preserve `Open` as an offline operation and retain existing public API signatures. Document the on-disk migration and older-binary rollback limitation.

Bounded compaction:

- Under the same state lock, write one latest-state record to a same-directory temporary journal.
- Sync and close it, atomically rename it over the journal, then sync the directory.
- Switch the active descriptor safely before resuming writes.
- A crash must leave either the old valid journal or the replacement containing the same latest state.
- Clean orphan temporary files on reopen only after selecting and validating authoritative state.

Start with a compaction threshold around `max(64 KiB, 2 × latest snapshot size)`, with a record-count ceiling as well. Check projected append size and compact before unnecessary overshoot. Include temporary-file space in peak measurements.

The bound is proportional to **current metadata and active recovery payload**, not lifetime edits. Legitimate active large-file recovery records may exceed the small-vault budget; do not discard them to meet a fixed cap.

Measure whether frequent full-snapshot compaction restores too much directory-sync cost. If it does, move to latest-entry/delta records with bounded checkpoints in phase 2; do not fix it by permitting unlimited log growth.

**Phase 1C — avoid duplicate source replacement safely**

In `materializeAck`, when the destination already has exactly Target bytes and existence, avoid the temporary-file replacement.

Equality alone is insufficient for power-loss durability: the benchmark uses unsynced `os.WriteFile`, and external editors may do the same.

For the strict path:

- Read and validate the actual destination.
- Sync the existing matching file before persisting Applied.
- Sync its parent when namespace durability is not already established.
- Retain the Prepared record and the normal Applied barrier.
- For a managed source write already durably completed in this operation, reuse that knowledge only with suitable identity/content revalidation.
- Keep normal rename handling, destination preservation, and old-path cleanup.

Do not skip capture/rebase logic merely because server content matches the frozen request. The user may have edited or deleted the source after submission.

This saves replacement work and duplicate data writes; the durability cost of an externally saved source remains real.

Also correct the existing strict-durability gaps:

- `atomicWrite` currently ignores directory-sync errors.
- Deletion and old-name removal do not sync their parent directories.
- New directory creation needs durable ancestor ordering.
- Matching adopted files must not be treated as power-loss durable solely because their hashes match.

Report these as guarantee corrections, including any added latency, rather than silently retaining them while claiming power-loss parity.

**Phase 1D — scanner improvements**

First remove quadratic lookup without changing discovery semantics:

- Build an in-memory path-to-preferred-file-ID index.
- Preserve current selection rules: live replacement before tombstone, then revision preference.
- Build a hash-to-live-ID lookup for unchanged-content rename candidates; preserve deterministic selection.
- Update/rebuild indexes consistently after recovery, application, rename, and tombstone changes.
- Keep these derived indexes out of durable metadata initially.

Continue reading/hashing all files during public `Sync` and `Flush`. This preserves immediate discovery of arbitrary external edits, including same-size edits with restored timestamps.

Then introduce a private dirty-path route for `Run` and managed operations:

- Startup, restart, explicit reconciliation, watcher overflow/error, unknown directory events, and periodic reconciliation use full scans.
- Accumulate dirty paths with generation counters; clear only the generations actually processed.
- Preserve events arriving while sync is executing.
- Watcher rename/remove events include both relevant paths; ambiguous renames or directory moves fall back to full reconciliation.
- Re-read affected local files before applying remote changes, even when they were not marked dirty.
- Do not suppress self-generated events solely by path or time.
- Treat stat caches as hints, never proof of unchanged contents.

A private dirty route can reduce event-driven work. It must not quietly change public `Sync` into “only inspect events we happened to receive.” The existing benchmark invokes public `Sync`, so report dirty-route gains separately.

**Crash and replay invariants**

| Interruption point | Required recovery |
|---|---|
| Frozen request durable, request incomplete or response lost | Replay identical client/file/sequence/payload; server returns the original result. |
| Response received, Prepared not durable | Replay submission or re-fetch the pinned offer; no local application assumed. |
| Prepared durable, target not written | Re-read local state, preserve intervening edits, apply safely. |
| Target replaced, Applied not durable | Compare current bytes against Expected and Target; avoid duplicate rebase and preserve newer edits. |
| Applied durable, ACK incomplete or response lost | Replay ACK without reapplying the old target. |
| ACK committed, cleanup not durable | Replay Applied pending safely; retain canonical revision as the local base. |
| Newer operation begins | Its durable state must supersede the older pending record coherently. |
| Index commit succeeds, client acknowledgement fails | Replay outstanding events; an old checkpoint must not clear a newer coalesced event. |

Keep storage-record sequences separate from `Change.Checkpoint`. Compaction must preserve `NextChange`, `Generation`, pending records, and outstanding applied events exactly. Notifications remain advisory; durable event visibility must follow durable state.

Partial clone requires particular care:

- Recover pending applications before local discovery.
- Only materialized or explicitly adopted files become deletion candidates.
- An unmaterialized manifest entry must not become a local tombstone because its download was interrupted.
- Preserve replica identity and `Initialized` semantics across restart.
- Do not interpret Cursor as a completed-download watermark; the current protocol does not provide that guarantee.
- Test clone interruption between files, within response transfer, during application, and before ACK, including concurrent remote edits and local file creation.

**Phase 2 — only after phase 1 attribution**

1. **Server transaction and ACK batching.**

   Add an optional batch-ACK API with fallback to individual ACKs. Validate every ACK, update pins, and run GC within one `FULL` transaction. Reply only after commit.

   The client may send only revisions whose filesystem effects and Applied records are durable. Batch retries must remain idempotent, and an invalid batch must have defined atomic failure behavior.

   Multi-file batches help clone and bursts. A single-file edit still needs source and receiver ACKs at different times; batching alone cannot eliminate both commits.

   First investigate safe no-op ACK avoidance and manifest SQL overhead. Group commit can amortize concurrent operations without changing durability, but adds a bounded scheduling delay and offers little help to strictly sequential traffic.

2. **Client group barriers for clone/bursts.**

   Bound a batch by bytes and count. Persist all Prepared intents together, sync target files and changed directories, then persist all Applied transitions together before sending ACKs. Preserve per-file recovery if interrupted midway.

   Do not collect an entire vault’s contents in memory.

3. **Incremental manifests or combined exchange.**

   This requires a protocol change. The current cursor does not support incremental fetch. Any replacement must retain outstanding offers, tombstone delivery, reconnect/reset behavior, offline bases, and submission replay pins.

4. **Delta metadata journal if snapshot serialization/compaction dominates.**

   Append atomic mutation records for changed file/pending entries and applied-event updates. Checkpoint periodically into a current-state snapshot, then retire old segments durably.

   Recovery remains streaming and bounded. This is justified by measured serialization/write amplification, not assumed necessary for 100 files.

Whole-file base64 transfer is unlikely to explain localhost latency for an 8 KiB one-byte edit. Consider chunked/resumable transfer only when larger-file or WAN measurements establish its cost.

**Durability comparisons**

Maintain three distinct claims:

- **Process-crash recovery:** termination while the OS and storage remain running.
- **Sudden power-loss durability:** acknowledged effects survive loss of volatile caches, subject to filesystem/device guarantees.
- **Interrupted network transfer:** incomplete data cannot advance state or trigger ACK; retries preserve identity and pins. This does not inherently require saving every partially received byte.

The existing tests mainly exercise replay and constructed process-recovery states, not power cuts.

Keep strict durability as the default throughout optimization. Only if measurement shows remaining barriers prevent the target, evaluate explicitly labelled alternatives such as process-crash-only or bounded-window group sync. State which successful operations may be lost after power failure. Do not change SQLite to `NORMAL`, omit directory syncs, or acknowledge before durable application under an unqualified “optimization.”

**Instrumentation and benchmark handoff**

Wait for the independent profiler to finish before Luna benchmarks. Add aggregate phase timing and counters without synchronous logging on the hot path:

- scan traversal, identity lookup, bytes read, hashing;
- serialization, journal bytes, append/write, file sync, directory sync, compaction;
- submit, manifest, download, ACK;
- server transaction/commit time separately from total HTTP time;
- preparation/rebase, target writes, index-event persistence;
- watcher/debounce delay separately from explicit `Sync`.

Nested timings must avoid double-counting HTTP wait and server commit.

Run the unchanged baseline workload first, then one change at a time:

| Workload | Purpose |
|---|---|
| Existing 100 × 8 KiB, hot-file/round-robin, 100 edits, 3 repetitions | Direct baseline comparison |
| 1,000 and 10,000 × 8 KiB | Scan and metadata scaling |
| Repeated no-op sync | Unnecessary reads, writes, and transactions |
| Managed Update versus external write + Sync versus Run | Separate optimization paths and debounce |
| 10/100-file bursts; nested directories | Batch behavior and directory costs |
| Clone, restart mid-clone, offline convergence | Initialization and recovery costs |
| Representative larger notes/binaries | Active-buffer and transfer behavior |
| Long edit sequence crossing many compactions | Bounded disk, RAM, recovery time |

Retain Git default as the user-visible baseline and disclose its different durability. Add a separately configured Git durability comparison, verify actual sync behavior on the installed Git version, and explain remaining semantic differences. Equal configuration labels or sync counts alone do not establish parity.

For storage, report combined-client logical and allocated metadata at steady state, peak before compaction, peak during compaction, and after quiescence. The current harness samples before deferred `Close`; do not hide journal growth with a special benchmark-only cleanup. Preserve the existing RSS accounting limitations.

Suggested targets, all provisional:

- Phase 1: **at least 5× improvement**, aiming below **150 ms median / 250 ms p95** for the original workload.
- Final same-host objective: **within 1.5× Git median**, approximately **60–65 ms**, with p95 within 2×.
- Original-corpus metadata: aim below **25% of Git after GC when quiescent**, and below **50% during normal steady operation**, including both clients.
- No growth proportional to lifetime edits. Publish temporary compaction peaks separately.
- Clone should improve substantially, but set its absolute target after separating per-file client barriers from server commits.

If latency misses the objective, quantify the largest remaining contributor: strict local durability, server commit/pin lifecycle, full reconciliation, RTT, or transfer. Do not attribute the floor to “crash recovery” as one undifferentiated requirement.

**Required risk tests**

Retain all current client/server recovery tests. Add:

- Fault injection around every journal append/sync, filesystem replacement/removal, Applied persistence, ACK, and cleanup boundary.
- Short writes, disk-full, sync failures, torn headers/payloads/checksums, invalid lengths, interior corruption, and repeated reopen after tail repair.
- Every compaction/migration boundary, orphan temporary files, descriptor replacement failure, and preservation of the latest durable state.
- Lost submit response followed by a newer edit; lost ACK response; newer server revision while replaying an old Applied record.
- External edit/delete/recreation after preparation and after application, including same-size edits with preserved timestamps.
- Rename interruption, edited source/destination, occupied recovery copy, cross-directory rename, and live replacement sharing a tombstone’s path.
- Stable index checkpoints across restart, event coalescing, overflow/rescan, compaction, and stale acknowledgements.
- Partial clone with concurrent remote edits and locally created files; never upload false deletes for missing downloads.
- Watcher overflow, events during sync, atomic-save rename bursts, directory moves, and full-scan fallback.
- Long-running compaction cycles proving bounded disk and no retained historical snapshots in RAM.
- Separate power-loss fault-model or disposable-VM tests. Killing a process alone does not validate power-loss guarantees.

Run focused recovery tests, then `go test ./...` and appropriate race checks. No `obsidian-query` changes or merge work.

For the plugin, later port the proven checkpoint-combining and event-routing logic and consume compatible server improvements. Its Obsidian adapter does not expose Go’s file/directory fsync primitives, so it needs an explicit storage-capability contract and desktop/mobile recovery validation before adopting the same journal guarantees.
