# Sync performance outcome

The Git latency target has not been reached with the current durability behavior. The optimized Go client and server reduce median two-replica synchronization from 792–815 ms to about 367 ms on the measured localhost workload, while Git remains at 42–43 ms. This is a 54–55% latency reduction, but Sefo remains roughly 8.5–8.7 times slower. The median of repetition p95 values is 620–632 ms for Sefo versus 51–53 ms for Git. Three repetitions on a shared machine do not establish a hard performance floor.

## Changes shipped on the performance branch

- Replace repeated metadata-file creation, rename, and directory flush with two reusable, checksummed snapshot slots. Preserve durable installation/migration, frozen-request replay, application intent, index events, and fail-closed recovery on ambiguous corruption.
- Combine response and Prepared checkpoints; combine ACK cleanup with the next required checkpoint. Remove unchanged-state saves and skip rewriting a source note when its bytes already match the canonical result.
- Build temporary path/hash indexes during reconciliation while retaining full scans and hashing for arbitrary external edits.
- Preinstall known receivers' offers inside the submission transaction and successor offers inside ACK. Preserve every outstanding offer, including the source's earlier offer. Exact duplicate ACKs do no database writes.

These changes preserve the public Go API and wire protocol. SQLite remains WAL with synchronous FULL. The TypeScript plugin has its own checkpoint implementation: it benefits from server changes, but the two-slot Go-client speedup is not a measured Obsidian plugin speedup. No production durability-off switch was added.

Both clients together use 213–216 KB logical metadata versus Git's 1.17–1.20 MB after GC, about 82% less. Allocated metadata is 246–254 KB versus 1.49–1.52 MB. Payload is 1.64 MB across both clients; the percentage metadata saving is not the percentage saving in total disk footprint. Snapshots retain current and previous state, including transient recovery payloads, rather than growing version history. A separate 300-edit sequence stayed between 213,406 and 213,434 bytes after completed syncs; that does not bound every in-flight large-file snapshot. No comparative RAM win is established.

## Which requirement costs time?

The expensive behavior is requiring protocol checkpoints, filesystem application, and server acknowledgements to reach durable storage before the next dependent action succeeds. In the separate traced warm run, each edit had a median of seven client state-file fsyncs and three SQLite fsyncs, plus note/directory barriers. Storage flush latency dominates the measured client barrier durations. Traced durations overlap and are not additive shares of the untraced 367 ms result.

To test causality, benchmark-only Go overlays omitted flushes while retaining request freezing, application records, retries, hashing, writes, renames, and final content verification. These smaller controls used the same 100 notes but 20 edits and three repetitions:

| Configuration | Hot-file median | Round-robin median |
|---|---:|---:|
| Current durability | 431 ms | 406 ms |
| Client flushes omitted, server FULL | 100 ms | 103 ms |
| Client flushes retained, server OFF | 276 ms | 285 ms |
| Both omitted | 25 ms | 29 ms |

The both-off warm trace contains no client or SQLite fsync/fdatasync calls. These are diagnostics, not supported settings: omitting flushes can lose or reorder apparently completed work after sudden power loss, and SQLite OFF is not an acceptable production replacement for FULL. Fault robustness of those builds was not established. The control is slower than the larger formal run, so compare each diagnostic with its own control rather than attributing the exact difference from 367 ms to one change. Git controls remain in the raw files.

Interrupted HTTP transfers and offline editing require replayable requests, stable identity, revision pins, and recovery state. They do not inherently require every intermediate record to be forced to physical storage synchronously. Surviving application restart, kernel crash, and sudden power loss are distinct contracts. Keeping the same state machine while removing flushes isolates much of the additional cost of the strongest contract; it does not prove that the weakened build remains safe under every failure.

## Next tradeoff

More client metadata alone will not eliminate flush latency. The reusable slots already exploit that tradeoff. To move substantially closer to Git, the next design work should specify a bounded durability window and batch client checkpoints, or negotiate managed-write acknowledgements whose durable prerequisites can be proven. Keep server content durable and preserve every dependency until the batch commits; returning success before that point changes the API's durability meaning.

Do not simply turn off fsync or change SQLite PRAGMAs. The default remains fully flushed. Default Git in this benchmark has different fsync behavior, so the current comparison does not imply equivalent power-loss guarantees. Neither the measurements nor the commit count prove that further safe optimization is impossible.

## Validation and provenance

The full Go race suite passed after the production changes, including restart/pin preservation, bounded history, successor offers, duplicate ACKs, slot corruption/migration, failed storage barriers, and existing offline/retry/index recovery tests. A Sol review found the source-offer replacement case; it is fixed and covered by a regression. The review also ran the plugin's 15 tests against a real temporary server before that pin-preservation fix. No physical power-cut or live desktop/mobile Obsidian validation was performed.

Production benchmark source: `55cb340afe28e55ed323cb295ed9ad6022f95932`. The [full report](../benchmarks/server-optimized/README.md) links raw formal results, the separate traced profile, diagnostic overlays, correction history, and reproduction commands. [Client-only results](../benchmarks/optimized/README.md) remain separate so the server improvement is attributable. The original benchmark is preserved.
