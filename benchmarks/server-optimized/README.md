# Server-optimized sync latency and storage report

## Provenance and method

Server-optimized source commit: `55cb340afe28e55ed323cb295ed9ad6022f95932`. Formal raw output and stderr progress log are [`results.json`](results.json) and [`run.log`](run.log). The exact command was `/home/naseer/.gobrew/current/bin/go run ./benchmarks -files 100 -size 8192 -edits 100 -repetitions 3 -out benchmarks/server-optimized/results.json`. The source tree was clean before measurement.

The comparison uses the existing original results, existing client-only results, and this server-optimized run, all at 100 files × 8,192 bytes × 100 edits × 3 repetitions. For every dataset, the table reports the median of the three per-repetition p50s and p95s (same method as the client-only report); p95 is not a pooled percentile over 300 edits. Client disk and metadata are totals across both clients. Logical and allocated bytes are separate. Allocated bytes include directories and depend on filesystem allocation.

## Untraced formal matrix

| Scenario | Tool | Original p50 / p95 ms | Client-only p50 / p95 ms | Server-optimized p50 / p95 ms | New clone ms | Payload logical / allocated B (both clients) | Metadata logical / allocated B (both clients) | Harness peak RSS B | Git child peak RSS B |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hot file | sefo | 791.6 / 1007.6 | 411.1 / 568.7 | 366.7 / 631.9 | 10777.1 | 1,638,400 / 1,646,592 | 213,402 / 253,952 | 17,129,472 | 0 |
| Hot file | git | 41.0 / 49.1 | 42.0 / 50.2 | 42.1 / 52.8 | 104.9 | 1,638,400 / 1,646,592 | 1,204,567 / 1,519,616 | 15,314,944 | 8,876,032 |
| Round robin | sefo | 814.6 / 1033.3 | 403.4 / 609.0 | 366.6 / 620.1 | 10695.9 | 1,638,400 / 1,646,592 | 216,174 / 245,760 | 17,285,120 | 0 |
| Round robin | git | 42.7 / 49.6 | 43.3 / 50.3 | 43.2 / 50.8 | 92.1 | 1,638,400 / 1,646,592 | 1,172,291 / 1,490,944 | 15,253,504 | 8,626,176 |

RSS boundaries differ: Sefo is the benchmark Go process with its two in-process clients and excludes the separate server; Git harness RSS is shown alongside the largest single Git child high-water RSS. These are not a direct production-client RAM comparison. Server SQLite/WAL storage is separate in the raw JSON and is not included in both-client metadata.

## Traced warm profile

The separate traced 100-file, 8,192-byte, 20-edit run is in `/tmp/sefo-profile-server-optimized`; its run log is [`profile-run.log`](profile-run.log), parsed summary [`profile-summary.json`](profile-summary.json), and raw syscall traces remain outside the repository. Tracing changes timings; do not compare these traced wall times directly with the formal untraced matrix.

Client syscall counts and interval durations within warm edit windows (median per edit):
- `client_directory_fsync`: 2 calls/edit; 21.608 ms/edit
- `client_note_file_fsync`: 1 calls/edit; 7.931 ms/edit
- `client_state_file_fsync`: 7 calls/edit; 145.324 ms/edit
- `note_fsync`: 1 calls/edit; 0.134 ms/edit

Server syscall counts and interval durations within warm edit windows (median per edit):
- `sqlite_fsync`: 3 calls/edit; 77.927 ms/edit

In this run, client state-file barriers account for 7 fsync calls per warm edit at the median; SQLite accounts for 3 fsync calls per edit. Client and server syscall intervals overlap while requests are in flight, so these durations are diagnostic wall intervals and must not be added as elapsed-time shares. All-run totals include enrollment/clone and are intentionally omitted from the per-edit figures. Other unclassified client/server barriers are shown separately above.

Traced wall timing (warm edits only): median total `573.097 ms`, p95 `643.383 ms`; source sync median `360.334 ms`, receiver sync median `217.980 ms`.

## Storage-barrier ablations

These sequential diagnostics are UNSAFE and not equivalent reliability. Client-off replaces client `f.Sync()` and `d.Sync()` calls in temporary Go overlay copies of `client/client.go` and `client/state_store.go` with `nil`, disabling client file and directory fsyncs while retaining writes, rename/state transitions, retry/frozen/journal logic, and final hash verification. Server-off changes only `synchronous(FULL)` to `synchronous(OFF)` in a temporary overlay of `internal/server/server.go`. Git retains its normal fsync behavior. Skipping these flushes loses sudden-power-loss guarantees; no fault-robustness claim applies. Exact token replacements, counts, and hashes are in each configuration's `overlay-manifest.json`; reproduction is [`diagnostics/run.py`](diagnostics/run.py).

| Configuration | Scenario/tool | p50 / p95 ms (median across 3 repetition summaries) | Sefo metadata logical / allocated B (both clients) | Server storage logical / allocated B |
|---|---|---:|---:|---:|
| full-durability | hot-file/sefo | 431.2 / 634.0 | 213,388 / 253,952 | 5,222,096 / 5,230,592 |
| full-durability | hot-file/git | 42.7 / 51.9 | 1,009,926 / 1,323,008 | 0 / 0 |
| full-durability | round-robin/sefo | 405.6 / 536.7 | 213,938 / 253,952 | 5,222,096 / 5,226,496 |
| full-durability | round-robin/git | 44.8 / 52.3 | 1,015,774 / 1,323,008 | 0 / 0 |
| client-fsync-omitted | hot-file/sefo | 99.9 / 185.3 | 213,388 / 237,568 | 5,222,096 / 5,230,592 |
| client-fsync-omitted | hot-file/git | 42.2 / 48.3 | 1,010,008 / 1,323,008 | 0 / 0 |
| client-fsync-omitted | round-robin/sefo | 102.8 / 214.6 | 213,938 / 237,568 | 5,222,096 / 5,230,592 |
| client-fsync-omitted | round-robin/git | 46.4 / 51.2 | 1,015,897 / 1,323,008 | 0 / 0 |
| server-synchronous-off | hot-file/sefo | 276.4 / 450.6 | 213,388 / 253,952 | 5,222,096 / 5,226,496 |
| server-synchronous-off | hot-file/git | 43.1 / 50.6 | 1,009,936 / 1,323,008 | 0 / 0 |
| server-synchronous-off | round-robin/sefo | 284.8 / 446.5 | 213,938 / 253,952 | 5,222,096 / 5,226,496 |
| server-synchronous-off | round-robin/git | 44.0 / 50.2 | 1,016,132 / 1,323,008 | 0 / 0 |
| both-fsync-omitted-and-synchronous-off | hot-file/sefo | 24.6 / 29.8 | 213,388 / 237,568 | 5,222,096 / 5,226,496 |
| both-fsync-omitted-and-synchronous-off | hot-file/git | 43.0 / 46.7 | 1,009,908 / 1,323,008 | 0 / 0 |
| both-fsync-omitted-and-synchronous-off | round-robin/sefo | 29.1 / 31.7 | 213,938 / 237,568 | 5,222,096 / 5,226,496 |
| both-fsync-omitted-and-synchronous-off | round-robin/git | 44.7 / 48.9 | 1,016,582 / 1,323,008 | 0 / 0 |

Interpret ablation differences as estimates of the removed storage-barrier cost on this host and workload. Remaining latency still includes hashing, JSON, HTTP, merge/database work, scheduling, and other filesystem operations; it is not all hashing. Logical and allocated sizes are reported directly because flush behavior may affect allocation or SQLite files. Git rows serve as the unchanged control.

## Correction and overlay validation

The client-off and both-off raw results were rerun on 2026-12-01 after finding that the original overlays omitted the `d.Sync()` replacement in `client/client.go`. The corrected manifests now disable five client `File.Sync` sites: two `f.Sync()` occurrences and one `d.Sync()` occurrence in `client/client.go`, plus two `f.Sync()` occurrences in `client/state_store.go`. This includes state, note, and directory barriers. The `func (c *Client) Sync(...)` method is unchanged. The combined config also changes SQLite `synchronous(FULL)` to `OFF`. Source revision remains the recorded `source.txt` commit; the run script checks production source changes against that revision. The concise machine-readable validation is [`diagnostics/validation.json`](diagnostics/validation.json).

A separate five-edit both-off profile was built with the same overlay at 100 files × 8,192 bytes. Its marked warm windows contain zero client fsync/fdatasync calls and zero SQLite fsync/fdatasync calls. Four server fsyncs remain in the full trace, all before the first warm window: three on `sefo.db-journal`/`sefo.db` during enrollment and initial clone, and one on the server directory. The unchanged formal profile above was compiled without an overlay and retains its ordinary client note/state/directory barriers; its counts are not evidence about the both-off variant. These diagnostics omit storage barriers and do not provide equivalent durability or fault safety.

## Limits and fastest measured case

This is a synthetic localhost workload with explicitly synchronized source and receiver; it does not measure WAN, mobile suspension, plugin debounce, Obsidian editor load, or controlled hardware load. Three repetitions are noisy evidence, not a production-scale guarantee. Hash verification remains enabled in the unsafe variants, but their fault behavior was not tested. The fastest measured reliable configuration is identified by the formal p50/p95 table; the unsafe ablations are diagnostic-only and should not be presented as a shippable speed result.
