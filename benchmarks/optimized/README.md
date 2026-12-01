# Optimized sync-latency run

## Scope and method

Source revision: [`source.txt`](source.txt). The working repository was `/home/naseer/Desktop/projects/sefo`; the requested `sync-latency` subdirectory was not present. The benchmark was run untraced with the requested command and exact matrix: 100 files, 8,192 bytes each, 100 edits, three repetitions. Raw output is [`results.json`](results.json). The comparison baseline is the existing [`../results.json`](../results.json); it has the same matrix and was generated earlier on this host. The speed comparison uses only these untraced files.

Each table entry is the median across three repetitions of each repetition's per-edit p50 or p95. Times are milliseconds. Clone is the median initial receiver clone time. Metadata is logical bytes / allocated bytes across both clients after the workload. Payload is also both clients. RSS is the median process high-water mark: for Sefo this is the harness and two in-process clients, excluding the separate server; for Git it is the harness, with the largest Git-child high-water RSS shown separately. RSS boundaries differ and are not a persistent-client RAM comparison.

| Scenario | Tool | Baseline p50 / p95 | New p50 / p95 | New clone | Payload bytes | Metadata logical / allocated bytes | Harness RSS | Git child RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Hot file | Sefo | 791.6 / 1,007.6 | 411.1 / 568.7 | 10,511 | 1,638,400 | 213,402 / 253,952 | 16,998,400 | — |
| Hot file | Git | 41.0 / 49.1 | 42.0 / 50.2 | 99 | 1,638,400 | 1,213,489 / 1,531,904 | 15,622,144 | 8,773,632 |
| Round robin | Sefo | 814.6 / 1,033.3 | 403.4 / 609.0 | 11,075 | 1,638,400 | 216,174 / 249,856 | 17,321,984 | — |
| Round robin | Git | 42.7 / 49.6 | 43.3 / 50.3 | 104 | 1,638,400 | 1,172,721 / 1,490,944 | 15,396,864 | 8,724,480 |

The new Sefo p50 is lower than baseline in both scenarios, while Git's p50/p95 is close to baseline. Sefo's post-run metadata is higher than its baseline (about 213–216 KB versus 62–64 KB logical), but remains substantially below Git (about 1.17–1.21 MB logical). Allocated sizes depend on the filesystem. Git clone times are about 0.1 seconds; Sefo clone times are about 10.5–11.3 seconds. Benchmark latency includes explicit source and receiver sync, not interactive plugin behavior. Localhost and three repetitions do not establish production performance.

## Long-run metadata check

[`metadata.go`](metadata.go) is a benchmark-only harness; it changes no production code. It ran 300 hot-file edits over 100 8 KiB notes and sampled combined `.sefo` regular-file logical bytes after each source-and-receiver sync. [`metadata-300.json`](metadata-300.json) records a 213,406-byte minimum, 213,434-byte active peak and final active size, and 213,434 bytes after both clients closed. The samples had only five distinct sizes over a 28-byte range, with no growing history over this sequence.

## Traced durability profile

The separate 100-file, 20-edit profile is in `/tmp/sefo-profile-optimized`; its parsed copy is [`profile-summary.json`](profile-summary.json). Traced timings are intentionally not compared with untraced benchmark timings. Profile and benchmark both use the same deterministic corpus generator: seeded filler plus the same Gray-code checkbox content and edit order.

The client trace counted 648 state-file fsync calls (19.274 seconds total), 248 client-directory fsync calls (3.468 seconds), 120 note fsync calls (1.898 seconds), and 120 client temporary-note fsync calls (1.806 seconds). There were four other client fsyncs (0.082 seconds). `parse.py` now recognizes both `.sefo/state.0` and `.sefo/state.1` as client state files.

The server uses SQLite `synchronous(FULL)` with WAL. Its trace counted 398 SQLite fsync calls (14.485 seconds total, maximum 0.486 seconds) and two other fsyncs (0.018 seconds). The 398-call count and duration are essentially the same as the supplied baseline profile (398 calls, 13.101 seconds); this change did not relax server durability. Per-edit client and server syscall durations overlap while HTTP requests are in flight. Do not sum them as a single elapsed latency or add traced durations to untraced timings.

The benchmark's reported RSS fields retain their different process boundaries; the separate server is excluded from Sefo client RSS. Server disk is reported separately in raw JSON. Git child RSS is the largest Git command's high-water mark, not a sum of children.
