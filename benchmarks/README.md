# Sefo versus Git benchmark

The harness compares two replicas of the same generated Markdown corpus and checks final SHA-256 hashes. Every file revision toggles exactly one checkbox byte; other note bytes remain unchanged. Gray-code task states produce distinct versions without turning the workload into whole-file rewrites. Round-robin edits advance each note's own revision independently.

## Reproduce

Requires Go 1.24 or newer, Git, and `/usr/bin/time` on Linux:

```sh
go run ./benchmarks -files 100 -size 8192 -edits 100 -repetitions 3 -out benchmarks/results.json
```

The output records all raw per-edit latencies, median/p95/mean, source enrollment and receiver clone timing, logical/allocated disk usage, process RSS, tool versions, CPU, and filesystem type. Each tool/scenario/repetition uses a fresh worker process and temporary directories, which are removed afterward. The SQLite server is a separate child process excluded from client RSS. Latency measurements are wall-clock values and include filesystem work.

The `hot-file` workload repeatedly updates one note. `round-robin` updates successive notes. Both tools receive identical bytes in identical order. The default 8 KiB notes contain 64 tasks and deterministic stable text. Tests verify that successive generated versions differ by one checkbox byte.

## Sync and disk accounting

Sefo saves a changed source note, calls `Sync` on the source, then calls `Sync` on the receiver. This measures explicit two-replica synchronization, including reconciliation and crash-recovery writes, rather than plugin debounce or background notification latency. The Go watcher has a separate integration test. Plugin/mobile performance is not measured.

Git saves the same note, stages it, creates a commit, pushes to a separate local bare repository, and pulls on the receiver. All commands disable automatic GC, automatic maintenance, and signing. The receiver uses `clone --no-local`, preventing hardlinks to the server's objects. After all edits, both clients run normal `git gc --prune=now`; reachable history remains. Results show both pre-GC and post-GC metadata, so comparison does not depend on loose-object inflation. The bare server is excluded from client disk usage.

Disk values total **both clients**, with payload separate from `.sefo` or `.git` metadata. Logical bytes count regular-file lengths. Allocated bytes count filesystem blocks for files and directories; results depend on filesystem allocation. Sefo server SQLite/WAL storage is reported separately, without treating reclaimed SQLite pages as a smaller physical file. Source enrollment is timed for Sefo; the Git source-enrollment field is zero/unmeasured. Receiver clone times are measured for both.

## Memory and interpretation

`PeakClientRSSBytes` is kernel high-water RSS for the trial's Go process, including the harness and two in-process client objects. `GitChildPeakRSSBytes` is the largest Git command's high-water RSS from `/usr/bin/time`; it is not the sum of concurrently running child processes. Git's Go harness RSS is also recorded. These boundaries differ: do not claim that a lower metadata size proves lower RAM or that the fields are a direct production client RAM comparison. Sefo's server process is excluded.

The benchmark runs on localhost with a synthetic corpus on a shared development machine. It does not model WAN, mobile suspension, Obsidian editor load, or controlled hardware load. Sefo explicitly syncs files/directories and SQLite transactions for crash recovery; default Git commands have different fsync behavior. These differences are part of the measured implementations, not a proof of algorithmic superiority. Three repetitions show variation but do not establish production-scale performance.

Report faster/slower outcomes and storage/RAM limitations honestly. `results.json` is raw output; the accompanying report summarizes measurements without extrapolating to arbitrary vaults.
