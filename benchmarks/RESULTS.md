# Measured Sefo and Git results

Measured 2026-12-01T05:52:33.119473821Z on AMD Ryzen 5 3600 6-Core Processor, linux/amd64, go1.24.0, git version 2.43.0, filesystem type=0xef53.

Corpus: 100 notes × 8192 bytes. Each workload contains 100 one-byte checkbox edits per repetition, with 3 fresh-process repetitions. Latency statistics pool all repetitions. Disk figures total both clients and use the median final footprint across repetitions.

**Sefo substantially reduces client metadata storage, but this implementation is slower than immediate Git synchronization. These measurements do not establish a RAM advantage.**

## Two replica sync latency

| Workload | Sefo median | Git median | Sefo p95 | Git p95 | Sefo slowdown |
| --- | ---: | ---: | ---: | ---: | ---: |
| hot-file | 789.57 ms | 40.99 ms | 1053.90 ms | 49.24 ms | 19.3× |
| round-robin | 813.83 ms | 42.36 ms | 1033.33 ms | 49.37 ms | 19.2× |

Each sample includes saving the source file, server synchronization, and receiver materialization. Sefo explicitly syncs files, directories, and SQLite transactions for crash recovery; Git uses its default durability behavior. Plugin debounce, WAN delay, and mobile suspension are excluded. The benchmark ran on a shared development machine, not controlled hardware.

## Client disk footprint

| Workload | Sefo metadata | Git metadata after GC | Metadata reduction | Sefo total files | Git total files after GC |
| --- | ---: | ---: | ---: | ---: | ---: |
| hot-file | 60.8 KiB | 1180.7 KiB | 94.9% | 1.62 MiB | 2.72 MiB |
| round-robin | 62.1 KiB | 1145.0 KiB | 94.6% | 1.62 MiB | 2.68 MiB |

Logical lengths above exclude directory lengths. Both replicas contain the same 1,600 KiB of note payload, so metadata savings are larger than the reduction in total footprint. Git retains all reachable history after GC. Both clients run explicit GC after editing, and cloning uses `--no-local` to avoid hardlinks.

| Workload | Sefo allocated metadata | Git allocated metadata after GC | Sefo server files |
| --- | ---: | ---: | ---: |
| hot-file | 72 KiB | 1492 KiB | 4.98 MiB |
| round-robin | 72 KiB | 1456 KiB | 4.99 MiB |

Allocated bytes include directories and depend on the filesystem. Sefo server SQLite/WAL files are infrastructure storage, excluded from client figures; freed SQLite pages remain reusable without necessarily shrinking the file.

## Initial receiver clone

| Workload | Sefo | Git |
| --- | ---: | ---: |
| hot-file | 24.04 s | 0.113 s |
| round-robin | 24.33 s | 0.101 s |

## RAM accounting

| Workload | Sefo trial process peak | Git trial harness peak | Largest Git command peak |
| --- | ---: | ---: | ---: |
| hot-file | 16.54 MiB | 15.07 MiB | 8.70 MiB |
| round-robin | 16.37 MiB | 14.62 MiB | 8.32 MiB |

Sefo trial RSS includes the Go harness and two in-process clients, excluding its separate server. Git trial harness RSS and child-command RSS have different boundaries, and the command field is a maximum rather than the sum of simultaneous processes. Do not add these peaks or treat them as a direct product RAM comparison. No reduction in actual Obsidian application RAM is demonstrated.

## Reproduce

```sh
go run ./benchmarks -files 100 -size 8192 -edits 100 -repetitions 3 -out benchmarks/results.json
python3 benchmarks/report.py benchmarks/results.json
```

See [methodology](README.md) and [raw measurements](results.json). Further performance work should batch durable journal writes and clone transactions while retaining the tested recovery guarantees.
