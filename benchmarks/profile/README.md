# Warm sync profile

Runs deterministic round-robin Gray-code checkbox edits after source enrollment and receiver clone have completed. Each edit records note-write, source `Client.Sync`, receiver `Client.Sync`, and total wall time separately. The server is a separate process. `strace -f -ttt -T -yy` records client and server calls to separate files; raw traces are retained outside the repository by default.

From the repository root:

```sh
/home/naseer/.gobrew/current/bin/go run ./benchmarks/profile -files 10 -size 8192 -edits 20
python3 benchmarks/profile/parse.py /tmp/sefo-profile-<printed-suffix>
```

Use the exact `trace_directory` printed by the run. For the expanded workload use `-files 100 -size 8192 -edits 20 -out /tmp/sefo-profile-100`. `edits.jsonl` contains per-edit wall timings measured while tracing is enabled; `summary.json` records their median/p95 along with total syscall counts/durations and per-edit syscall overlap. `markers.log` gives Unix epoch nanosecond warm-window boundaries; the parser correlates these with strace epoch timestamps. Client syncs are split into state temporary-file fsyncs, client-directory fsyncs, and managed-note temporary-file fsyncs. Review the `sqlite_fsync/fdatasync` values and raw traces for server WAL/database paths.

Tracing adds overhead and the client/server trace windows can overlap. The parser reports syscall interval overlap and raw per-process duration totals; do not sum client and server times as elapsed latency or divide overlapping totals by warm wall time. The difference between sync wall time and identified sync calls contains hashing, JSON, HTTP, merge/database work, scheduling, and trace effects. A `state.json` fsync path may be represented by the temporary file descriptor used for atomic replacement; inspect raw `openat`/`rename` context if an fd path does not name the final state file. SQLite WAL file naming varies; inspect `-yy` paths and classify anonymous/unmatched descriptors from the raw trace rather than assuming every unmatched fsync is SQLite.

The run uses only synthetic notes and a fixed local token. Temporary vault and server data are removed on exit. Trace directory contains only syscall metadata and synthetic content paths, not user vault contents. This profiler does not produce an untraced timing comparison; compare its traced wall values only qualitatively with the published benchmark, whose raw results remain unchanged.
