#!/usr/bin/env python3
"""Rebuild the server-optimized benchmark comparison and diagnostic summary."""
import json, pathlib, statistics, subprocess
ROOT=pathlib.Path(__file__).resolve().parents[2]
OUT=pathlib.Path(__file__).resolve().parent
SETS={"Original":ROOT/"benchmarks/results.json", "Client-only":ROOT/"benchmarks/optimized/results.json", "Server-optimized":OUT/"results.json"}
def med(xs): return statistics.median(xs)
def sample_summary(path):
 d=json.loads(path.read_text()); rows={}
 for scenario in ("hot-file","round-robin"):
  for tool in ("sefo","git"):
   ss=[s for s in d["Samples"] if s["Scenario"]==scenario and s["Tool"]==tool]
   key=(scenario,tool)
   rows[key]={
    "p50_ms":med([s["LatencySummary"]["P50Millis"] for s in ss]),
    "p95_ms":med([s["LatencySummary"]["P95Millis"] for s in ss]),
    "clone_ms":med([s["InitialCloneMillis"] for s in ss]),
    "initial_seed_sync_ms":med([s["InitialSeedSyncMillis"] for s in ss]),
    "payload_logical_bytes":med([s["DiskAfterGC"]["PayloadLogicalBytes"] for s in ss]),
    "payload_allocated_bytes":med([s["DiskAfterGC"]["PayloadAllocatedBytes"] for s in ss]),
    "metadata_logical_bytes":med([s["DiskAfterGC"]["MetadataLogicalBytes"] for s in ss]),
    "metadata_allocated_bytes":med([s["DiskAfterGC"]["MetadataAllocatedBytes"] for s in ss]),
    "harness_peak_rss_bytes":med([s["PeakClientRSSBytes"] for s in ss]),
    "git_child_peak_rss_bytes":med([s["GitChildPeakRSSBytes"] for s in ss]),
    "server_logical_bytes":med([s["ServerDisk"]["PayloadLogicalBytes"]+s["ServerDisk"]["MetadataLogicalBytes"] for s in ss]),
    "server_allocated_bytes":med([s["ServerDisk"]["PayloadAllocatedBytes"]+s["ServerDisk"]["MetadataAllocatedBytes"] for s in ss]),
   }
 return d,rows
allsets={k:sample_summary(v) for k,v in SETS.items()}
current=(OUT/"source.txt").read_text().strip()
analysis={"method":"For each scenario/tool, take each repetition's harness per-edit p50/p95, then median those three repetition summaries. This matches the client-only report method; p95 is therefore a median of repetition p95s, not a pooled 300-edit percentile.","source_revisions":{"Original":"as recorded in original benchmarks/results.json context; pre-existing file has no source SHA field","Client-only":(ROOT/"benchmarks/optimized/source.txt").read_text().strip(),"Server-optimized":current},"datasets":{}}
for label,(d,rows) in allsets.items(): analysis["datasets"][label]={"generated_at":d["GeneratedAt"],"config":d["Config"],"samples":{f"{k[0]}/{k[1]}":v for k,v in rows.items()}}
(OUT/"comparison.json").write_text(json.dumps(analysis,indent=2)+"\n")
lines=["# Server-optimized sync latency and storage report", "", "## Provenance and method", "", f"Server-optimized source commit: `{current}`. Formal raw output and stderr progress log are [`results.json`](results.json) and [`run.log`](run.log). The exact command was `/home/naseer/.gobrew/current/bin/go run ./benchmarks -files 100 -size 8192 -edits 100 -repetitions 3 -out benchmarks/server-optimized/results.json`. The source tree was clean before measurement.", "", "The comparison uses the existing original results, existing client-only results, and this server-optimized run, all at 100 files × 8,192 bytes × 100 edits × 3 repetitions. For every dataset, the table reports the median of the three per-repetition p50s and p95s (same method as the client-only report); p95 is not a pooled percentile over 300 edits. Client disk and metadata are totals across both clients. Logical and allocated bytes are separate. Allocated bytes include directories and depend on filesystem allocation.", "", "## Untraced formal matrix", "", "| Scenario | Tool | Original p50 / p95 ms | Client-only p50 / p95 ms | Server-optimized p50 / p95 ms | New clone ms | Payload logical / allocated B (both clients) | Metadata logical / allocated B (both clients) | Harness peak RSS B | Git child peak RSS B |", "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
for scenario,title in (("hot-file","Hot file"),("round-robin","Round robin")):
 for tool in ("sefo","git"):
  vals=[]
  for label in SETS:
   x=allsets[label][1][(scenario,tool)]; vals.append(f"{x['p50_ms']:.1f} / {x['p95_ms']:.1f}")
  x=allsets["Server-optimized"][1][(scenario,tool)]
  lines.append(f"| {title} | {tool} | {vals[0]} | {vals[1]} | {vals[2]} | {x['clone_ms']:.1f} | {int(x['payload_logical_bytes']):,} / {int(x['payload_allocated_bytes']):,} | {int(x['metadata_logical_bytes']):,} / {int(x['metadata_allocated_bytes']):,} | {int(x['harness_peak_rss_bytes']):,} | {int(x['git_child_peak_rss_bytes']):,} |")
lines += ["", "RSS boundaries differ: Sefo is the benchmark Go process with its two in-process clients and excludes the separate server; Git harness RSS is shown alongside the largest single Git child high-water RSS. These are not a direct production-client RAM comparison. Server SQLite/WAL storage is separate in the raw JSON and is not included in both-client metadata.", "", "## Traced warm profile", "", "The separate traced 100-file, 8,192-byte, 20-edit run is in `/tmp/sefo-profile-server-optimized`; its run log is [`profile-run.log`](profile-run.log), parsed summary [`profile-summary.json`](profile-summary.json), and raw syscall traces remain outside the repository. Tracing changes timings; do not compare these traced wall times directly with the formal untraced matrix."]
# Profile median per marker edit class counts and overlapping durations.
p= json.loads((OUT/"profile-summary.json").read_text())
for side,label in (("client_syscalls","Client"),("server_syscalls","Server")):
 classes=sorted({k for row in p["per_edit_trace_overlaps"] for k in row[side] if k.endswith("fsync") or k.endswith("fdatasync")})
 lines += ["",f"{label} syscall counts and interval durations within warm edit windows (median per edit):"]
 for cls in classes:
  cs=[row[side].get(cls,{"count":0,"seconds":0}) for row in p["per_edit_trace_overlaps"]]
  lines.append(f"- `{cls}`: {med([x['count'] for x in cs]):g} calls/edit; {med([x['seconds'] for x in cs])*1000:.3f} ms/edit")
lines += ["", "In this run, client state-file barriers account for 7 fsync calls per warm edit at the median; SQLite accounts for 3 fsync calls per edit. Client and server syscall intervals overlap while requests are in flight, so these durations are diagnostic wall intervals and must not be added as elapsed-time shares. All-run totals include enrollment/clone and are intentionally omitted from the per-edit figures. Other unclassified client/server barriers are shown separately above.", "", f"Traced wall timing (warm edits only): median total `{p['traced_wall_timing_ms']['TotalMillis']['median_ms']:.3f} ms`, p95 `{p['traced_wall_timing_ms']['TotalMillis']['p95_ms']:.3f} ms`; source sync median `{p['traced_wall_timing_ms']['SourceSyncMillis']['median_ms']:.3f} ms`, receiver sync median `{p['traced_wall_timing_ms']['ReceiverSyncMillis']['median_ms']:.3f} ms`.", "", "## Storage-barrier ablations", "", "These sequential diagnostics are UNSAFE and not equivalent reliability. Client-off replaces client `f.Sync()` and `d.Sync()` calls in temporary Go overlay copies of `client/client.go` and `client/state_store.go` with `nil`, disabling client file and directory fsyncs while retaining writes, rename/state transitions, retry/frozen/journal logic, and final hash verification. Server-off changes only `synchronous(FULL)` to `synchronous(OFF)` in a temporary overlay of `internal/server/server.go`. Git retains its normal fsync behavior. Skipping these flushes loses sudden-power-loss guarantees; no fault-robustness claim applies. Exact token replacements, counts, and hashes are in each configuration's `overlay-manifest.json`; reproduction is [`diagnostics/run.py`](diagnostics/run.py).", "", "| Configuration | Scenario/tool | p50 / p95 ms (median across 3 repetition summaries) | Sefo metadata logical / allocated B (both clients) | Server storage logical / allocated B |", "|---|---|---:|---:|---:|"]
configs=[("full-durability","full-durability"),("client-fsync-omitted","client-fsync-omitted"),("server-synchronous-off","server-synchronous-off"),("both-fsync-omitted-and-synchronous-off","both-fsync-omitted-and-synchronous-off")]
for conf,dirname in configs:
 d,rows=sample_summary(OUT/"diagnostics"/dirname/"results.json")
 for scenario,title in (("hot-file","hot-file"),("round-robin","round-robin")):
  for tool in ("sefo","git"):
   x=rows[(scenario,tool)]
   lines.append(f"| {conf} | {title}/{tool} | {x['p50_ms']:.1f} / {x['p95_ms']:.1f} | {int(x['metadata_logical_bytes']):,} / {int(x['metadata_allocated_bytes']):,} | {int(x['server_logical_bytes']):,} / {int(x['server_allocated_bytes']):,} |")
lines += ["", "Interpret ablation differences as estimates of the removed storage-barrier cost on this host and workload. Remaining latency still includes hashing, JSON, HTTP, merge/database work, scheduling, and other filesystem operations; it is not all hashing. Logical and allocated sizes are reported directly because flush behavior may affect allocation or SQLite files. Git rows serve as the unchanged control.", "", "## Correction and overlay validation", "", "The client-off and both-off raw results were rerun on 2026-12-01 after finding that the original overlays omitted the `d.Sync()` replacement in `client/client.go`. The corrected manifests now disable five client `File.Sync` sites: two `f.Sync()` occurrences and one `d.Sync()` occurrence in `client/client.go`, plus two `f.Sync()` occurrences in `client/state_store.go`. This includes state, note, and directory barriers. The `func (c *Client) Sync(...)` method is unchanged. The combined config also changes SQLite `synchronous(FULL)` to `OFF`. Source revision remains the recorded `source.txt` commit; the run script checks production source changes against that revision. The concise machine-readable validation is [`diagnostics/validation.json`](diagnostics/validation.json).", "", "A separate five-edit both-off profile was built with the same overlay at 100 files × 8,192 bytes. Its marked warm windows contain zero client fsync/fdatasync calls and zero SQLite fsync/fdatasync calls. Four server fsyncs remain in the full trace, all before the first warm window: three on `sefo.db-journal`/`sefo.db` during enrollment and initial clone, and one on the server directory. The unchanged formal profile above was compiled without an overlay and retains its ordinary client note/state/directory barriers; its counts are not evidence about the both-off variant. These diagnostics omit storage barriers and do not provide equivalent durability or fault safety.", "", "## Limits and fastest measured case", "", "This is a synthetic localhost workload with explicitly synchronized source and receiver; it does not measure WAN, mobile suspension, plugin debounce, Obsidian editor load, or controlled hardware load. Three repetitions are noisy evidence, not a production-scale guarantee. Hash verification remains enabled in the unsafe variants, but their fault behavior was not tested. The fastest measured reliable configuration is identified by the formal p50/p95 table; the unsafe ablations are diagnostic-only and should not be presented as a shippable speed result.", ""]
(OUT/"README.md").write_text("\n".join(lines))
