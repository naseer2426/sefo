#!/usr/bin/env python3
"""Summarize raw benchmark output without changing its measurements."""
import json
import statistics
import sys
from pathlib import Path

source = Path(sys.argv[1] if len(sys.argv) > 1 else 'benchmarks/results.json')
report = json.loads(source.read_text())
config = report['Config']
summary = {}
for scenario in ('hot-file', 'round-robin'):
    summary[scenario] = {}
    for tool in ('sefo', 'git'):
        samples = [s for s in report['Samples'] if s['Scenario'] == scenario and s['Tool'] == tool]
        values = sorted(v for s in samples for v in s['LatencyMillis'])
        summary[scenario][tool] = {
            'median': statistics.median(values),
            'p95': values[int((len(values) - 1) * .95 + .5)],
            'metadata': statistics.median(s['DiskAfterGC']['MetadataLogicalBytes'] for s in samples),
            'allocated': statistics.median(s['DiskAfterGC']['MetadataAllocatedBytes'] for s in samples),
            'payload': statistics.median(s['DiskAfterGC']['PayloadLogicalBytes'] for s in samples),
            'rss': max(s['PeakClientRSSBytes'] for s in samples),
            'git_rss': max(s['GitChildPeakRSSBytes'] for s in samples),
            'clone': statistics.median(s['InitialCloneMillis'] for s in samples),
            'server': statistics.median(s['ServerDisk']['MetadataLogicalBytes'] for s in samples),
        }
lines = [
    '# Measured Sefo and Git results', '',
    f"Measured {report['GeneratedAt']} on {report['CPU']}, {report['OS']}/{report['Arch']}, {report['GoVersion']}, {report['GitVersion']}, filesystem {report['Filesystem']}.", '',
    f"Corpus: {config['Files']} notes × {config['Size']} bytes. Each workload contains {config['Edits']} one-byte checkbox edits per repetition, with {config['Repetitions']} fresh-process repetitions. Latency statistics pool all repetitions. Disk figures total both clients and use the median final footprint across repetitions.", '',
    '**Sefo substantially reduces client metadata storage, but this implementation is slower than immediate Git synchronization. These measurements do not establish a RAM advantage.**', '',
    '## Two replica sync latency', '',
    '| Workload | Sefo median | Git median | Sefo p95 | Git p95 | Sefo slowdown |',
    '| --- | ---: | ---: | ---: | ---: | ---: |',
]
for scenario, tools in summary.items():
    a, b = tools['sefo'], tools['git']
    lines.append(f"| {scenario} | {a['median']:.2f} ms | {b['median']:.2f} ms | {a['p95']:.2f} ms | {b['p95']:.2f} ms | {a['median']/b['median']:.1f}× |")
lines += ['', 'Each sample includes saving the source file, server synchronization, and receiver materialization. Sefo explicitly syncs files, directories, and SQLite transactions for crash recovery; Git uses its default durability behavior. Plugin debounce, WAN delay, and mobile suspension are excluded. The benchmark ran on a shared development machine, not controlled hardware.', '',
          '## Client disk footprint', '',
          '| Workload | Sefo metadata | Git metadata after GC | Metadata reduction | Sefo total files | Git total files after GC |',
          '| --- | ---: | ---: | ---: | ---: | ---: |']
for scenario, tools in summary.items():
    a, b = tools['sefo'], tools['git']
    lines.append(f"| {scenario} | {a['metadata']/1024:.1f} KiB | {b['metadata']/1024:.1f} KiB | {100*(1-a['metadata']/b['metadata']):.1f}% | {(a['payload']+a['metadata'])/1048576:.2f} MiB | {(b['payload']+b['metadata'])/1048576:.2f} MiB |")
lines += ['', 'Logical lengths above exclude directory lengths. Both replicas contain the same 1,600 KiB of note payload, so metadata savings are larger than the reduction in total footprint. Git retains all reachable history after GC. Both clients run explicit GC after editing, and cloning uses `--no-local` to avoid hardlinks.', '',
          '| Workload | Sefo allocated metadata | Git allocated metadata after GC | Sefo server files |',
          '| --- | ---: | ---: | ---: |']
for scenario, tools in summary.items():
    a, b = tools['sefo'], tools['git']
    lines.append(f"| {scenario} | {a['allocated']/1024:.0f} KiB | {b['allocated']/1024:.0f} KiB | {a['server']/1048576:.2f} MiB |")
lines += ['', 'Allocated bytes include directories and depend on the filesystem. Sefo server SQLite/WAL files are infrastructure storage, excluded from client figures; freed SQLite pages remain reusable without necessarily shrinking the file.', '',
          '## Initial receiver clone', '', '| Workload | Sefo | Git |', '| --- | ---: | ---: |']
for scenario, tools in summary.items():
    lines.append(f"| {scenario} | {tools['sefo']['clone']/1000:.2f} s | {tools['git']['clone']/1000:.3f} s |")
lines += ['', '## RAM accounting', '',
          '| Workload | Sefo trial process peak | Git trial harness peak | Largest Git command peak |',
          '| --- | ---: | ---: | ---: |']
for scenario, tools in summary.items():
    a, b = tools['sefo'], tools['git']
    lines.append(f"| {scenario} | {a['rss']/1048576:.2f} MiB | {b['rss']/1048576:.2f} MiB | {b['git_rss']/1048576:.2f} MiB |")
lines += ['', 'Sefo trial RSS includes the Go harness and two in-process clients, excluding its separate server. Git trial harness RSS and child-command RSS have different boundaries, and the command field is a maximum rather than the sum of simultaneous processes. Do not add these peaks or treat them as a direct product RAM comparison. No reduction in actual Obsidian application RAM is demonstrated.', '',
          '## Reproduce', '', '```sh', 'go run ./benchmarks -files 100 -size 8192 -edits 100 -repetitions 3 -out benchmarks/results.json', 'python3 benchmarks/report.py benchmarks/results.json', '```', '',
          'See [methodology](README.md) and [raw measurements](results.json). Further performance work should batch durable journal writes and clone transactions while retaining the tested recovery guarantees.']
(source.parent / 'RESULTS.md').write_text('\n'.join(lines) + '\n')
(source.parent / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
print(source.parent / 'RESULTS.md')
