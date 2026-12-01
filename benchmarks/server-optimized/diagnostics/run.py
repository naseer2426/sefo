#!/usr/bin/env python3
"""Build and run unsafe fsync ablations over temporary Go source overlays."""
import argparse, hashlib, json, os, pathlib, subprocess, tempfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
OUT = pathlib.Path(__file__).resolve().parent
GO = "/home/naseer/.gobrew/current/bin/go"
EXPECTED = "55cb340afe28e55ed323cb295ed9ad6022f95932"
BASE = {"Files": 100, "Size": 8192, "Edits": 20, "Repetitions": 3}

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--configs", nargs="+", help="Run only named configurations")
args = parser.parse_args()
production_paths = ["client/client.go", "client/state_store.go", "internal/server/server.go"]
if subprocess.check_output(["git", "-C", str(ROOT), "diff", EXPECTED, "--", *production_paths]):
    raise SystemExit("production sources differ from the recorded benchmark revision")

# Each replacement is deliberately confined to a private Go overlay copy.
replacements = {
    "client/client.go": [("f.Sync()", "nil"), ("d.Sync()", "nil")],
    "client/state_store.go": [("f.Sync()", "nil")],
    "internal/server/server.go": [("synchronous(FULL)", "synchronous(OFF)")],
}

def make_overlay(names):
    temp = pathlib.Path(tempfile.mkdtemp(prefix="sefo-overlay-"))
    replace = {}
    manifest = {"source_commit": EXPECTED, "files": {}}
    for rel in names:
        src = ROOT / rel
        original = src.read_text()
        modified = original
        changes = []
        for old, new in replacements[rel]:
            count = modified.count(old)
            if not count:
                raise RuntimeError(f"expected token not found: {rel}: {old}")
            modified = modified.replace(old, new)
            changes.append({"replacement": f"{old} -> {new}", "occurrences": count})
        dst = temp / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(modified)
        replace[str(src)] = str(dst)
        manifest["files"][rel] = {"replacements": changes,
                                  "original_sha256": hashlib.sha256(original.encode()).hexdigest(),
                                  "overlay_sha256": hashlib.sha256(modified.encode()).hexdigest()}
    overlay = temp / "overlay.json"
    overlay.write_text(json.dumps({"Replace": replace}, indent=2) + "\n")
    return temp, overlay, manifest

configs = [
    ("full-durability", [], "Full client and SQLite durability"),
    ("client-fsync-omitted", ["client/client.go", "client/state_store.go"], "Client file and directory fsync omitted; writes, renames, state transitions, hashing, and verification retained"),
    ("server-synchronous-off", ["internal/server/server.go"], "SQLite synchronous FULL changed to OFF; WAL/journal mode and application logic retained"),
    ("both-fsync-omitted-and-synchronous-off", list(replacements), "Both client barriers and SQLite synchronous FULL omitted"),
]

for name, files, description in configs:
    if args.configs and name not in args.configs:
        continue
    print(f"[{name}] building", flush=True)
    if files:
        temp, overlay, manifest = make_overlay(files)
    else:
        temp = pathlib.Path(tempfile.mkdtemp(prefix="sefo-overlay-full-"))
        overlay = None
        manifest = {"source_commit": EXPECTED, "files": {}}
    config_dir = OUT / name
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / "overlay-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    binary = temp / "benchmark"
    cmd = [GO, "build"]
    if overlay:
        cmd += ["-overlay", str(overlay)]
    cmd += ["-o", str(binary), "./benchmarks"]
    with (config_dir / "build.log").open("w") as log:
        subprocess.run(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
    out = config_dir / "results.json"
    run = [str(binary), "-files", str(BASE["Files"]), "-size", str(BASE["Size"]),
           "-edits", str(BASE["Edits"]), "-repetitions", str(BASE["Repetitions"]), "-out", str(out)]
    (config_dir / "description.txt").write_text(
        "UNSAFE DIAGNOSTIC ONLY. Not equivalent reliability; skipped flushes remove sudden-power-loss guarantees.\n"
        + description + ".\nHash verification remains enabled; no fault-robustness claim is made.\n"
        "This isolates storage-barrier cost; remaining time includes hashing, JSON, HTTP, merge/database work, scheduling, and other filesystem operations.\n"
    )
    with (config_dir / "run.log").open("w") as log:
        subprocess.run(run, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
    print(f"[{name}] complete", flush=True)
