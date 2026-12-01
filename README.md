# sefo

Sync Engine For One synchronizes a plain-file Obsidian vault across devices and Go services. It contains a Go server with embedded SQLite, a reusable Go client, an Obsidian plugin, and reproducible Git comparison benchmarks.

This is an initial implementation. Automated tests cover offline edits, conflict convergence, retry idempotence, deletion/recreation, filename collisions, rename recovery, crash journals, indexing checkpoints, and live Go-client synchronization. The plugin has mocked-vault tests; it still needs testing inside desktop and mobile Obsidian before migrating an irreplaceable vault.

## Run the server

The server needs no external database. It requires a bearer token and persistent storage. Use HTTPS through your reverse proxy when connecting across machines.

```sh
export SEFO_TOKEN='<your token>'
docker compose up -d
```

Compose uses `ghcr.io/naseer2426/sefo-server:latest`, persists `/data`, and publishes port 8080 on loopback for a reverse proxy. To build locally:

```sh
docker build -t sefo-server .
docker run --rm -p 127.0.0.1:8080:8080 \
  -e SEFO_TOKEN -v sefo-data:/data sefo-server
```

| Variable | Purpose |
| --- | --- |
| `SEFO_TOKEN` | Required shared bearer token; never put it in a URL |
| `SEFO_DATA_DIR` | Persistent directory; defaults to `./data` outside Docker and `/data` inside |
| `SEFO_ADDR` | HTTP listen address; default `:8080` |
| `SEFO_ALLOWED_ORIGINS` | Optional comma-separated additional exact browser origins |

The default browser origins are `app://obsidian.md` and HTTP loopback development origins. `/healthz` is public; vault operations require authentication, including WebSocket first-frame authentication for browser clients. Vault IDs isolate stored files; one shared token grants access to all vaults on that server. There is no end-to-end encryption: the server reads note contents to merge them.

Back up SQLite using its online backup facilities or stop the server before copying the whole data directory. Copying only the main database during writes can miss data in its WAL. Do not share one data directory between multiple server processes.

## Container publishing

GitHub Actions runs Go race tests and the plugin's typecheck, tests, and build. On successful pushes to `main`, version tags, or manual runs, it builds Linux amd64/arm64 images and publishes to `ghcr.io/naseer2426/sefo-server` using `GITHUB_TOKEN`. Pull requests never publish. Tags include `latest` on the default branch, the version tag, and the commit SHA.

After the first successful publication, set the package's visibility to **Public** in GitHub Packages settings to enable anonymous pulls. GitHub's registry does not automatically make a new package public merely because its source repository is public. No Docker Hub credentials are needed. The image contains an OCI source label linking it to this repository.

## Use the Go client

```go
replica, err := client.Open(ctx, client.Config{
    ServerURL: "https://sefo.example.com",
    Token: token,
    VaultID: "personal",
    LocalPath: "/data/obsidian",
    AdoptExisting: true,
})
if err != nil { return err }
if _, err := replica.Sync(ctx); err != nil { return err }
go func() { err := replica.Run(ctx); /* handle terminal errors */ _ = err }()
```

`Open` opens metadata without network access. Call `Sync` for initial reconciliation; `Run` watches local directories and remote WebSocket hints, with periodic reconciliation to recover missed events. A new empty folder clones remote contents. `Clone: true` explicitly requires an empty folder. `AdoptExisting: true` enrolls existing files; files at remote paths are treated as edits based on the offered revision. Adoption cannot infer older common ancestry.

`Update` and `Mutate` coordinate read/modify/write callbacks with incoming sync. `Delete` coordinates deletion. They save locally before attempting network synchronization and return an error if the server acknowledgement fails. `Flush` reconciles pending changes, including ordinary filesystem edits. `DiffRemote` compares local contents to the current remote manifest without applying changes.

For indexing, consume `ChangesSince(checkpoint)` and persist a database checkpoint in the same transaction as index changes. Call `AcknowledgeThrough(checkpoint)` only after committing. `WithSnapshot` prevents managed writes and downloads while the indexer reads files and commits its checkpoint. A `rescan` action requires rebuilding the index. Repeated edits to the same unchanged path coalesce to its latest state; there is no need to index intermediate checkbox versions.

See [client documentation](client/README.md), [wire protocol](protocol/README.md), and [plugin installation](obsidian-plugin/README.md). `obsidian-query` remains a separate repository and uses this public module.

## Conflict handling and storage

The server serializes updates, compares their base revisions, and performs three-way merging for Markdown and plain text. Disjoint line edits are combined; incoming edits win overlapping spans. Identical changes appear once. Frontmatter conflicts choose a whole block to avoid invalid YAML. Structured files such as JSON, YAML, and canvases, binary files, or expensive/ambiguous text merges resolve as one whole version. Deletes against unseen edits preserve the edit. Known rename identity follows the file; simultaneous name collisions get deterministic alternate paths.

This guarantees eventual convergence once clients reconnect and edits stop, assuming successful storage and a functioning protocol. It does not guarantee every conflicting edit survives or that merged prose expresses the author's intent. There are no interactive conflict prompts or conflict markers.

Clients retain plain files, small per-file metadata, a bounded/coalescing index-change journal, and temporary frozen submissions/application recovery records. They do not retain a full shadow vault or permanent history. Working RAM includes active file buffers and text-merge workspace; it is not zero overhead. Files are transferred whole in v1, and startup/periodic reconciliation scans files. Native filesystem writes by unrelated processes have a small final check/write race; managed library mutations avoid that race. Run one client process per local vault folder.

The server retains current versions and referenced client bases/offers/retry results, not every intermediate edit. SQLite reuses freed pages, so deleting old versions does not necessarily shrink the database file immediately. File-identity tombstones and per-client metadata remain; abandoned client identities pin old bases until administratively removed. There is no automated device expiry in v1.

External Go-client moves preserve identity when the moved file has unchanged contents. A simultaneous external move and content rewrite may be represented as delete/create. Obsidian plugin synchronization is available while the app runs; mobile suspension requires catch-up on resume. See plugin documentation for its per-file transfer limits and binary-write limitations.

## Development and benchmarks

```sh
go test -race ./...
cd obsidian-plugin
npm ci
npm run typecheck
npm test
npm run build
```

The plugin build produces `main.js`; install it with `manifest.json` in an Obsidian vault's `.obsidian/plugins/sefo-sync/` folder.

Run the reproducible benchmark from the repository root:

```sh
go run ./benchmarks -files 100 -size 8192 -edits 200 -out benchmarks/results.json
```

The benchmark verifies final contents, times two-replica propagation, separates initial enrollment/clone, and measures client metadata before and after Git garbage collection. Server storage is separate. RSS fields have different accounting boundaries and must not be presented as a direct memory win.

The optimized implementation measures about 367 ms median two-replica sync versus Git's 42–43 ms in the included 100-note workload. This improves the original 792–815 ms result but does not meet the Git latency target. Two reusable client state slots trade more bounded metadata for fewer durability barriers: both clients use 213–216 KB logical metadata versus Git's 1.17–1.20 MB after GC, about 82% less. Initial cloning still takes about 10.7 seconds versus Git's 0.1 seconds. No RAM advantage is established.

Storage-flush diagnostics identify synchronous power-loss durability as a major cost. They are deliberately unsafe test builds, not production configuration options or equivalent-reliability speed claims. See the [optimization outcome and durability tradeoff](docs/performance-outcome.md), [current measurements](benchmarks/server-optimized/README.md), [original results](benchmarks/RESULTS.md), and [methodology](benchmarks/README.md).
