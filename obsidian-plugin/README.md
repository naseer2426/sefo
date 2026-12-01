# Sefo Sync for Obsidian

This plugin connects a vault to a Sefo server. Install by copying `manifest.json` and `main.js` into `<vault>/.obsidian/plugins/sefo-sync/`, then enable **Sefo Sync** in Community plugins. Build `main.js` with `npm ci && npm run build` from this directory. The plugin is marked mobile compatible and reads/writes vault content through Obsidian's Vault and adapter APIs; it does not use Node filesystem APIs.

In plugin settings enter the server base URL (without a trailing path), bearer token, and vault ID. Keep the token private. Use **Sync now** to reconcile. The plugin sends the websocket token only as the first JSON message after connecting, never in the URL. Local create and modify events are debounced for 700 ms. Initialization waits for Obsidian layout readiness. It also reconciles every 30 seconds, since websocket hints are disposable.

## Existing vault and recovery

A vault with no files adopts remote files and then synchronizes local files. If remote content should win, enable the plugin in an empty vault first. On an existing vault, matching remote paths are reconciled; unmatched local files are uploaded as new files. State and bounded frozen submissions live in `.sefo/state.json`; back up this file with your vault, and do not edit it manually. A frozen request is saved before send and retried after restart. Local application and state metadata are persisted before ACK.

The client stores file IDs, revisions, hashes, sequence counters, cursor, and bounded frozen submissions: 16 MiB per file and 64 MiB total pending. State is bound to the normalized server URL and vault ID and uses temporary and backup checkpoints. `.git`, `.sefo`, and `.obsidian` workspace data are excluded. Unsafe portable paths are skipped and shown in plugin status.

## Current limitations

The server owns merge behavior. The plugin uses a conservative line-level rebase inside Obsidian's synchronous `Vault.process` callback; ambiguous text overlaps preserve local lines. This does not implement the server's disjoint-line or frontmatter merge algorithm, and falls back to preserving local whole-file content when line structure differs. Binary conflicts resolve automatically: if the local bytes still match the captured base, the canonical server bytes replace them; intervening local edits are retained and submitted against the resulting revision. The Vault API has no atomic binary compare-and-swap, so a narrow external-write race remains. No manual decision blocks synchronization. A remote delete with intervening local edits preserves and resubmits those edits. Exceptional rename recovery retains at most one hidden recovery copy per affected path. Stable file IDs are retained on tracked renames and tombstone recreation. Keep a backup before first connecting important vaults.

## Container publishing

The GitHub Actions workflow publishes `ghcr.io/naseer2426/sefo-server` on pushes to `main`, `v*` version tags, or manual runs; pull requests only run checks. It uses the repository's `GITHUB_TOKEN` and builds amd64 and arm64 images. Set the GHCR package visibility to **Public** in the package settings if unauthenticated deployments should pull it. The container requires `SEFO_TOKEN` and should mount persistent storage at `/data`.
