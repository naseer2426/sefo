import type { App, TAbstractFile, TFile } from "obsidian";
import {
  digest,
  safePath,
  type Ack,
  type FileMeta,
  type Manifest,
  type Submit,
  type Version,
} from "./protocol";
export interface Settings {
  serverURL: string;
  token: string;
  vaultID: string;
}
interface Frozen {
  submit: Submit;
  response?: Version;
  phase?: "Prepared" | "Applied";
  target?: string;
  expected?: string;
  expectedHash?: string;
}
export interface State {
  clientID: string;
  cursor: number;
  initialized: boolean;
  serverURL: string;
  vaultID: string;
  files: Record<string, FileMeta>;
  sequences: Record<string, number>;
  frozen: Record<string, Frozen>;
}
const SP = ".sefo/state.json",
  MAX_FROZEN = 64,
  MAX_SUBMIT = 16 * 1024 * 1024,
  MAX_PENDING_BYTES = 64 * 1024 * 1024;
export const emptyState = (cfg?: Settings): State => ({
  clientID: crypto.randomUUID().replace(/-/g, ""),
  cursor: 0,
  initialized: false,
  serverURL: cfg?.serverURL.replace(/\/$/, "") ?? "",
  vaultID: cfg?.vaultID ?? "",
  files: {},
  sequences: {},
  frozen: {},
});
export const encodeState = (s: State): string => JSON.stringify(s);
export function decodeState(raw: string): State {
  const s = JSON.parse(raw) as State;
  if (
    !s ||
    typeof s.clientID !== "string" ||
    !s.files ||
    !s.frozen ||
    !s.sequences
  )
    throw new Error("Invalid Sefo state");
  return s;
}
export class Engine {
  state: State;
  statusMessage = "";
  private chain = Promise.resolve();
  private stopped = false;
  private aborter = new AbortController();
  constructor(
    private app: App,
    private cfg: Settings,
    private persist: (s: State) => Promise<void>,
  ) {
    this.state = emptyState(cfg);
  }
  async stop(): Promise<void> {
    this.stopped = true;
    this.aborter.abort();
    await this.chain;
  }
  private queue<T>(fn: () => Promise<T>): Promise<T> {
    const p = this.chain.then(fn);
    this.chain = p.then(
      () => {},
      () => {},
    );
    return p;
  }
  async load(): Promise<void> {
    const url = new URL(this.cfg.serverURL);
    if (
      !["http:", "https:"].includes(url.protocol) ||
      url.username ||
      url.password ||
      url.search ||
      url.hash ||
      (url.pathname !== "/" && url.pathname !== "")
    )
      throw new Error(
        "Use a server base URL without credentials, query, or path",
      );
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(this.cfg.vaultID) || !this.cfg.token)
      throw new Error("A valid vault ID and token are required");
    const a = this.app.vault.adapter;
    let loaded: State | undefined;
    let existing = false;
    for (const p of [SP, ".sefo/state.tmp", ".sefo/state.bak"])
      if (await a.exists(p)) {
        existing = true;
        try {
          loaded = decodeState(await a.read(p));
          break;
        } catch {}
      }
    if (existing && !loaded)
      throw new Error(
        "Existing Sefo checkpoints are unreadable; refusing to reset client identity",
      );
    if (loaded) this.state = loaded;
    if (
      this.state.serverURL &&
      (this.state.serverURL.replace(/\/$/, "") !==
        this.cfg.serverURL.replace(/\/$/, "") ||
        this.state.vaultID !== this.cfg.vaultID)
    )
      throw new Error("Sefo state is bound to a different server or vault");
    this.state.serverURL = this.cfg.serverURL.replace(/\/$/, "");
    this.state.vaultID = this.cfg.vaultID;
    await this.save();
  }
  private async save(): Promise<void> {
    await this.app.vault.adapter.mkdir(".sefo").catch(() => {});
    await this.persist(structuredClone(this.state));
  }
  private url(path: string): string {
    return `${this.cfg.serverURL.replace(/\/$/, "")}/v1/vaults/${encodeURIComponent(this.cfg.vaultID)}${path}`;
  }
  private async req<T>(path: string, init?: RequestInit): Promise<T> {
    if (this.stopped) throw new Error("Engine stopped");
    const r = await fetch(this.url(path), {
      ...init,
      signal: this.aborter.signal,
      headers: {
        Authorization: `Bearer ${this.cfg.token}`,
        "Content-Type": "application/json",
        ...init?.headers,
      },
    });
    if (this.stopped) throw new Error("Engine stopped");
    if (!r.ok) throw new Error(`Sefo request failed (${r.status})`);
    return r.status === 204 ? (undefined as T) : ((await r.json()) as T);
  }
  private get(path: string): TFile | undefined {
    const x = this.app.vault.getAbstractFileByPath(path);
    return x && "extension" in x ? (x as TFile) : undefined;
  }
  private async bytes(path: string): Promise<Uint8Array | undefined> {
    const f = this.get(path);
    return f ? new Uint8Array(await this.app.vault.readBinary(f)) : undefined;
  }
  async sync(): Promise<void> {
    let more = false;
    await this.queue(async () => {
      this.statusMessage = "";
      await this.recover();
      const m = await this.req<Manifest>(
        `/manifest?client_id=${encodeURIComponent(this.state.clientID)}`,
      );
      more = !!m.more;
      if (!Number.isSafeInteger(m.cursor)) throw new Error("Unsafe cursor");
      if (!this.state.initialized) {
        const local = await this.app.vault.getFiles();
        for (const r of m.files) {
          if (!validMeta(r) || r.deleted) continue;
          const f = this.get(r.path);
          if (f) {
            const b = await this.readCurrent(f);
            this.state.files[r.id] = { ...r };
            await this.save();
            if ((await digest(buffer(b))) === r.hash)
              await this.ack({
                client_id: this.state.clientID,
                file_id: r.id,
                revision: r.revision,
              });
          } else if (local.length === 0) await this.remote(r);
        }
        this.state.initialized = true;
        await this.save();
      }
      const scan = new Set<string>();
      for (const r of m.files) {
        if (!validMeta(r)) {
          this.statusMessage = `Skipped unsupported remote path: ${r.path}`;
          continue;
        }
        scan.add(r.id);
        const known = this.state.files[r.id],
          b = await this.bytes(r.path);
        if (known && known.revision > r.revision) continue;
        if (r.deleted) {
          if (!known) {
            this.state.files[r.id] = { ...r };
            await this.save();
            await this.ack({
              client_id: this.state.clientID,
              file_id: r.id,
              revision: r.revision,
            });
            continue;
          }
          if (known.deleted && known.revision === r.revision) {
            await this.ack({
              client_id: this.state.clientID,
              file_id: r.id,
              revision: r.revision,
            });
            continue;
          }
          if (b) {
            const h = await digest(buffer(b));
            if (h !== known.hash)
              await this.submit(known.id, known.path, b, known.revision, false);
            else await this.remote(r);
          } else await this.remote(r);
          continue;
        }
        if (!known) {
          if (b) {
            const tomb = Object.values(this.state.files).find(
              (x) => x.path === r.path && x.deleted,
            );
            await this.submit(tomb?.id ?? id(), r.path, b, tomb?.revision ?? 0);
          } else await this.remote(r);
          continue;
        }
        if (known.path !== r.path) {
          await this.remote(r);
          continue;
        }
        if (b) {
          const h = await digest(buffer(b));
          if (h !== known.hash)
            await this.submit(r.id, r.path, b, known.revision);
          else if (known.revision < r.revision) await this.remote(r);
          else if (known.revision === r.revision)
            await this.ack({
              client_id: this.state.clientID,
              file_id: r.id,
              revision: r.revision,
            });
        } else if (known.revision < r.revision) await this.remote(r);
        else
          await this.submit(
            r.id,
            r.path,
            new Uint8Array(),
            known.revision,
            true,
          );
      }
      for (const f of await this.app.vault.getFiles()) {
        if (!validPath(f.path)) {
          this.statusMessage = `Skipped unsupported path: ${f.path}`;
          continue;
        }
        const known = Object.values(this.state.files).find(
          (x) => x.path === f.path && !x.deleted,
        );
        if (
          !known &&
          !Object.values(this.state.frozen).some(
            (x) => x.submit.path === f.path,
          )
        ) {
          const tomb = Object.values(this.state.files).find(
            (x) => x.path === f.path && x.deleted,
          );
          await this.submit(
            tomb?.id ?? id(),
            f.path,
            await this.readCurrent(f),
            tomb?.revision ?? 0,
          );
        }
      }
      this.state.cursor = Math.max(this.state.cursor, m.cursor);
      await this.save();
    });
    if (more && !this.stopped) await this.sync();
  }
  private async readCurrent(f: TFile): Promise<Uint8Array> {
    return new Uint8Array(await this.app.vault.readBinary(f));
  }
  async changed(f: TAbstractFile): Promise<void> {
    if (!("extension" in f) || ignored(f.path)) return;
    if (!validPath(f.path)) {
      this.statusMessage = `Skipped unsupported path: ${f.path}`;
      return;
    }
    await this.queue(async () => {
      const live = this.get(f.path);
      if (!live) return;
      const known = Object.values(this.state.files).find(
          (x) => x.path === f.path && !x.deleted,
        ),
        tomb = Object.values(this.state.files).find(
          (x) => x.path === f.path && x.deleted,
        ),
        bytes = await this.readCurrent(live);
      if (
        known &&
        (await digest(buffer(bytes))) === known.hash &&
        !this.state.frozen[known.id]
      )
        return;
      await this.submit(
        known?.id ?? tomb?.id ?? id(),
        f.path,
        bytes,
        known?.revision ?? tomb?.revision ?? 0,
      );
    });
  }

  async deleted(path: string): Promise<void> {
    const k = Object.values(this.state.files).find(
      (x) => x.path === path && !x.deleted,
    );
    if (!k) return;
    await this.queue(async () => {
      const live = this.get(path);
      if (live) {
        const b = await this.readCurrent(live);
        if ((await digest(buffer(b))) !== k.hash) {
          await this.submit(k.id, path, b, k.revision);
          return;
        }
      }
      await this.submit(k.id, path, new Uint8Array(), k.revision, true);
    });
  }
  async renamed(f: TAbstractFile, old: string): Promise<void> {
    if (!("extension" in f) || !validPath(f.path) || !validPath(old)) return;
    await this.queue(async () => {
      const k = Object.values(this.state.files).find(
        (x) => x.path === old && !x.deleted,
      );
      if (!k) {
        await this.submit(id(), f.path, await this.readCurrent(f as TFile), 0);
        return;
      }
      const oldFile = this.get(old);
      if (oldFile) {
        const b = await this.readCurrent(oldFile);
        if ((await digest(buffer(b))) !== k.hash)
          await this.submit(k.id, old, b, k.revision);
        else
          await this.submit(
            k.id,
            f.path,
            await this.readCurrent(f as TFile),
            k.revision,
          );
      } else
        await this.submit(
          k.id,
          f.path,
          await this.readCurrent(f as TFile),
          k.revision,
        );
    });
  }
  private async submit(
    fileID: string,
    path: string,
    b: Uint8Array,
    base: number,
    deleted = false,
  ): Promise<void> {
    if (!validPath(path)) return;
    let frozen = this.state.frozen[fileID];
    if (!frozen) {
      const pending = Object.values(this.state.frozen).reduce(
        (n, x) => n + decode(x.submit.content).byteLength,
        0,
      );
      if (
        Object.keys(this.state.frozen).length >= MAX_FROZEN ||
        b.byteLength > MAX_SUBMIT ||
        pending + b.byteLength > MAX_PENDING_BYTES
      )
        throw new Error(
          "Pending submissions exceed 64 requests, 16 MiB each, or 64 MiB total",
        );
      const seq = (this.state.sequences[fileID] ?? 0) + 1,
        submit: Submit = {
          client_id: this.state.clientID,
          sequence: seq,
          file_id: fileID,
          base_revision: base,
          path,
          content: toBase64(b),
          deleted,
        },
        prior = this.state.files[fileID];
      frozen = {
        submit,
        expected: prior?.path !== path ? prior?.path : undefined,
        expectedHash: prior?.path !== path ? prior?.hash : undefined,
      };
      this.state.frozen[fileID] = frozen;
      this.state.sequences[fileID] = seq;
    }
    await this.save();
    const v = await this.req<Version>("/submit", {
      method: "POST",
      body: JSON.stringify(frozen.submit),
    });
    await assertVersion(v);
    frozen.response = v;
    frozen.phase = "Prepared";
    await this.save();
    await this.finish(fileID, frozen);
  }
  private async recover(): Promise<void> {
    for (const [fid, f] of Object.entries({ ...this.state.frozen })) {
      if (!f.response) {
        await this.save();
        const v = await this.req<Version>("/submit", {
          method: "POST",
          body: JSON.stringify(f.submit),
        });
        await assertVersion(v);
        f.response = v;
        f.phase = "Prepared";
        await this.save();
      }
      await this.finish(fid, f);
    }
  }
  private async finish(fid: string, f: Frozen): Promise<void> {
    const v = f.response!;
    const base = decode(f.submit.content),
      canonical = decode(v.content),
      known = this.state.files[v.id];
    if (f.phase !== "Applied") {
      const source = f.expected ? await this.bytes(f.expected) : undefined;
      f.target = toBase64(
        source && !eq(source, base)
          ? selectRebase(v.path, base, canonical, source)
          : ((await this.apply(v, base)) ?? canonical),
      );
      f.phase = "Prepared";
      await this.save();
      await this.writeTarget(
        v.path,
        decode(f.target),
        v.deleted,
        base,
        decode(f.target),
        known?.hash,
      );
      await this.cleanOldPath(
        v.id,
        v.path,
        f.expected ?? (f.submit.path !== v.path ? f.submit.path : undefined),
        f.expectedHash ??
          (f.submit.path !== v.path ? await digest(buffer(base)) : undefined),
      );
      f.phase = "Applied";
      this.state.files[v.id] = {
        id: v.id,
        path: v.path,
        revision: v.revision,
        hash: v.hash,
        deleted: v.deleted,
      };
      await this.save();
    } else {
      this.state.files[v.id] = {
        id: v.id,
        path: v.path,
        revision: v.revision,
        hash: v.hash,
        deleted: v.deleted,
      };
      await this.save();
    }
    await this.ack({
      client_id: this.state.clientID,
      file_id: v.id,
      revision: v.revision,
    });
    delete this.state.frozen[fid];
    await this.save();
    const now = await this.bytes(v.path);
    if (now && (await digest(buffer(now))) !== v.hash)
      await this.submit(v.id, v.path, now, v.revision);
  }
  private async cleanOldPath(
    id: string,
    newPath: string,
    oldPath?: string,
    expectedHash?: string,
  ): Promise<void> {
    if (!oldPath || oldPath === newPath) return;
    const old = this.get(oldPath);
    if (!old) return;
    const b = await this.readCurrent(old),
      known = this.state.files[id],
      h = expectedHash ?? known?.hash;
    if (h && (await digest(buffer(b))) === h) await this.app.vault.delete(old);
    else await this.preserveAndLeave(oldPath, b);
  }
  private async writeTarget(
    path: string,
    target: Uint8Array,
    deleted: boolean,
    base: Uint8Array,
    canonical = target,
    expectedHash?: string,
  ): Promise<void> {
    if (!validPath(path)) throw new Error("Server returned invalid path");
    const parent = path.includes("/")
      ? path.slice(0, path.lastIndexOf("/"))
      : "";
    if (parent) await this.app.vault.createFolder(parent).catch(() => {});
    const f = this.get(path);
    if (deleted) {
      if (f) {
        const now = await this.readCurrent(f);
        if (expectedHash && (await digest(buffer(now))) === expectedHash)
          await this.app.vault.delete(f);
        else await this.preserveAndLeave(path, now);
      }
    } else if (f) await this.processWrite(f, base, canonical);
    else await this.app.vault.createBinary(path, buffer(target));
  }
  private async processWrite(
    f: TFile,
    base: Uint8Array,
    canonical: Uint8Array,
  ): Promise<void> {
    const d = new TextDecoder("utf-8", { fatal: true });
    try {
      d.decode(base);
      d.decode(canonical);
    } catch {
      const current = await this.readCurrent(f);
      if (eq(current, canonical)) return;
      const output = eq(current, base) ? canonical : current;
      if (!eq(current, output))
        await this.app.vault.modifyBinary(f, buffer(output));
      return;
    }
    await this.app.vault.process(f, (data) => {
      const local = new TextEncoder().encode(data);
      return new TextDecoder().decode(
        /\.(md|markdown|txt)$/i.test(f.path)
          ? rebase(base, canonical, local)
          : eq(local, base)
            ? canonical
            : local,
      );
    });
  }
  private async preserveAndLeave(path: string, b: Uint8Array): Promise<void> {
    const key = (await digest(buffer(new TextEncoder().encode(path)))).slice(
      0,
      24,
    );
    const target = `.sefo/recovery/${key}`;
    await this.app.vault.adapter.mkdir(".sefo/recovery").catch(() => {});
    await this.app.vault.adapter.writeBinary(target, buffer(b));
  }
  private async apply(
    v: Version,
    submitted: Uint8Array,
  ): Promise<Uint8Array | undefined> {
    const canonical = decode(v.content),
      current = await this.bytes(v.path);
    if (current && v.deleted) return current;
    if (current && !eq(current, submitted))
      return selectRebase(v.path, submitted, canonical, current);
    return undefined;
  }
  private async remote(meta: FileMeta): Promise<void> {
    if (!validMeta(meta)) return;
    const prior = this.state.files[meta.id];
    if (prior && meta.revision < prior.revision) return;
    const source = prior?.path ?? meta.path,
      before = await this.bytes(source),
      base = before ?? new Uint8Array();
    if (
      prior &&
      !prior.deleted &&
      before &&
      (await digest(buffer(before))) !== prior.hash
    ) {
      await this.submit(prior.id, source, before, prior.revision);
      return;
    }
    if (meta.deleted && !prior) {
      this.state.files[meta.id] = { ...meta };
      await this.save();
      await this.ack({
        client_id: this.state.clientID,
        file_id: meta.id,
        revision: meta.revision,
      });
      return;
    }
    const v = await this.req<Version>(
      `/files/${encodeURIComponent(meta.id)}?client_id=${encodeURIComponent(this.state.clientID)}&revision=${meta.revision}`,
    );
    await assertVersion(v);
    const incoming = decode(v.content),
      pending = Object.values(this.state.frozen).reduce(
        (n, x) => n + decode(x.submit.content).byteLength,
        0,
      );
    if (
      incoming.byteLength > MAX_SUBMIT ||
      base.byteLength > MAX_SUBMIT ||
      pending + base.byteLength > MAX_PENDING_BYTES ||
      Object.keys(this.state.frozen).length >= MAX_FROZEN
    )
      throw new Error(
        "Remote apply exceeds pending bounds (16 MiB per file, 64 requests, 64 MiB total)",
      );
    const f: Frozen = {
      submit: {
        client_id: this.state.clientID,
        sequence: 0,
        file_id: v.id,
        base_revision: v.revision,
        path: source,
        content: toBase64(base),
        deleted: !before,
      },
      response: v,
      phase: "Prepared",
      target: v.content,
      expected: source !== v.path ? source : undefined,
      expectedHash: prior?.hash,
    };
    this.state.frozen[v.id] = f;
    await this.save();
    await this.finish(v.id, f);
  }

  private async ack(a: Ack): Promise<void> {
    await this.req<void>("/ack", { method: "POST", body: JSON.stringify(a) });
  }
}
const id = () => crypto.randomUUID().replace(/-/g, "");
const validPath = (p: string) => safePath(p) && !ignored(p);
const ignored = (p: string) =>
  [".obsidian", ".sefo", ".git"].some((x) =>
    p.split("/").some((y) => y.toLowerCase() === x),
  );
const validMeta = (m: FileMeta) =>
  !!m &&
  typeof m.id === "string" &&
  validPath(m.path) &&
  Number.isSafeInteger(m.revision) &&
  typeof m.hash === "string" &&
  /^[0-9a-f]{64}$/.test(m.hash);
async function assertVersion(v: Version): Promise<void> {
  if (!validMeta(v) || typeof v.content !== "string")
    throw new Error("Invalid Sefo version response");
  if ((await digest(buffer(decode(v.content)))) !== v.hash)
    throw new Error("Sefo response hash mismatch");
}
const buffer = (b: Uint8Array): ArrayBuffer =>
  b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) as ArrayBuffer;
const decode = (s: string) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
function toBase64(b: Uint8Array): string {
  let o = "";
  for (let i = 0; i < b.length; i += 0x8000)
    o += String.fromCharCode(...b.subarray(i, i + 0x8000));
  return btoa(o);
}
const eq = (a: Uint8Array, b: Uint8Array) =>
  a.length === b.length && a.every((x, i) => x === b[i]);
function rebase(
  base: Uint8Array,
  remote: Uint8Array,
  local: Uint8Array,
): Uint8Array {
  try {
    const d = new TextDecoder("utf-8", { fatal: true }),
      e = new TextEncoder(),
      b = d.decode(base).split("\n"),
      r = d.decode(remote).split("\n"),
      l = d.decode(local).split("\n");
    if (b.length === r.length && b.length === l.length)
      return e.encode(
        b.map((x, i) => (r[i] !== x && l[i] === x ? r[i] : l[i])).join("\n"),
      );
  } catch {}
  return local;
}

export function selectRebase(
  path: string,
  base: Uint8Array,
  remote: Uint8Array,
  local: Uint8Array,
): Uint8Array {
  return /\.(md|markdown|txt)$/i.test(path)
    ? rebase(base, remote, local)
    : eq(local, base)
      ? remote
      : local;
}
