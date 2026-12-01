import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { App, TFile } from "obsidian";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:net";
import { Engine } from "../src/engine";

const binary = process.env.SEFO_TEST_SERVER_BIN;
const suite = binary ? describe : describe.skip;
const enc = new TextEncoder(),
  dec = new TextDecoder();
class MemoryVault {
  files = new Map<string, Uint8Array>();
  folders = new Set<string>([""]);
  adapter = {
    exists: async (p: string) => this.files.has(p) || this.folders.has(p),
    read: async (p: string) => dec.decode(this.files.get(p)),
    mkdir: async (p: string) => {
      this.folders.add(p);
    },
  };
  getAbstractFileByPath(p: string): TFile | null {
    return this.files.has(p)
      ? ({ path: p, extension: p.split(".").at(-1) ?? "" } as TFile)
      : null;
  }
  getFiles(): TFile[] {
    return [...this.files.keys()]
      .filter((p) => !p.startsWith("."))
      .map((p) => this.getAbstractFileByPath(p)!);
  }
  async readBinary(f: TFile): Promise<ArrayBuffer> {
    return this.files.get(f.path)!.slice().buffer;
  }
  async modifyBinary(f: TFile, b: ArrayBuffer) {
    this.files.set(f.path, new Uint8Array(b).slice());
  }
  async createBinary(p: string, b: ArrayBuffer) {
    const parent = p.includes("/") ? p.slice(0, p.lastIndexOf("/")) : "";
    if (!this.folders.has(parent)) throw new Error("missing parent " + parent);
    this.files.set(p, new Uint8Array(b).slice());
    return this.getAbstractFileByPath(p)!;
  }
  async createFolder(p: string) {
    const parts = p.split("/");
    for (let i = 1; i <= parts.length; i++)
      this.folders.add(parts.slice(0, i).join("/"));
  }
  async delete(f: TFile) {
    this.files.delete(f.path);
  }
  async process(f: TFile, fn: (data: string) => string) {
    this.files.set(f.path, enc.encode(fn(dec.decode(this.files.get(f.path)))));
  }
  put(p: string, data: string | Uint8Array) {
    this.files.set(
      p,
      typeof data === "string" ? enc.encode(data) : data.slice(),
    );
  }
  text(p: string) {
    return dec.decode(this.files.get(p));
  }
}
suite("plugin interoperates with real Go server", () => {
  let server: ChildProcess, root: string, url: string;
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "sefo-plugin-test-"));
    const port = await new Promise<number>((resolve) => {
      const s = createServer();
      s.listen(0, "127.0.0.1", () => {
        const a = s.address();
        const p = typeof a === "object" && a ? a.port : 0;
        s.close(() => resolve(p));
      });
    });
    url = `http://127.0.0.1:${port}`;
    server = spawn(binary!, [], {
      env: {
        ...process.env,
        SEFO_TOKEN: "integration-token",
        SEFO_ADDR: `127.0.0.1:${port}`,
        SEFO_DATA_DIR: root,
      },
      stdio: "ignore",
    });
    const deadline = Date.now() + 10000;
    for (;;) {
      try {
        if ((await fetch(url + "/healthz")).ok) break;
      } catch {}
      if (Date.now() > deadline) throw new Error("server failed to start");
      await new Promise((r) => setTimeout(r, 25));
    }
  }, 15000);
  afterAll(async () => {
    if (server && !server.killed) {
      server.kill("SIGTERM");
      await new Promise<void>((r) => server.once("exit", () => r()));
    }
    if (root) await rm(root, { recursive: true, force: true });
  });
  const replica = (vaultID: string) => {
    const vault = new MemoryVault();
    const engine = new Engine(
      { vault } as unknown as App,
      { serverURL: url, token: "integration-token", vaultID },
      async (state) => {
        vault.files.set(".sefo/state.json", enc.encode(JSON.stringify(state)));
      },
    );
    return { vault, engine };
  };
  it("clones nested files, merges offline edits, suppresses echo and propagates recreation", async () => {
    const a = replica("notes"),
      b = replica("notes");
    await a.engine.load();
    await b.engine.load();
    a.vault.put("docs/tasks.md", "- [ ] first\n- [ ] second\n");
    await a.engine.sync();
    await b.engine.sync();
    expect(b.vault.text("docs/tasks.md")).toBe(a.vault.text("docs/tasks.md"));
    const before = Object.values(b.engine.state.files)[0]!.revision;
    await b.engine.changed(b.vault.getAbstractFileByPath("docs/tasks.md")!);
    await b.engine.sync();
    expect(Object.values(b.engine.state.files)[0]!.revision).toBe(before);
    a.vault.put("docs/tasks.md", "- [x] first\n- [ ] second\n");
    b.vault.put("docs/tasks.md", "- [ ] first\n- [x] second\n");
    await a.engine.sync();
    await b.engine.sync();
    await a.engine.sync();
    expect(a.vault.text("docs/tasks.md")).toBe("- [x] first\n- [x] second\n");
    expect(b.vault.text("docs/tasks.md")).toBe(a.vault.text("docs/tasks.md"));
    a.vault.files.delete("docs/tasks.md");
    await a.engine.deleted("docs/tasks.md");
    await b.engine.sync();
    expect(b.vault.files.has("docs/tasks.md")).toBe(false);
    a.vault.put("docs/tasks.md", "recreated\n");
    await a.engine.changed(a.vault.getAbstractFileByPath("docs/tasks.md")!);
    await b.engine.sync();
    expect(b.vault.text("docs/tasks.md")).toBe("recreated\n");
  }, 30000);
  it("automatically updates and deletes existing binary attachments", async () => {
    const a = replica("binary"),
      b = replica("binary");
    await a.engine.load();
    await b.engine.load();
    a.vault.put("image.png", new Uint8Array([0, 255, 1]));
    await a.engine.sync();
    await b.engine.sync();
    a.vault.put("image.png", new Uint8Array([0, 254, 2]));
    await a.engine.changed(a.vault.getAbstractFileByPath("image.png")!);
    await b.engine.sync();
    expect([...b.vault.files.get("image.png")!]).toEqual([0, 254, 2]);
    a.vault.files.delete("image.png");
    await a.engine.deleted("image.png");
    await b.engine.sync();
    expect(b.vault.files.has("image.png")).toBe(false);
  }, 30000);
  it("preserves both independent same-path creates and follows rename identity", async () => {
    const a = replica("collisions"),
      b = replica("collisions");
    await a.engine.load();
    await b.engine.load();
    await a.engine.sync();
    await b.engine.sync();
    a.vault.put("note.md", "from A\n");
    b.vault.put("note.md", "from B\n");
    await a.engine.sync();
    await b.engine.sync();
    await b.engine.sync();
    await a.engine.sync();
    const texts = [...b.vault.getFiles()].map((f) => b.vault.text(f.path));
    expect(texts).toContain("from A\n");
    expect(texts).toContain("from B\n");
    const old = a.vault.getAbstractFileByPath("note.md")!;
    const contents = a.vault.files.get("note.md")!;
    a.vault.files.delete("note.md");
    a.vault.put("renamed.md", contents);
    await a.engine.renamed(
      a.vault.getAbstractFileByPath("renamed.md")!,
      old.path,
    );
    await b.engine.sync();
    expect(b.vault.text("renamed.md")).toBe("from A\n");
    expect(b.vault.files.has("note.md")).toBe(false);
  }, 30000);
});
