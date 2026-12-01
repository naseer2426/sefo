import { describe, expect, it, vi } from "vitest";
import type { App, TFile } from "obsidian";
import { Engine, type State } from "../src/engine";
import { digest } from "../src/protocol";

describe("durable submission ordering", () => {
  it("persists the frozen body before sending and ACKs after local apply", async () => {
    const persisted: State[] = [];
    const order: string[] = [];
    const file = { path: "note.md", extension: "md" } as TFile;
    const bytes = new TextEncoder().encode("hello");
    const adapter = {
      exists: async () => false,
      read: async () => "",
      mkdir: async () => {},
      write: async () => {},
    };
    const vault = {
      adapter,
      readBinary: async () =>
        bytes.buffer.slice(
          bytes.byteOffset,
          bytes.byteOffset + bytes.byteLength,
        ),
      getAbstractFileByPath: () => file,
      process: async (_f: TFile, fn: (data: string) => string) => {
        fn("hello");
        order.push("apply");
      },
      modifyBinary: async () => {
        order.push("apply");
      },
      createFolder: async () => {},
      createBinary: async () => {
        order.push("apply");
      },
      delete: async () => {
        order.push("apply");
      },
      getFiles: async () => [file],
    };
    const app = { vault } as unknown as App;
    const engine = new Engine(
      app,
      { serverURL: "https://sync.invalid", token: "secret", vaultID: "v" },
      async (s) => {
        persisted.push(structuredClone(s));
      },
    );
    vi.stubGlobal(
      "fetch",
      vi.fn(async (_url: string | URL | Request, init?: RequestInit) => {
        if (String(_url).endsWith("/submit")) {
          expect(
            persisted.some((s) => Object.keys(s.frozen).length === 1),
          ).toBe(true);
          order.push("submit");
          const body = JSON.parse(String(init?.body));
          return new Response(
            JSON.stringify({
              id: body.file_id,
              path: body.path,
              revision: 1,
              hash: await digest(
                bytes.buffer.slice(
                  bytes.byteOffset,
                  bytes.byteOffset + bytes.byteLength,
                ) as ArrayBuffer,
              ),
              deleted: false,
              content: body.content,
            }),
            { status: 200 },
          );
        }
        order.push("ack");
        return new Response(null, { status: 204 });
      }),
    );
    try {
      await engine.changed(file);
      expect(order).toEqual(["submit", "apply", "ack"]);
      expect(Object.keys(persisted.at(-1)?.files ?? {})).toHaveLength(1);
      expect(Object.keys(persisted.at(-1)?.frozen ?? {})).toHaveLength(0);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("does not replace the frozen body when a later edit arrives before retry", async () => {
    const persisted: State[] = [];
    const file = { path: "note.md", extension: "md" } as TFile;
    let current = new TextEncoder().encode("first");
    const vault = {
      adapter: {
        exists: async () => false,
        read: async () => "",
        mkdir: async () => {},
        write: async () => {},
      },
      readBinary: async () =>
        current.buffer.slice(
          current.byteOffset,
          current.byteOffset + current.byteLength,
        ),
      getAbstractFileByPath: () => file,
      process: async (_f: TFile, fn: (data: string) => string) => {
        current = new TextEncoder().encode(
          fn(new TextDecoder().decode(current)),
        );
      },
      createFolder: async () => {},
      createBinary: async () => {},
      modifyBinary: async () => {},
      delete: async () => {},
      getFiles: async () => [file],
    };
    const engine = new Engine(
      { vault } as unknown as App,
      { serverURL: "https://sync.invalid", token: "token", vaultID: "v" },
      async (s) => {
        persisted.push(structuredClone(s));
      },
    );
    let attempts = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (_url: string | URL | Request, init?: RequestInit) => {
        if (String(_url).endsWith("/submit")) {
          const body = JSON.parse(String(init?.body));
          attempts++;
          if (attempts === 1) {
            current = new TextEncoder().encode("later edit");
            throw new Error("response lost");
          }
          expect(body.content).toBe(
            btoa(attempts === 2 ? "first" : "later edit"),
          );
          const bytes = Uint8Array.from(atob(body.content), (c) =>
            c.charCodeAt(0),
          );
          return new Response(
            JSON.stringify({
              id: body.file_id,
              path: body.path,
              revision: 1,
              hash: await digest(bytes.buffer),
              deleted: false,
              content: body.content,
            }),
            { status: 200 },
          );
        }
        if (String(_url).includes("/manifest"))
          return new Response(JSON.stringify({ cursor: 0, files: [] }), {
            status: 200,
          });
        return new Response(null, { status: 204 });
      }),
    );
    try {
      await expect(engine.changed(file)).rejects.toThrow("response lost");
      expect(Object.values(engine.state.frozen)[0]!.submit.content).toBe(
        btoa("first"),
      );
      // Recovery retries the immutable request, then scans the current bytes for a later request.
      await engine.sync();
      expect(attempts).toBe(3);
      expect(
        persisted.some((s) =>
          Object.values(s.frozen).some(
            (x) => x.submit.content === btoa("first"),
          ),
        ),
      ).toBe(true);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("downloads a nested manifest entry using the server Version schema and creates parent folders before the file", async () => {
    const data = new TextEncoder().encode("remote text");
    const hash = await digest(
      data.buffer.slice(
        data.byteOffset,
        data.byteOffset + data.byteLength,
      ) as ArrayBuffer,
    );
    const order: string[] = [];
    const requests: string[] = [];
    const adapter = {
      exists: async () => false,
      read: async () => "",
      mkdir: async () => {},
      write: async () => {},
    };
    const vault = {
      adapter,
      getAbstractFileByPath: () => null,
      getFiles: async () => [],
      readBinary: async () => new ArrayBuffer(0),
      createFolder: async (p: string) => {
        order.push(`folder:${p}`);
      },
      createBinary: async (p: string, b: ArrayBuffer) => {
        expect(p).toBe("nested/dir/note.md");
        expect(new Uint8Array(b)).toEqual(data);
        order.push(`file:${p}`);
      },
      process: async () => "",
      modifyBinary: async () => {},
      delete: async () => {},
    };
    const engine = new Engine(
      { vault } as unknown as App,
      { serverURL: "https://sync.invalid", token: "secret", vaultID: "vault" },
      async () => {},
    );
    engine.state.initialized = true;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) => {
        const url = String(input);
        requests.push(url);
        if (url.includes("/manifest"))
          return new Response(
            JSON.stringify({
              cursor: 2,
              files: [
                {
                  id: "f1",
                  path: "nested/dir/note.md",
                  revision: 3,
                  hash,
                  deleted: false,
                },
              ],
            }),
            { status: 200 },
          );
        if (url.includes("/files/f1"))
          return new Response(
            JSON.stringify({
              id: "f1",
              path: "nested/dir/note.md",
              revision: 3,
              hash,
              deleted: false,
              content: btoa("remote text"),
            }),
            { status: 200 },
          );
        return new Response(null, { status: 204 });
      }),
    );
    try {
      await engine.sync();
      expect(requests[0]).not.toContain("preview=true");
      expect(order).toEqual(["folder:nested/dir", "file:nested/dir/note.md"]);
      expect(requests.some((x) => x.endsWith("/ack"))).toBe(true);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

it("refuses unreadable existing checkpoints instead of resetting identity", async () => {
  const persist = vi.fn();
  const vault = {
    adapter: {
      exists: async () => true,
      read: async () => "{broken",
      mkdir: async () => {},
    },
  };
  const engine = new Engine(
    { vault } as unknown as App,
    { serverURL: "https://sync.invalid", token: "t", vaultID: "v" },
    persist,
  );
  await expect(engine.load()).rejects.toThrow("unreadable");
  expect(persist).not.toHaveBeenCalled();
});
it("persists again before sending a request after its first checkpoint failed", async () => {
  let saved = false,
    attempt = 0;
  const file = { path: "note.md", extension: "md" } as TFile;
  const vault = {
    adapter: { mkdir: async () => {} },
    getAbstractFileByPath: () => file,
    readBinary: async () => new TextEncoder().encode("hello").buffer,
  };
  const engine = new Engine(
    { vault } as unknown as App,
    { serverURL: "https://sync.invalid", token: "t", vaultID: "v" },
    async () => {
      attempt++;
      if (attempt === 1) throw new Error("disk failed");
      saved = true;
    },
  );
  const fetcher = vi.fn(async () => {
    expect(saved).toBe(true);
    throw new Error("network failed");
  });
  vi.stubGlobal("fetch", fetcher);
  try {
    await expect(engine.changed(file)).rejects.toThrow("disk failed");
    expect(fetcher).not.toHaveBeenCalled();
    await expect(engine.sync()).rejects.toThrow("network failed");
    expect(fetcher).toHaveBeenCalledTimes(1);
  } finally {
    vi.unstubAllGlobals();
  }
});

it("keeps a valid structured version whole during rename recovery instead of mixing delimiters", async () => {
  const { selectRebase } = await import("../src/engine");
  const e = new TextEncoder(),
    d = new TextDecoder();
  const base = "[\n1,\n2\n]\n",
    remote = '{\n"a":1,\n"b":2\n}\n',
    local = "[\n3,\n2\n]\n";
  const result = d.decode(
    selectRebase("new.json", e.encode(base), e.encode(remote), e.encode(local)),
  );
  expect(JSON.parse(result)).toEqual([3, 2]);
});
