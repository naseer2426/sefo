import { describe, expect, it } from "vitest";
import { safePath } from "../src/protocol";
import { decodeState, emptyState, encodeState, Engine } from "../src/engine";
import type { App } from "obsidian";
describe("wire and state helpers", () => {
  it("rejects reserved and unsafe paths", () => {
    expect(safePath("docs/a.md")).toBe(true);
    for (const p of [
      "../x",
      ".git/config",
      ".sefo/state.json",
      "/abs",
      "a\\b",
      "a\0b",
      "a:b",
      "bad.",
      "bad ",
      "a/..",
      "x".repeat(256),
      `${"a".repeat(4090)}.md`,
    ])
      expect(safePath(p)).toBe(false);
  });
  it("round-trips state", () => {
    const s = emptyState();
    expect(decodeState(encodeState(s))).toEqual(s);
  });
  it("rejects invalid persisted state", () => {
    expect(() => decodeState("{}")).toThrow();
  });
  it("refuses to load a checkpoint into a different destination", async () => {
    const old = emptyState({
      serverURL: "https://old.invalid/",
      token: "",
      vaultID: "one",
    });
    const vault = {
      adapter: {
        exists: async () => true,
        read: async () => encodeState(old),
        mkdir: async () => {},
        write: async () => {},
      },
    };
    const e = new Engine(
      { vault } as unknown as App,
      { serverURL: "https://new.invalid", token: "x", vaultID: "two" },
      async () => {},
    );
    await expect(e.load()).rejects.toThrow("different server or vault");
  });
});
