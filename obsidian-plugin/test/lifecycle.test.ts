import { expect, it, vi } from "vitest";
import type { App, PluginManifest } from "obsidian";
vi.mock("obsidian", () => ({
  Plugin: class {
    app: App;
    settings: unknown;
    constructor(app: App) {
      this.app = app;
    }
    async saveData() {}
    async loadData() {
      return {};
    }
    addSettingTab() {}
    addCommand() {}
    addStatusBarItem() {
      return { setText() {} };
    }
    registerEvent() {}
  },
  PluginSettingTab: class {},
  Setting: class {},
}));
import SefoPlugin from "../main.ts";
it("returns from onload before layout is ready and does not register destructive events early", async () => {
  let ready: (() => void) | undefined;
  const on = vi.fn();
  const app = {
    workspace: {
      onLayoutReady: (cb: () => void) => {
        ready = cb;
      },
    },
    vault: { on },
  } as unknown as App;
  vi.stubGlobal("window", {
    setInterval: () => 1,
    clearInterval() {},
    clearTimeout() {},
  });
  const plugin = new SefoPlugin(app, {} as PluginManifest);
  try {
    await plugin.onload();
    expect(on).not.toHaveBeenCalled();
    ready!();
    await Promise.resolve();
    expect(on).toHaveBeenCalledTimes(4);
  } finally {
    plugin.onunload();
    vi.unstubAllGlobals();
  }
});

it("keeps a failed destination replacement disabled so Sync cannot replay old pending content", async () => {
  let ready: (() => void) | undefined;
  const persisted = {
    clientID: "clientA",
    serverURL: "https://a.invalid",
    vaultID: "a",
    files: {},
    sequences: {},
    frozen: {
      f: {
        submit: {
          client_id: "clientA",
          file_id: "f",
          path: "secret.md",
          base_revision: 0,
          sequence: 1,
          content: btoa("vault A"),
          deleted: false,
        },
      },
    },
  };
  const app = {
    workspace: {
      onLayoutReady: (cb: () => void) => {
        ready = cb;
      },
    },
    vault: {
      on: vi.fn(),
      adapter: {
        exists: async () => true,
        read: async () => JSON.stringify(persisted),
        mkdir: async () => {},
      },
    },
  } as unknown as App;
  vi.stubGlobal("window", {
    setInterval: () => 1,
    clearInterval() {},
    clearTimeout() {},
  });
  const fetcher = vi.fn();
  vi.stubGlobal("fetch", fetcher);
  const plugin = new SefoPlugin(app, {} as PluginManifest);
  try {
    await plugin.onload();
    ready!();
    await Promise.resolve();
    await expect(
      plugin.applySettings({
        serverURL: "https://b.invalid",
        vaultID: "b",
        token: "token",
      }),
    ).rejects.toThrow("different");
    await plugin.sync();
    expect(fetcher).not.toHaveBeenCalled();
  } finally {
    plugin.onunload();
    vi.unstubAllGlobals();
  }
});
