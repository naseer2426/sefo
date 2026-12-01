import { Plugin, PluginSettingTab, Setting, type App } from "obsidian";
import { Engine, type Settings } from "./src/engine";
const DEFAULT: Settings = {
  serverURL: "http://localhost:8080",
  token: "",
  vaultID: "",
};
export default class SefoPlugin extends Plugin {
  override settings: Settings = DEFAULT;
  private engine!: Engine;
  private timer?: number;
  private socket?: WebSocket;
  private retry = 1000;
  private pending = new Map<string, number>();
  private ready = false;
  private stopped = false;
  private reconnect?: number;
  private status?: HTMLElement;
  override async onload(): Promise<void> {
    this.settings = { ...DEFAULT, ...(await this.loadData()) };
    this.addSettingTab(new Tab(this.app, this));
    this.addCommand({
      id: "sync-now",
      name: "Sync now",
      callback: () => void this.sync(),
    });
    this.app.workspace.onLayoutReady(() => {
      void this.start().catch(() => {
        this.status?.setText("Unable to initialize Sefo; check configuration");
      });
    });
  }
  private async start(): Promise<void> {
    if (this.stopped) return;
    this.ready = false;
    this.status = this.addStatusBarItem();
    const candidate = this.makeEngine();
    try {
      if (this.settings.token && this.settings.vaultID) await candidate.load();
    } catch (e) {
      await candidate.stop();
      throw e;
    }
    this.engine = candidate;
    this.ready = true;
    this.registerEvent(this.app.vault.on("modify", (f) => this.schedule(f)));
    this.registerEvent(this.app.vault.on("create", (f) => this.schedule(f)));
    this.registerEvent(
      this.app.vault.on("delete", (f) => {
        if (!this.ready || !this.settings.token || !this.settings.vaultID)
          return;
        this.cancel(f.path);
        void this.engine.deleted(f.path).catch(() => {});
      }),
    );
    this.registerEvent(
      this.app.vault.on("rename", (f, old) => {
        if (!this.ready || !this.settings.token || !this.settings.vaultID)
          return;
        this.cancel(old);
        void this.engine.renamed(f, old).catch(() => {});
      }),
    );
    this.timer = window.setInterval(() => void this.sync(), 30000);
    void this.sync();
  }
  override onunload(): void {
    this.stopped = true;
    this.ready = false;
    if (this.timer) window.clearInterval(this.timer);
    if (this.reconnect) window.clearTimeout(this.reconnect);
    for (const t of this.pending.values()) window.clearTimeout(t);
    this.pending.clear();
    this.engine?.stop();
    this.socket?.close();
    this.socket = undefined;
  }
  private makeEngine(): Engine {
    return new Engine(this.app, this.settings, async (s) => {
      const a = this.app.vault.adapter;
      await a.mkdir(".sefo").catch(() => {});
      const temp = ".sefo/state.tmp",
        bak = ".sefo/state.bak";
      await a.write(temp, JSON.stringify(s));
      if (await a.exists(".sefo/state.json")) {
        await a.remove(bak).catch(() => {});
        await a.rename(".sefo/state.json", bak);
      }
      await a.rename(temp, ".sefo/state.json");
    });
  }
  async applySettings(next: Settings): Promise<void> {
    this.ready = false;
    if (this.timer) window.clearInterval(this.timer);
    if (this.reconnect) window.clearTimeout(this.reconnect);
    for (const timer of this.pending.values()) window.clearTimeout(timer);
    this.pending.clear();
    const socket = this.socket;
    this.socket = undefined;
    socket?.close();
    await this.engine?.stop();
    this.settings = { ...next };
    await this.saveData(this.settings);
    if (this.stopped) return;
    const candidate = this.makeEngine();
    try {
      if (this.settings.token && this.settings.vaultID) await candidate.load();
    } catch (e) {
      await candidate.stop();
      this.status?.setText(
        e instanceof Error ? e.message : "Initialization failed",
      );
      throw e;
    }
    this.engine = candidate;
    this.ready = true;
    this.timer = window.setInterval(() => void this.sync(), 30000);
    void this.sync();
  }

  private schedule(f: import("obsidian").TAbstractFile): void {
    if (
      !this.ready ||
      !this.settings.token ||
      !this.settings.vaultID ||
      f.path
        .split("/")
        .some((x) => [".sefo", ".obsidian", ".git"].includes(x.toLowerCase()))
    )
      return;
    this.cancel(f.path);
    this.pending.set(
      f.path,
      window.setTimeout(() => {
        this.pending.delete(f.path);
        void this.engine.changed(f).catch((e) => {
          if (this.status)
            this.status.setText(e instanceof Error ? e.message : "Sync failed");
        });
      }, 700),
    );
  }
  private cancel(path: string): void {
    const t = this.pending.get(path);
    if (t !== undefined) window.clearTimeout(t);
    this.pending.delete(path);
  }
  async sync(): Promise<void> {
    if (
      !this.ready ||
      this.stopped ||
      !this.settings.token ||
      !this.settings.vaultID ||
      !this.settings.serverURL
    )
      return;
    try {
      await this.engine.sync();
      this.connect();
      if (this.status)
        this.status.setText(
          this.engine.statusMessage || "Connected and synced",
        );
    } catch (e) {
      if (this.status)
        this.status.setText(e instanceof Error ? e.message : "Sync failed");
      console.error("Sefo sync failed");
    }
  }
  private connect(): void {
    if (
      this.stopped ||
      !this.ready ||
      (this.socket && this.socket.readyState < 2)
    )
      return;
    try {
      const u = new URL(this.settings.serverURL);
      u.protocol = u.protocol === "https:" ? "wss:" : "ws:";
      u.pathname = `/v1/vaults/${encodeURIComponent(this.settings.vaultID)}/events`;
      u.searchParams.set("client_id", this.engine.state.clientID);
      u.searchParams.set("cursor", String(this.engine.state.cursor));
      const ws = (this.socket = new WebSocket(u));
      ws.onopen = () => {
        if (ws === this.socket)
          ws.send(JSON.stringify({ token: this.settings.token }));
        this.retry = 1000;
      };
      ws.onmessage = () => void this.sync();
      ws.onclose = () => {
        if (ws !== this.socket || this.stopped) return;
        this.reconnect = window.setTimeout(() => this.connect(), this.retry);
        this.retry = Math.min(this.retry * 2, 60000);
      };
    } catch {
      console.error("Sefo websocket failed");
    }
  }
}
class Tab extends PluginSettingTab {
  constructor(
    app: App,
    private p: SefoPlugin,
  ) {
    super(app, p);
  }
  override display(): void {
    const c = this.containerEl;
    c.empty();
    c.createEl("h2", { text: "Sefo Sync" });
    const next = { ...this.p.settings };
    new Setting(c)
      .setName("Server URL")
      .addText((x) =>
        x.setValue(next.serverURL).onChange((v) => (next.serverURL = v)),
      );
    new Setting(c).setName("Bearer token").addText((x) => {
      x.setValue(next.token);
      x.inputEl.type = "password";
      x.onChange((v) => (next.token = v));
    });
    new Setting(c)
      .setName("Vault ID")
      .addText((x) =>
        x.setValue(next.vaultID).onChange((v) => (next.vaultID = v)),
      );
    new Setting(c).addButton((b) =>
      b
        .setButtonText("Apply")
        .setCta()
        .onClick(() => void this.p.applySettings(next).catch(() => {})),
    );
    new Setting(c).setName("Status").addText((x) => {
      x.setDisabled(true);
      this.p["status"] = x.inputEl;
    });
  }
}
