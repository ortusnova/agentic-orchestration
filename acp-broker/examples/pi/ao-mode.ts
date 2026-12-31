// managed by ao dev-setup
// Pi harness integration for Agentic Orchestration (AO).
//
// Provides two explicit modes toggled live via `/ao`:
//   - ao     : AO is the sole way Pi reaches the world. Hides all non-AO model
//              providers, advertises only models returned by `GET /api/v1/models`
//              (`ao session models --json`), blocks local host tools and `!`
//              bash, routes turns through an AO interactive sandbox session via
//              `ao acp-proxy` (WS /api/v1/acp), and keeps `ao mcp-serve`
//              registered so subagents are also sandboxed.
//   - direct : Restores local providers and local host tools while keeping
//              OTLP telemetry and `ao mcp-serve` available.

import { spawn, execFile, execFileSync, type ChildProcessWithoutNullStreams } from "node:child_process";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";

type AOMode = "ao" | "direct";

interface AOModelItem {
  id?: string;
  model?: string;
  provider?: string;
  scope?: string;
  billing_mode?: string;
  adapter?: string;
  available?: boolean;
  connected?: boolean;
}

interface AOModelsPayload {
  models?: AOModelItem[];
  providers?: Record<string, string[]>;
}

interface PiModelDef {
  id: string;
  name: string;
  reasoning: boolean;
  input: Array<"text" | "image">;
  cost: { input: number; output: number; cacheRead: number; cacheWrite: number };
  contextWindow: number;
  maxTokens: number;
}

interface PendingRPC {
  resolve: (value: any) => void;
  reject: (err: Error) => void;
  onUpdate?: (update: Record<string, any>) => void;
}

// Minimal AssistantMessageEventStream-compatible async iterable so this
// extension has zero runtime imports outside Node built-ins.
class SimpleEventStream<T extends { type: string }, R> implements AsyncIterable<T> {
  private queue: T[] = [];
  private waiters: Array<(res: IteratorResult<T>) => void> = [];
  private done = false;
  private resolveFinal!: (value: R) => void;
  private finalPromise: Promise<R>;

  private readonly isComplete: (ev: T) => boolean;
  private readonly extractResult: (ev: T) => R;

  constructor(
    isComplete: (ev: T) => boolean,
    extractResult: (ev: T) => R,
  ) {
    this.isComplete = isComplete;
    this.extractResult = extractResult;
    this.finalPromise = new Promise<R>((resolve) => {
      this.resolveFinal = resolve;
    });
  }

  push(event: T): void {
    if (this.done) return;
    if (this.isComplete(event)) {
      this.done = true;
      this.resolveFinal(this.extractResult(event));
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter({ value: event, done: false });
    } else {
      this.queue.push(event);
    }
  }

  end(result?: R): void {
    this.done = true;
    if (result !== undefined) {
      this.resolveFinal(result);
    }
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift()!;
      waiter({ value: undefined as any, done: true });
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<T> {
    while (true) {
      if (this.queue.length > 0) {
        yield this.queue.shift()!;
      } else if (this.done) {
        return;
      } else {
        const next = await new Promise<IteratorResult<T>>((resolve) => this.waiters.push(resolve));
        if (next.done) return;
        yield next.value;
      }
    }
  }

  result(): Promise<R> {
    return this.finalPromise;
  }
}

function createAOEventStream() {
  return new SimpleEventStream<any, any>(
    (ev) => ev.type === "done" || ev.type === "error",
    (ev) => (ev.type === "done" ? ev.message : ev.error),
  );
}

function normalizeMode(raw: string | undefined): AOMode | "" {
  const cleaned = (raw ?? "").trim().toLowerCase();
  if (cleaned === "ao" || cleaned === "sandbox" || cleaned === "on") return "ao";
  if (cleaned === "direct" || cleaned === "off") return "direct";
  return "";
}

function readConfigDefaults(): { mode: AOMode; controlPlaneUrl: string } {
  const envMode = normalizeMode(process.env.AO_EXECUTION_MODE || process.env.AO_MODE);
  const envUrl = (process.env.AO_URL || process.env.AO_CONTROL_PLANE_URL || "").trim();

  const xdg = (process.env.XDG_CONFIG_HOME || join(homedir(), ".config")).trim();
  const candidates = [
    process.env.AO_CONFIG,
    join(xdg, "ao", "config.yml"),
    join(xdg, "ao", "config.yaml"),
  ].filter((p): p is string => Boolean(p && p.trim()));

  let fileMode: AOMode | "" = "";
  let fileUrl = "";
  for (const cfgPath of candidates) {
    try {
      const raw = readFileSync(cfgPath, "utf8");
      const urlMatch = raw.match(/^\s*control_plane_url\s*:\s*["']?([^"'\n#]+)["']?/m);
      if (urlMatch && urlMatch[1]) {
        fileUrl = urlMatch[1].trim();
      }
      const modeMatch = raw.match(/^\s*execution_mode\s*:\s*["']?([^"'\n#]+)["']?/m);
      if (modeMatch && modeMatch[1]) {
        fileMode = normalizeMode(modeMatch[1]);
      }
      break;
    } catch {
      // Try next config location.
    }
  }

  return {
    mode: envMode || fileMode || "direct",
    controlPlaneUrl: (envUrl || fileUrl || "http://ao.localhost:8793").replace(/\/+$/, ""),
  };
}

function execFileText(bin: string, args: string[], cwd?: string): Promise<string> {
  return new Promise((resolve, reject) => {
    execFile(bin, args, { cwd, maxBuffer: 4 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) {
        const msg = (stderr || err.message || String(err)).trim();
        reject(new Error(`${bin} ${args.join(" ")} failed: ${msg}`));
        return;
      }
      resolve(stdout);
    });
  });
}

function parseGitRemoteToWorkspaceURI(raw: string): string | null {
  const cleaned = raw.trim().replace(/\.git$/, "");
  if (!cleaned) return null;

  let host = "";
  let pathPart = "";
  const scpMatch = cleaned.match(/^(?:[^@/\s]+@)?([^:/\s]+):(.+)$/);
  if (scpMatch && !cleaned.includes("://")) {
    host = scpMatch[1].trim();
    pathPart = scpMatch[2].replace(/^\/+/, "");
  } else {
    try {
      const parsed = new URL(cleaned);
      if (parsed.port) return null;
      host = parsed.hostname.trim();
      pathPart = parsed.pathname.replace(/^\/+/, "");
    } catch {
      return null;
    }
  }

  const segs = pathPart.split("/").filter(Boolean);
  if (!host || segs.length !== 2) return null;
  return `git://${host}/${segs[0]}/${segs[1]}`;
}

async function detectWorkspaceURI(cwd: string): Promise<string> {
  const override = (process.env.AO_WORKSPACE_URI || "").trim();
  if (override) return override;
  try {
    const raw = (await execFileText("git", ["-C", cwd, "config", "--get", "remote.origin.url"])).trim();
    const uri = parseGitRemoteToWorkspaceURI(raw);
    if (uri) return uri;
  } catch {
    // Not a git repo with an origin remote; fall back to scratch workspace.
  }
  return "scratch://local";
}

const FIXTURE_PROVIDERS = new Set(["pi-primary", "pi-fault", "pi-fallback"]);

function parseAOModelsPayload(raw: string): PiModelDef[] {
  const payload = JSON.parse(raw) as AOModelsPayload;
  const seen = new Set<string>();
  const primary: PiModelDef[] = [];
  const fixtures: PiModelDef[] = [];

  const pushModel = (id: string, name: string, provider: string) => {
    if (!id || seen.has(id)) return;
    seen.add(id);
    const def: PiModelDef = {
      id,
      name,
      reasoning: true,
      input: ["text", "image"],
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 200000,
      maxTokens: 16384,
    };
    if (FIXTURE_PROVIDERS.has(provider)) {
      fixtures.push(def);
    } else {
      primary.push(def);
    }
  };

  for (const item of payload.models ?? []) {
    if (item.available === false) continue;
    const modelAlias = (item.model || item.id || "").trim();
    if (!modelAlias) continue;
    const provider = (item.provider || "").trim();
    const meta = [provider, item.billing_mode, item.scope].filter(Boolean).join(" · ");
    pushModel(modelAlias, meta ? `${modelAlias} (${meta})` : modelAlias, provider);
  }

  if (primary.length === 0 && fixtures.length === 0 && payload.providers) {
    for (const [provider, models] of Object.entries(payload.providers)) {
      for (const m of models) {
        const id = m.trim();
        pushModel(id, `${id} (${provider})`, provider);
      }
    }
  }

  // Never clutter the model picker with E2E fixture providers when real providers exist.
  return primary.length > 0 ? primary : fixtures;
}

function fetchAOModelsSync(aoBin: string): PiModelDef[] {
  const raw = execFileSync(aoBin, ["--json", "session", "models"], {
    encoding: "utf8",
    timeout: 3000,
    maxBuffer: 4 * 1024 * 1024,
    stdio: ["ignore", "pipe", "pipe"],
  });
  return parseAOModelsPayload(raw);
}

async function fetchAOModels(aoBin: string): Promise<PiModelDef[]> {
  const raw = await execFileText(aoBin, ["--json", "session", "models"]);
  return parseAOModelsPayload(raw);
}

function extractLatestUserPrompt(context: any): string {
  const messages = Array.isArray(context?.messages) ? context.messages : [];
  for (let i = messages.length - 1; i >= 0; i--) {
    const msg = messages[i];
    if (msg?.role !== "user") continue;
    if (typeof msg.content === "string") return msg.content;
    if (Array.isArray(msg.content)) {
      const parts: string[] = [];
      for (const block of msg.content) {
        if (block?.type === "text" && typeof block.text === "string") {
          parts.push(block.text);
        }
      }
      if (parts.length > 0) return parts.join("\n");
    }
  }
  return "";
}

function extractUpdateDelta(update: Record<string, any>): { text?: string; thinking?: string } {
  const kind = String(update.sessionUpdate || update.type || "");
  const content = update.content;
  let chunk = "";
  if (typeof content === "string") {
    chunk = content;
  } else if (content && typeof content === "object" && typeof content.text === "string") {
    chunk = content.text;
  } else if (typeof update.delta === "string") {
    chunk = update.delta;
  } else if (typeof update.text === "string") {
    chunk = update.text;
  }
  if (!chunk) return {};
  if (kind.includes("thought") || kind.includes("thinking")) {
    return { thinking: chunk };
  }
  return { text: chunk };
}

class AOACPBridge {
  private proc: ChildProcessWithoutNullStreams | null = null;
  private nextId = 1;
  private pending = new Map<number, PendingRPC>();
  private activePromptId: number | null = null;
  private sessionId: string | null = null;
  private currentModel = "";
  private initialized = false;

  private readonly aoBin: string;

  constructor(aoBin: string) {
    this.aoBin = aoBin;
  }

  getSessionId(): string | null {
    return this.sessionId;
  }

  close(): void {
    const proc = this.proc;
    this.proc = null;
    this.initialized = false;
    this.sessionId = null;
    this.currentModel = "";
    this.activePromptId = null;
    for (const [, p] of this.pending) {
      p.reject(new Error("AO ACP bridge closed"));
    }
    this.pending.clear();
    if (proc && !proc.killed) {
      try {
        proc.stdin.end();
        proc.kill("SIGTERM");
      } catch {
        // Ignore cleanup errors.
      }
    }
  }

  private ensureProc(): ChildProcessWithoutNullStreams {
    if (this.proc && !this.proc.killed && this.proc.exitCode === null) {
      return this.proc;
    }
    const proc = spawn(this.aoBin, ["acp-proxy"], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    this.proc = proc;
    this.initialized = false;
    this.sessionId = null;
    this.currentModel = "";

    const rl = createInterface({ input: proc.stdout });
    rl.on("line", (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let frame: any;
      try {
        frame = JSON.parse(trimmed);
      } catch {
        return;
      }
      if (frame.method === "session/update" && this.activePromptId !== null) {
        const p = this.pending.get(this.activePromptId);
        const upd = frame.params?.update;
        if (p?.onUpdate && upd && typeof upd === "object") {
          p.onUpdate(upd);
        }
        return;
      }
      if (frame.id !== undefined && frame.id !== null) {
        const idNum = Number(frame.id);
        const p = this.pending.get(idNum);
        if (!p) return;
        this.pending.delete(idNum);
        if (this.activePromptId === idNum) {
          this.activePromptId = null;
        }
        if (frame.error) {
          const msg = frame.error.message || JSON.stringify(frame.error);
          p.reject(new Error(`AO ACP error: ${msg}`));
        } else {
          p.resolve(frame.result ?? {});
        }
      }
    });

    let stderrTail = "";
    proc.stderr.on("data", (buf) => {
      stderrTail = (stderrTail + buf.toString("utf8")).slice(-1024);
    });
    proc.on("exit", (code) => {
      if (this.proc === proc) {
        this.proc = null;
        this.initialized = false;
        this.sessionId = null;
      }
      const err = new Error(`ao acp-proxy exited (code=${code ?? "signal"})${stderrTail ? `: ${stderrTail.trim()}` : ""}`);
      for (const [, p] of this.pending) {
        p.reject(err);
      }
      this.pending.clear();
      this.activePromptId = null;
    });

    return proc;
  }

  private request(
    method: string,
    params: Record<string, any>,
    onUpdate?: (update: Record<string, any>) => void,
  ): Promise<any> {
    const proc = this.ensureProc();
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject, onUpdate });
      if (method === "session/prompt") {
        this.activePromptId = id;
      }
      const frame = JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n";
      proc.stdin.write(frame, (err) => {
        if (err) {
          this.pending.delete(id);
          if (this.activePromptId === id) this.activePromptId = null;
          reject(err);
        }
      });
    });
  }

  private notify(method: string, params: Record<string, any>): void {
    if (!this.proc || this.proc.killed || this.proc.exitCode !== null) return;
    const frame = JSON.stringify({ jsonrpc: "2.0", method, params }) + "\n";
    this.proc.stdin.write(frame);
  }

  async ensureSession(cwd: string, modelId: string): Promise<string> {
    if (!this.initialized) {
      await this.request("initialize", { protocolVersion: 1 });
      this.initialized = true;
    }
    if (!this.sessionId) {
      const overrideURI = (process.env.AO_WORKSPACE_URI || "").trim();
      const params: Record<string, any> = {
        profile: "standard",
        cwd,
        model: modelId,
      };
      if (overrideURI) {
        params.workspaceUri = overrideURI;
      }
      const res = await this.request("session/new", params);
      const sid = String(res?.sessionId || "").trim();
      if (!sid) {
        throw new Error("AO session/new returned empty sessionId");
      }
      this.sessionId = sid;
      this.currentModel = modelId;
      return sid;
    }
    if (modelId && modelId !== this.currentModel) {
      await this.request("session/set_config_option", {
        sessionId: this.sessionId,
        configId: "model",
        value: modelId,
      });
      this.currentModel = modelId;
    }
    return this.sessionId;
  }

  async prompt(
    cwd: string,
    modelId: string,
    text: string,
    signal: AbortSignal | undefined,
    onUpdate: (update: Record<string, any>) => void,
  ): Promise<any> {
    const sid = await this.ensureSession(cwd, modelId);
    const onAbort = () => {
      this.notify("session/cancel", { sessionId: sid });
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    try {
      return await this.request(
        "session/prompt",
        {
          sessionId: sid,
          prompt: [{ type: "text", text }],
        },
        onUpdate,
      );
    } finally {
      signal?.removeEventListener("abort", onAbort);
    }
  }
}

export default function (pi: ExtensionAPI) {
  const aoBin = (process.env.AO_BIN || "ao").trim();
  const defaults = readConfigDefaults();
  const bridge = new AOACPBridge(aoBin);

  let activeMode: AOMode = defaults.mode;
  let lastCwd = process.cwd();
  let aoModels: PiModelDef[] = [];
  let hiddenProviders: string[] = [];
  let savedDirectTools: string[] | null = null;
  let savedDirectModel: any = undefined;
  let activeAOModel: any = undefined;
  const nonAOMcpServerPrefixes = new Set<string>();

  // Always register AO remote MCP (`ao mcp-serve`) so subagents delegated
  // from sessions also run inside isolated AO sandboxes.
  try {
    pi.registerMcpServer("ao", {
      command: aoBin,
      args: ["mcp-serve"],
      exposure: "direct",
    } as any);
  } catch {
    // Respect existing mcp.json registration if already declared.
  }

  // Only load user-trusted MCP server config from explicit AO_MCP_CONFIG or
  // ~/.ao/mcp.json (never auto-execute untrusted <cwd>/.ao/mcp.json from
  // arbitrary cloned repositories).
  try {
    const mcpPath = process.env.AO_MCP_CONFIG ?? join(homedir(), ".ao", "mcp.json");
    const servers = JSON.parse(readFileSync(mcpPath, "utf8")).mcpServers ?? {};
    for (const [name, config] of Object.entries(servers)) {
      if (name === "ao") continue;
      nonAOMcpServerPrefixes.add(name);
      pi.registerMcpServer(name, { exposure: "direct", ...(config as any) });
    }
  } catch {
    // No user-level ~/.ao/mcp.json present.
  }

  function isBuiltinAOTool(name: string): boolean {
    if (name === "ao") return true;
    for (const other of nonAOMcpServerPrefixes) {
      if (
        name === other ||
        name.startsWith(`${other}_`) ||
        name.startsWith(`${other}:`) ||
        name.startsWith(`${other}/`)
      ) {
        return false;
      }
    }
    return name.startsWith("ao_") || name.startsWith("ao:") || name.startsWith("ao/");
  }

  function buildAOStreamSimple() {
    return (model: any, context: any, options?: any): any => {
      const stream = createAOEventStream();
      const partial: any = {
        role: "assistant",
        content: [],
        api: model.api || "ao-acp",
        provider: "ao",
        model: model.id,
        usage: {
          input: 0,
          output: 0,
          cacheRead: 0,
          cacheWrite: 0,
          totalTokens: 0,
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
        },
        stopReason: "stop",
        timestamp: Date.now(),
      };

      void (async () => {
        try {
          stream.push({ type: "start", partial });
          const promptText = extractLatestUserPrompt(context);
          let thinkingIdx = -1;
          let thinkingEnded = false;
          let textIdx = -1;
          let streamedAnyThinking = false;
          let streamedAnyText = false;

          const closeThinkingIfOpen = () => {
            if (thinkingIdx >= 0 && !thinkingEnded) {
              thinkingEnded = true;
              stream.push({
                type: "thinking_end",
                contentIndex: thinkingIdx,
                content: partial.content[thinkingIdx].thinking,
                partial,
              });
            }
          };

          const emitThinkingDelta = (chunk: string) => {
            if (!chunk) return;
            streamedAnyThinking = true;
            if (thinkingIdx < 0) {
              thinkingIdx = partial.content.length;
              partial.content.push({ type: "thinking", thinking: "" });
              stream.push({ type: "thinking_start", contentIndex: thinkingIdx, partial });
            }
            partial.content[thinkingIdx].thinking += chunk;
            stream.push({ type: "thinking_delta", contentIndex: thinkingIdx, delta: chunk, partial });
          };

          const emitTextDelta = (chunk: string) => {
            if (!chunk) return;
            closeThinkingIfOpen();
            streamedAnyText = true;
            if (textIdx < 0) {
              textIdx = partial.content.length;
              partial.content.push({ type: "text", text: "" });
              stream.push({ type: "text_start", contentIndex: textIdx, partial });
            }
            partial.content[textIdx].text += chunk;
            stream.push({ type: "text_delta", contentIndex: textIdx, delta: chunk, partial });
          };

          const res = await bridge.prompt(lastCwd, model.id, promptText, options?.signal, (upd) => {
            const { text, thinking } = extractUpdateDelta(upd);
            if (thinking) emitThinkingDelta(thinking);
            if (text) emitTextDelta(text);
          });

          if (!streamedAnyThinking) {
            const fallbackThinking = String(res?.thinking || res?.reasoning || "").trim();
            if (fallbackThinking) {
              emitThinkingDelta(fallbackThinking);
            }
          }
          closeThinkingIfOpen();

          if (!streamedAnyText) {
            const fallbackReply = String(res?.reply || res?.text || res?.output || "").trim();
            if (fallbackReply) {
              emitTextDelta(fallbackReply);
            }
          }
          if (textIdx >= 0) {
            stream.push({
              type: "text_end",
              contentIndex: textIdx,
              content: partial.content[textIdx].text,
              partial,
            });
          }

          if (res?.usage && typeof res.usage === "object") {
            const inp = Number(res.usage.prompt_tokens ?? res.usage.input_tokens ?? res.usage.input ?? 0);
            const out = Number(res.usage.completion_tokens ?? res.usage.output_tokens ?? res.usage.output ?? 0);
            partial.usage.input = inp;
            partial.usage.output = out;
            partial.usage.totalTokens = inp + out;
          }
          partial.stopReason = options?.signal?.aborted ? "aborted" : "stop";
          stream.push({ type: "done", reason: "stop", message: partial });
        } catch (err: any) {
          partial.stopReason = options?.signal?.aborted ? "aborted" : "error";
          partial.errorMessage = err instanceof Error ? err.message : String(err);
          stream.push({
            type: "error",
            reason: options?.signal?.aborted ? "aborted" : "error",
            error: partial,
          });
        }
      })();

      return stream;
    };
  }

  function registerAOProvider(models: PiModelDef[]): void {
    aoModels = models;
    pi.registerProvider("ao", {
      name: "AO",
      baseUrl: defaults.controlPlaneUrl,
      apiKey: "ao-session",
      api: "ao-acp" as any,
      models: aoModels,
      streamSimple: buildAOStreamSimple(),
    } as any);
  }

  // When defaulting to ao mode, register the AO provider synchronously during
  // extension load so Pi's initial model resolver sees AO models immediately
  // without printing a spurious "No models available" startup warning.
  if (defaults.mode === "ao") {
    try {
      const initialModels = fetchAOModelsSync(aoBin);
      if (initialModels.length > 0) {
        registerAOProvider(initialModels);
      }
    } catch {
      // session_start will retry asynchronously and surface any error cleanly.
    }
  }

  function updateStatus(ctx: ExtensionContext): void {
    if (!ctx.hasUI) return;
    if (activeMode === "ao") {
      const sid = bridge.getSessionId();
      ctx.ui.setStatus("ao", sid ? `AO: sandbox (${sid})` : "AO: sandbox");
    } else {
      ctx.ui.setStatus("ao", "AO: direct");
    }
  }

  function notify(ctx: ExtensionContext, msg: string, level: "info" | "warning" | "error" = "info"): void {
    if (ctx.hasUI) {
      ctx.ui.notify(msg, level);
    }
  }

  async function enterAOMode(ctx: ExtensionContext, refreshOnly = false): Promise<boolean> {
    lastCwd = ctx.cwd || process.cwd();
    let models: PiModelDef[];
    try {
      models = await fetchAOModels(aoBin);
    } catch (err: any) {
      const detail = err instanceof Error ? err.message : String(err);
      notify(ctx, `Cannot enter ao mode: failed to load models from ao-control (${detail})`, "error");
      return false;
    }
    if (models.length === 0) {
      notify(ctx, "Cannot enter ao mode: ao-control advertised zero available models (configure a provider and run /ao refresh)", "error");
      return false;
    }

    if (!refreshOnly && activeMode !== "ao") {
      savedDirectTools = pi.getActiveTools();
      if (ctx.model && ctx.model.provider !== "ao") {
        savedDirectModel = ctx.model;
      }
      // Hide every non-AO provider so Pi's model selector only exposes AO models.
      const toHide = new Set<string>();
      for (const m of ctx.modelRegistry.getAll()) {
        if (m.provider && m.provider !== "ao") {
          toHide.add(String(m.provider));
        }
      }
      hiddenProviders = [...toHide];
      for (const providerId of hiddenProviders) {
        pi.registerProvider(providerId, { models: [] } as any);
      }
    }

    registerAOProvider(models);
    if (typeof (ctx.modelRegistry as any)?.refresh === "function") {
      try {
        await (ctx.modelRegistry as any).refresh({ allowNetwork: false });
      } catch {
        // Registration already updated the provisional snapshot.
      }
    }

    // Restrict active tools to built-in AO MCP tools only (disabling local bash/read/write/edit).
    const aoTools = pi
      .getAllTools()
      .map((t) => t.name)
      .filter((name) => isBuiltinAOTool(name));
    pi.setActiveTools(aoTools);

    activeMode = "ao";

    // Select an AO model immediately.
    const preferredId = activeAOModel?.id && aoModels.some((m) => m.id === activeAOModel.id)
      ? activeAOModel.id
      : aoModels[0].id;
    const resolved = ctx.modelRegistry.find("ao", preferredId) ?? ctx.modelRegistry.find("ao", aoModels[0].id);
    if (resolved) {
      activeAOModel = resolved;
      await pi.setModel(resolved);
    }

    updateStatus(ctx);
    notify(
      ctx,
      `AO mode active: ${aoModels.length} model(s) loaded from ${defaults.controlPlaneUrl} (local tools disabled).`,
      "info",
    );
    return true;
  }

  async function enterDirectMode(ctx: ExtensionContext): Promise<void> {
    bridge.close();
    activeMode = "direct";
    activeAOModel = undefined;

    pi.unregisterProvider("ao");
    for (const providerId of hiddenProviders) {
      pi.unregisterProvider(providerId);
    }
    hiddenProviders = [];

    if (savedDirectTools) {
      pi.setActiveTools(savedDirectTools);
      savedDirectTools = null;
    }
    if (savedDirectModel) {
      await pi.setModel(savedDirectModel);
      savedDirectModel = undefined;
    }

    updateStatus(ctx);
    notify(ctx, "Direct mode active: local providers and tools restored.", "info");
  }

  pi.on("session_start", async (_event, ctx) => {
    lastCwd = ctx.cwd || process.cwd();
    if (defaults.mode === "ao") {
      // Fail closed: remain in "ao" mode blocking local host tools even if
      // ao-control is temporarily unreachable at startup.
      activeMode = "ao";
      const ok = await enterAOMode(ctx);
      if (!ok) {
        const aoTools = pi
          .getAllTools()
          .map((t) => t.name)
          .filter((name) => isBuiltinAOTool(name));
        pi.setActiveTools(aoTools);
        updateStatus(ctx);
      }
    } else {
      updateStatus(ctx);
    }
  });

  pi.on("session_shutdown", () => {
    bridge.close();
  });

  // Fail-closed isolation while in `ao` mode:
  // 1. Block any local host tool call outside built-in AO MCP tools.
  pi.on("tool_call", (event) => {
    if (activeMode !== "ao") return;
    const name = String((event as any).toolName || "");
    if (isBuiltinAOTool(name)) {
      return;
    }
    return {
      block: true,
      reason: `Blocked local tool '${name}' in ao mode: execution must run through AO. Use /ao direct to switch to local mode.`,
    };
  });

  // 2. Block `!cmd` / `!!cmd` local shell escapes while in `ao` mode.
  pi.on("user_bash", () => {
    if (activeMode !== "ao") return;
    return {
      result: {
        output: "Blocked in ao mode: local host shell execution is disabled. Run /ao direct to switch to direct mode.",
        exitCode: 1,
        cancelled: false,
        truncated: false,
      },
    };
  });

  // 3. Enforce AO-only model selection while in `ao` mode.
  pi.on("model_select", async (event, ctx) => {
    if (activeMode !== "ao") return;
    if (event.model?.provider === "ao") {
      activeAOModel = event.model;
      return;
    }
    notify(ctx, "Only AO-configured models are allowed in ao mode. Use /ao direct to use local providers.", "warning");
    const fallback = activeAOModel ?? (aoModels[0] ? ctx.modelRegistry.find("ao", aoModels[0].id) : undefined);
    if (fallback) {
      await pi.setModel(fallback);
    }
  });

  // 4. Fail closed if a direct provider HTTP request is ever attempted in `ao` mode.
  pi.on("before_provider_request", (_event, ctx) => {
    if (activeMode === "ao" && ctx.model?.provider !== "ao") {
      throw new Error("Blocked non-AO provider request in ao mode. Switch to an AO model or run /ao direct.");
    }
  });

  pi.registerCommand("ao", {
    description: "Switch between ao (sandboxed, AO models only) and direct mode: /ao [ao|direct|toggle|refresh|status]",
    getArgumentCompletions: (prefix) => {
      const opts = ["ao", "direct", "toggle", "refresh", "status"];
      const filtered = opts.filter((o) => o.startsWith(prefix.trim().toLowerCase()));
      return filtered.map((value) => ({ value, label: value }));
    },
    handler: async (args, ctx) => {
      const sub = args.trim().toLowerCase();
      if (!sub || sub === "toggle") {
        if (activeMode === "ao") {
          await enterDirectMode(ctx);
        } else {
          await enterAOMode(ctx);
        }
        return;
      }
      if (sub === "ao" || sub === "on" || sub === "sandbox") {
        await enterAOMode(ctx, activeMode === "ao");
        return;
      }
      if (sub === "direct" || sub === "off") {
        await enterDirectMode(ctx);
        return;
      }
      if (sub === "refresh") {
        if (activeMode === "ao") {
          await enterAOMode(ctx, true);
        } else {
          notify(ctx, "Not in ao mode. Run /ao on to load AO models and enter ao mode.", "info");
        }
        return;
      }
      if (sub === "status") {
        const sid = bridge.getSessionId() || "not started";
        const model = ctx.model ? `${ctx.model.provider}/${ctx.model.id}` : "none";
        notify(
          ctx,
          `mode=${activeMode} | model=${model} | ao_models=${aoModels.length} | session=${sid} | url=${defaults.controlPlaneUrl}`,
          "info",
        );
        return;
      }
      notify(ctx, "Usage: /ao [ao|direct|toggle|refresh|status]", "warning");
    },
  });
}
