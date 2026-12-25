import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import SessionsPage from "../src/components/SessionsPage.svelte";
import WorkerPane from "../src/components/WorkerPane.svelte";
import { api, projectApi } from "../src/lib/api";
import { clearAuthExpired, session, setActiveTenant } from "../src/lib/identity.svelte";
import type { GraphNode } from "../src/lib/types";

class FakeEventSource {
  static instances: FakeEventSource[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  closed = false;
  private listeners = new Map<string, ((ev: MessageEvent) => void)[]>();

  constructor(public url: string, public init?: EventSourceInit) {
    FakeEventSource.instances.push(this);
  }

  addEventListener(type: string, fn: (ev: MessageEvent) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
  }

  emit(type: string, payload: unknown) {
    const ev = { data: typeof payload === "string" ? payload : JSON.stringify(payload) } as MessageEvent;
    if (type === "message") this.onmessage?.(ev);
    for (const fn of this.listeners.get(type) ?? []) fn(ev);
  }

  triggerError() {
    this.onerror?.();
  }

  close() {
    this.closed = true;
  }
}

let app: ReturnType<typeof mount> | undefined;

async function settle(n = 8) {
  for (let i = 0; i < n; i++) {
    await tick();
    await Promise.resolve();
  }
  flushSync();
}

function jsonResp(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

beforeEach(() => {
  FakeEventSource.instances = [];
  clearAuthExpired();
  sessionStorage.clear();
  session.identity = {
    id: "oidc|dev",
    name: "Dev",
    email: "dev@example.com",
    roles: ["operator", "planner", "approver"],
    tenant_id: "tenant-1",
  };
  setActiveTenant("tenant-1");
  session.mode = "local";
  vi.stubGlobal("EventSource", FakeEventSource);
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  if (app) unmount(app);
  app = undefined;
  document.body.innerHTML = "";
  clearAuthExpired();
  session.identity = null;
  setActiveTenant("");
});

describe("SessionsPage lifecycle and SSE auth-expiry teardown", () => {
  it("creates a session with model, profile, workclass, and workspace, and executes checkpoint, interrupt, permit, steer, and stop", async () => {
    const calls: { url: string; method: string; body: unknown }[] = [];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      const body = init?.body ? JSON.parse(String(init.body)) : undefined;
      calls.push({ url, method, body });

      if (url === "/api/v1/sessions?all=true" && method === "GET") {
        return jsonResp({ sessions: [], total: 0 });
      }
      if (url === "/api/v1/models" && method === "GET") {
        return jsonResp({
          models: [{
            id: "anthropic/claude-sonnet",
            model: "claude-sonnet",
            provider: "anthropic",
            scope: "org",
            billing_mode: "api",
            available: true,
          }],
        });
      }
      if (url === "/api/v1/sessions" && method === "POST") {
        return jsonResp({
          session: {
            id: "sess-1",
            status: "running",
            model: "anthropic/claude-sonnet",
            profile: "standard",
            workclass: "feature-dev",
            workspace_uri: "scratch://dev",
            worker_id: "worker-a",
          },
        }, 201);
      }
      return jsonResp({ ok: true });
    });

    app = mount(SessionsPage, { target: document.body, props: { slug: "example-app", projectName: "Example App" } });
    await settle();

    // Fill profile, workclass, and workspace inputs
    const profileInput = document.querySelector<HTMLInputElement>("[data-session-profile]")!;
    const wcInput = document.querySelector<HTMLInputElement>("[data-session-workclass]")!;
    const wsInput = document.querySelector<HTMLInputElement>("[data-session-workspace]")!;
    profileInput.value = "standard";
    profileInput.dispatchEvent(new Event("input", { bubbles: true }));
    wcInput.value = "feature-dev";
    wcInput.dispatchEvent(new Event("input", { bubbles: true }));
    wsInput.value = "scratch://dev";
    wsInput.dispatchEvent(new Event("input", { bubbles: true }));
    await settle();

    document.querySelector<HTMLButtonElement>('[data-act="new-session"]')!.click();
    await settle();

    const createCall = calls.find((c) => c.url === "/api/v1/sessions" && c.method === "POST");
    expect(createCall?.body).toMatchObject({
      model: "anthropic/claude-sonnet",
      profile: "standard",
      workclass: "feature-dev",
      workspace: "scratch://dev",
      workspace_uri: "scratch://dev",
    });
    expect(document.body.textContent).toContain("worker-a");

    // SSE stream opened for sess-1 with tenant_id query param
    const es = FakeEventSource.instances.at(-1)!;
    expect(es.url).toBe("/api/v1/sessions/sess-1/events?tenant_id=tenant-1");

    // Emit permission request and click Allow option -> permit command
    es.emit("permission", {
      seq: 1,
      time: "2026-12-25T00:00:00Z",
      type: "permission",
      id: "perm-1",
      request: {
        toolCall: { title: "Run tests?" },
        options: [{ optionId: "allow_once", name: "Allow once", kind: "allow" }],
      },
    });
    await settle();
    const permitBtn = Array.from(document.querySelectorAll<HTMLButtonElement>("button")).find(
      (b) => b.textContent?.includes("Allow once"),
    );
    expect(permitBtn).toBeDefined();
    permitBtn!.click();
    await settle();
    expect(calls.some((c) => c.url === "/api/v1/sessions/sess-1/commands" && JSON.stringify(c.body) === JSON.stringify({ op: "permit", id: "perm-1", option_id: "allow_once" }))).toBe(true);

    // Checkpoint
    const checkpointBtn = Array.from(document.querySelectorAll<HTMLButtonElement>("button")).find(
      (b) => b.textContent?.trim() === "Checkpoint",
    )!;
    checkpointBtn.click();
    await settle();
    expect(calls.some((c) => c.url === "/api/v1/sessions/sess-1/checkpoint" && c.method === "POST")).toBe(true);

    // Interrupt
    const interruptBtn = Array.from(document.querySelectorAll<HTMLButtonElement>("button")).find(
      (b) => b.textContent?.trim() === "Interrupt",
    )!;
    interruptBtn.click();
    await settle();
    expect(calls.some((c) => c.url === "/api/v1/sessions/sess-1/commands" && JSON.stringify(c.body) === JSON.stringify({ op: "interrupt" }))).toBe(true);

    // Steer via composer
    const promptInput = document.querySelector<HTMLInputElement>('form[data-session-steer="sess-1"] input')!;
    promptInput.value = "Focus on unit tests";
    promptInput.dispatchEvent(new Event("input", { bubbles: true }));
    await settle();
    document.querySelector<HTMLFormElement>('form[data-session-steer="sess-1"]')!.dispatchEvent(
      new Event("submit", { bubbles: true, cancelable: true }),
    );
    await settle();
    expect(calls.some((c) => c.url === "/api/v1/sessions/sess-1/commands" && JSON.stringify(c.body) === JSON.stringify({ op: "steer", text: "Focus on unit tests" }))).toBe(true);

    // Stop
    const stopBtn = Array.from(document.querySelectorAll<HTMLButtonElement>("button")).find(
      (b) => b.textContent?.trim() === "Stop",
    )!;
    stopBtn.click();
    await settle();
    expect(calls.some((c) => c.url === "/api/v1/sessions/sess-1/stop" && c.method === "POST")).toBe(true);
  });

  it("closes SessionsPage EventSource on SSE error when /api/me reports 401 auth expiry", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/v1/sessions?all=true") {
        return jsonResp({ sessions: [{ id: "sess-exp", status: "running" }], total: 1 });
      }
      if (url === "/api/v1/models") return jsonResp({ models: [] });
      if (url === "/api/me") return jsonResp({ error: { code: "unauthorized" } }, 401);
      return jsonResp({}, 404);
    });

    app = mount(SessionsPage, { target: document.body, props: { slug: "example-app" } });
    await settle();

    const es = FakeEventSource.instances.at(-1)!;
    expect(es.closed).toBe(false);
    es.triggerError();
    await settle();

    expect(session.authExpired).toBe(true);
    expect(es.closed).toBe(true);
  });

  it("closes WorkerPane EventSource on SSE error when /api/me reports 401 auth expiry", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      if (String(input) === "/api/me") return jsonResp({ error: { code: "unauthorized" } }, 401);
      return jsonResp({}, 404);
    });

    const node: GraphNode = {
      plan_key: "chg/s1",
      change: "chg",
      kind: "story",
      title: "Story 1",
      status: "synced",
      covers: [],
      acceptance_criteria: [],
      approval: "approved",
      has_spec: true,
      depth: 0,
      deliverable_kind: "story",
      tracker: null,
      runtime: { status: "running", stage: "build", session_id: "ws-exp-1" },
    };

    app = mount(WorkerPane, { target: document.body, props: { node, onclose: () => {} } });
    await settle();

    const es = FakeEventSource.instances.at(-1)!;
    expect(es.url).toBe("/api/ao/workstreams/ws-exp-1/events?tenant_id=tenant-1");
    expect(es.closed).toBe(false);

    es.triggerError();
    await settle();

    expect(session.authExpired).toBe(true);
    expect(es.closed).toBe(true);
  });

  it("appends ?tenant_id= to graph, session, and workstream SSE URLs when activeTenant is set", () => {
    setActiveTenant("tenant-xyz");
    expect(projectApi("demo").events).toBe("/api/projects/demo/events?tenant_id=tenant-xyz");
    expect(api.sessionEventsUrl("s-1")).toBe("/api/v1/sessions/s-1/events?tenant_id=tenant-xyz");
    expect(api.workstreamEventsUrl("ws-1")).toBe("/api/ao/workstreams/ws-1/events?tenant_id=tenant-xyz");

    setActiveTenant("");
    expect(projectApi("demo").events).toBe("/api/projects/demo/events");
    expect(api.sessionEventsUrl("s-1")).toBe("/api/v1/sessions/s-1/events");
    expect(api.workstreamEventsUrl("ws-1")).toBe("/api/ao/workstreams/ws-1/events");
  });
});
