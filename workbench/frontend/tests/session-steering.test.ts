import { flushSync, mount, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import SessionsPage from "../src/components/SessionsPage.svelte";
import WorkerPane from "../src/components/WorkerPane.svelte";
import { session } from "../src/lib/identity.svelte";
import { formatRoute, parseRoute } from "../src/lib/router";
import { node as makeNode } from "./fixtures";

class FakeEventSource {
  static instances: FakeEventSource[] = [];
  url: string;
  onopen: (() => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  listeners = new Map<string, Array<(ev: MessageEvent) => void>>();
  closed = false;

  constructor(url: string) {
    this.url = url;
    FakeEventSource.instances.push(this);
  }

  addEventListener(type: string, fn: (ev: MessageEvent) => void) {
    const arr = this.listeners.get(type) ?? [];
    arr.push(fn);
    this.listeners.set(type, arr);
  }

  emit(type: string, data: unknown) {
    const ev = { data: JSON.stringify(data) } as MessageEvent;
    if (type === "message") {
      this.onmessage?.(ev);
      return;
    }
    for (const fn of this.listeners.get(type) ?? []) {
      fn(ev);
    }
  }

  close() {
    this.closed = true;
  }
}

describe("remote session watching and steering UI", () => {
  const originalEventSource = globalThis.EventSource;
  const originalFetch = globalThis.fetch;

  beforeEach(() => {
    FakeEventSource.instances = [];
    // @ts-expect-error test mock
    globalThis.EventSource = FakeEventSource;
    session.identity = { id: "user:op", name: "Operator", email: "op@example.com", roles: ["operator", "approver"] };
    session.authExpired = false;
  });

  afterEach(() => {
    globalThis.EventSource = originalEventSource;
    globalThis.fetch = originalFetch;
    document.body.innerHTML = "";
  });

  it("parses and formats the sessions route", () => {
    const r = parseRoute("#/p/demo/sessions");
    expect(r).toEqual({
      name: "project",
      slug: "demo",
      page: "sessions",
      view: { epic: null, selected: null, showCross: true },
    });
    expect(formatRoute(r)).toBe("#/p/demo/sessions");
  });

  it("watches live SSE events and sends steer commands from WorkerPane", async () => {
    const fetchMock = vi.fn(async () => new Response(JSON.stringify({ ok: true }), { status: 200 }));
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const storyNode = makeNode("epic-a/story-1", {
      story_id: "story-1",
      title: "Run story",
      plan_status: "building",
      runtime: { status: "running", session_id: "ws-live-1" },
      run_state: {
        status: "running",
        worker: "worker-1",
        workstream_id: "ws-live-1",
        slot: 1,
        why: "executing",
        release: null,
        kind: "engineering",
        action: null,
        phase: null,
        step: "execute_session",
        pull: null,
      },
    });

    const target = document.createElement("div");
    document.body.appendChild(target);
    const comp = mount(WorkerPane, { target, props: { node: storyNode, onclose: () => {} } });
    flushSync();

    expect(FakeEventSource.instances).toHaveLength(1);
    expect(FakeEventSource.instances[0].url).toBe("/api/ao/workstreams/ws-live-1/events");

    FakeEventSource.instances[0].emit("update", {
      seq: 1,
      time: new Date().toISOString(),
      type: "update",
      update: { update: { sessionUpdate: "agent_message_chunk", content: { text: "Hello from live worker" } } },
    });
    flushSync();
    expect(target.textContent).toContain("Hello from live worker");

    const input = target.querySelector<HTMLInputElement>('input[aria-label="Steer session"]');
    const form = target.querySelector<HTMLFormElement>('form[data-steer-form="ws-live-1"]');
    expect(input).not.toBeNull();
    expect(form).not.toBeNull();
    input!.value = "Check edge cases";
    input!.dispatchEvent(new Event("input", { bubbles: true }));
    flushSync();

    form!.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalled());

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/ao/workstreams/ws-live-1/commands");
    expect(JSON.parse(String(init.body))).toEqual({ op: "steer", text: "Check edge cases" });

    unmount(comp);
    expect(FakeEventSource.instances[0].closed).toBe(true);
  });

  it("loads, watches, and steers interactive sessions in SessionsPage", async () => {
    const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
      if (url.startsWith("/api/v1/sessions") && (!init?.method || init.method === "GET")) {
        return new Response(
          JSON.stringify({ sessions: [{ id: "isess-1", status: "running", model: "build", worker_host: "worker-1" }], total: 1 }),
          { status: 200 },
        );
      }
      if (url === "/api/v1/models") {
        return new Response(JSON.stringify({ models: [{ id: "build", alias: "build" }], default_model: "build" }), { status: 200 });
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const target = document.createElement("div");
    document.body.appendChild(target);
    const comp = mount(SessionsPage, { target, props: { slug: "demo", projectName: "Demo", tabs: [] } });

    await vi.waitFor(() => expect(target.querySelector('button[data-session-id="isess-1"]')).not.toBeNull());
    await vi.waitFor(() => expect(FakeEventSource.instances.some((es) => es.url === "/api/v1/sessions/isess-1/events")).toBe(true));

    const es = FakeEventSource.instances.find((i) => i.url === "/api/v1/sessions/isess-1/events")!;
    es.emit("message", { text: "Interactive session ready" });
    flushSync();
    expect(target.textContent).toContain("Interactive session ready");

    const input = target.querySelector<HTMLInputElement>('input[aria-label="Session prompt"]');
    const form = target.querySelector<HTMLFormElement>('form[data-session-steer="isess-1"]');
    input!.value = "Run make test";
    input!.dispatchEvent(new Event("input", { bubbles: true }));
    flushSync();
    form!.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));

    await vi.waitFor(() =>
      expect(fetchMock.mock.calls.some(([u]) => u === "/api/v1/sessions/isess-1/commands")).toBe(true),
    );
    unmount(comp);
  });
});
