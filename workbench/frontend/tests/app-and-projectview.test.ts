import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import App from "../src/App.svelte";
import ProjectView from "../src/components/ProjectView.svelte";
import { clearAuthExpired, session, setActiveTenant } from "../src/lib/identity.svelte";
import { emptyView } from "../src/lib/router";
import { graph, node } from "./fixtures";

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

class FakeEventSource {
  listeners = new Map<string, ((e: MessageEvent) => void)[]>();
  onerror: (() => void) | null = null;
  closed = false;
  constructor(public url: string) {}
  addEventListener(type: string, fn: (e: MessageEvent) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
  }
  close() {
    this.closed = true;
  }
}

beforeEach(() => {
  clearAuthExpired();
  sessionStorage.clear();
  session.identity = null;
  session.about = null;
  session.mode = "local";
  session.tenants = [];
  setActiveTenant("");
  location.hash = "#/";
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
  session.tenants = [];
  setActiveTenant("");
});

describe("App bootstrap, signin error, and auth-expired banner", () => {
  it("bootstraps /api/me, populates tenant/MFA identity, and renders ProjectsPage", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/me") {
        return jsonResp({
          signed_in: true,
          mode: "oidc",
          tenant_id: "tenant-acme",
          has_mfa: true,
          identity: {
            id: "oidc|alice",
            name: "Alice",
            email: "alice@example.com",
            roles: ["operator", "planner", "approver"],
            tenant_id: "tenant-acme",
            has_mfa: true,
          },
        });
      }
      if (url === "/api/v1/tenants") return jsonResp({ tenants: [{ id: "tenant-acme", name: "Acme" }] });
      if (url === "/api/about") return jsonResp({ license: "Apache-2.0", source_url: "https://example.com/repo" });
      if (url === "/api/projects") return jsonResp({ projects: [] });
      return jsonResp({}, 404);
    });

    app = mount(App, { target: document.body });
    await settle();

    expect(session.identity?.tenant_id).toBe("tenant-acme");
    expect(session.identity?.has_mfa).toBe(true);
    expect(session.activeTenant).toBe("tenant-acme");
    expect(document.body.textContent).toContain("No projects configured");
  });

  it("extracts #/signin?error=no_role onto Login and uses vendor-neutral proxy copy", async () => {
    location.hash = "#/signin?error=no_role";
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/me") return jsonResp({ error: { code: "unauthorized", message: "sign in" } }, 401);
      if (url === "/api/auth/mode") return jsonResp({ mode: "proxy" });
      if (url === "/api/about") return jsonResp({ license: "Apache-2.0", source_url: "https://example.com/repo" });
      return jsonResp({}, 404);
    });

    app = mount(App, { target: document.body });
    await settle();

    expect(location.hash).toBe("#/");
    expect(document.querySelector('[role="alert"]')?.textContent).toContain("no role in the plan workbench");
    expect(document.body.textContent).toContain("through your identity provider");
    expect(document.body.textContent).not.toContain("Authentik");
  });

  it("shows the auth-expired banner when session.authExpired flips true", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/me") {
        return jsonResp({
          signed_in: true,
          mode: "local",
          identity: { id: "local|op", name: "Op", email: "op@example.com", roles: ["operator"] },
        });
      }
      if (url === "/api/projects") return jsonResp({ projects: [] });
      return jsonResp({}, 404);
    });

    app = mount(App, { target: document.body });
    await settle();
    expect(document.querySelector("[data-auth-expired]")).toBeNull();

    session.authExpired = true;
    await settle();
    const banner = document.querySelector("[data-auth-expired]");
    expect(banner).not.toBeNull();
    expect(banner?.textContent).toContain("Your session expired");
  });
});

describe("ProjectView error differentiation (401 / 403-MFA / 403-role / 404 / 500)", () => {
  beforeEach(() => {
    session.identity = {
      id: "oidc|op",
      name: "Op",
      email: "op@example.com",
      roles: ["operator", "planner", "approver"],
      tenant_id: "t1",
    };
  });

  it("calls onmissing() ONLY for 404 Not Found", async () => {
    const onmissing = vi.fn();
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      jsonResp({ error: { code: "not_found", message: "project not found" } }, 404),
    );

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "ghost", page: "home", view: emptyView(), onmissing },
    });
    await settle();

    expect(onmissing).toHaveBeenCalledTimes(1);
  });

  it("shows auth-expired error on 401 without calling onmissing()", async () => {
    const onmissing = vi.fn();
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      jsonResp({ error: { code: "unauthorized", message: "expired" } }, 401),
    );

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "demo", page: "home", view: emptyView(), onmissing },
    });
    await settle();

    expect(onmissing).not.toHaveBeenCalled();
    expect(document.querySelector('[data-project-error="auth"]')?.textContent).toContain("Session expired");
  });

  it("distinguishes 403 mfa_required from 403 role_required on load", async () => {
    const onmissing = vi.fn();
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      jsonResp({ error: { code: "mfa_required", message: "MFA step-up required" } }, 403),
    );

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "demo", page: "home", view: emptyView(), onmissing },
    });
    await settle();

    expect(onmissing).not.toHaveBeenCalled();
    expect(document.querySelector('[data-project-error="mfa"]')?.textContent).toContain("MFA");

    unmount(app);
    document.body.innerHTML = "";
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      jsonResp({ error: { code: "role_required", message: "operator role required" } }, 403),
    );

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "demo", page: "home", view: emptyView(), onmissing },
    });
    await settle();

    expect(onmissing).not.toHaveBeenCalled();
    expect(document.querySelector('[data-project-error="forbidden"]')?.textContent).toContain("Access denied");
  });

  it("shows retryable server error on 500 without redirecting", async () => {
    const onmissing = vi.fn();
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      jsonResp({ error: { code: "internal", message: "database unavailable" } }, 500),
    );

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "demo", page: "home", view: emptyView(), onmissing },
    });
    await settle();

    expect(onmissing).not.toHaveBeenCalled();
    const panel = document.querySelector('[data-project-error="server"]');
    expect(panel?.textContent).toContain("database unavailable");

    const beforeCalls = fetchSpy.mock.calls.length;
    panel?.querySelector<HTMLButtonElement>("button.primary")?.click();
    await settle();
    expect(fetchSpy.mock.calls.length).toBeGreaterThan(beforeCalls);
  });

  it("surfaces distinct MFA vs approver-role messages on story approval 403", async () => {
    const doc = graph([
      node("chg", { approval: "draft" }),
      node("chg/s1", { approval: "draft", plan_status: "draft", story_id: "st-1" }),
    ]);
    const gateItem = {
      id: "att-1",
      kind: "approval_gate",
      category: "runtime",
      source: "control",
      severity: "high",
      title: "Approve chg/s1",
      summary: "Ready for approval",
      status: "pending",
      decision_mode: "runtime_hitl",
      decision_command: "",
      workstream_id: "ws-1",
      gate_id: "gate-1",
      project: "demo",
      environment: "",
      url: "",
      metadata: {},
      created_at: 1,
      updated_at: 1,
      resolved_at: null,
      resolved_by: null,
      resolution: null,
      resolution_reason: null,
    };
    doc.home = {
      generated_at: 1,
      plan: { valid: true, errors: 0, has_graph: true },
      not_ready: [],
      deliveries: [],
      goals_drift: null,
      needs_person: { total: 1, approve: 1, approve_stories: 1, spec: 0, operator: 0, nearest: "chg/s1" },
      attention_inbox: {
        items: [gateItem],
        groups: [{ id: "runtime", title: "Runtime & HITL", count: 1, items: [gateItem] }],
        counts: { total: 1, by_severity: { high: 1 }, by_group: { runtime: 1 }, by_kind: { approval_gate: 1 }, by_category: { runtime: 1 } },
      },
    };

    let gateCalls = 0;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/projects/demo") {
        return jsonResp({ project: { slug: "demo", name: "Demo", store_path: "/spec", epics: 1, stories: 1, valid: true, errors: 0 } });
      }
      if (url === "/api/projects/demo/graph") return jsonResp(doc);
      if (url === "/api/projects/demo/egress/usage") return jsonResp({ configured: false, jobs: {}, workstreams: {}, overrides: [] });
      if (url === "/api/ao/gates/gate-1/decision") {
        gateCalls++;
        if (gateCalls === 1) {
          return jsonResp({ error: { code: "mfa_required", message: "this action requires MFA step-up authentication" } }, 403);
        }
        return jsonResp({ error: { code: "role_required", message: "this action requires the approver role" } }, 403);
      }
      return jsonResp({}, 404);
    });

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "demo", page: "home", view: emptyView(), onmissing: vi.fn() },
    });
    await settle();

    const approveBtn = document.querySelector<HTMLButtonElement>('[data-gate-actions="gate-1"] button.go')!;
    expect(approveBtn).not.toBeNull();

    approveBtn.click();
    await settle();
    expect(document.body.textContent).toContain("MFA step-up authentication");

    approveBtn.click();
    await settle();
    expect(document.body.textContent).toContain("requires the approver role");
  });

  it("does not leak an EventSource if unmounted while initial project fetch is still pending", async () => {
    let createdSources = 0;
    class TrackingEventSource extends FakeEventSource {
      constructor(url: string) {
        super(url);
        createdSources++;
      }
    }
    vi.stubGlobal("EventSource", TrackingEventSource);

    let resolveProject!: (r: Response) => void;
    vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
      const url = String(input);
      if (url === "/api/projects/demo") {
        return new Promise<Response>((resolve) => { resolveProject = resolve; });
      }
      return Promise.resolve(jsonResp(graph([])));
    });

    app = mount(ProjectView, {
      target: document.body,
      props: { slug: "demo", page: "home", view: emptyView(), onmissing: vi.fn() },
    });
    await settle(2);

    // Unmount before /api/projects/demo resolves
    unmount(app);
    app = undefined;
    resolveProject(jsonResp({ project: { slug: "demo", name: "Demo", store_path: "/spec", epics: 0, stories: 0, valid: true, errors: 0 } }));
    await settle();

    expect(createdSources).toBe(0);
  });
});
