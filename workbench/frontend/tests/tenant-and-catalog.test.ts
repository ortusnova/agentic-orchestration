import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import CatalogPage from "../src/components/CatalogPage.svelte";
import OperationsPage from "../src/components/OperationsPage.svelte";
import TopBar from "../src/components/TopBar.svelte";
import { api } from "../src/lib/api";
import {
  can,
  clearAuthExpired,
  hasMfa,
  session,
  setActiveTenant,
  setAvailableTenants,
  syncIdentityFromMe,
} from "../src/lib/identity.svelte";
import { installClientErrorHandlers, resetTelemetryForTests } from "../src/lib/telemetry";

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
  clearAuthExpired();
  resetTelemetryForTests();
  sessionStorage.clear();
  session.identity = null;
  session.tenants = [];
  session.about = null;
  setActiveTenant("");
});

afterEach(() => {
  vi.restoreAllMocks();
  if (app) unmount(app);
  app = undefined;
  document.body.innerHTML = "";
  clearAuthExpired();
  session.identity = null;
  session.tenants = [];
  setActiveTenant("");
});

describe("multi-tenant identity, X-Tenant-ID propagation, and TopBar switcher", () => {
  it("parses /api/me claims, preserves discovered tenants across switches, and sends X-Tenant-ID", async () => {
    setAvailableTenants([
      { id: "tenant-alpha", name: "Alpha Corp" },
      { id: "tenant-beta", name: "Beta LLC" },
    ]);
    // Real /api/me omits `tenants` — syncIdentityFromMe MUST preserve existing session.tenants!
    syncIdentityFromMe({
      signed_in: true,
      mode: "oidc",
      tenant_id: "tenant-alpha",
      org_id: "org-1",
      groups: ["eng", "approvers"],
      has_mfa: true,
      auth_method: "oidc",
      can_approve: true,
      can_plan: true,
      can_operate: true,
      identity: {
        id: "oidc|alice",
        name: "Alice",
        email: "alice@example.com",
        roles: ["operator", "planner", "approver"],
      },
    });

    expect(session.identity?.tenant_id).toBe("tenant-alpha");
    expect(session.identity?.org_id).toBe("org-1");
    expect(session.identity?.groups).toEqual(["eng", "approvers"]);
    expect(hasMfa()).toBe(true);
    expect(can("approver")).toBe(true);
    expect(session.activeTenant).toBe("tenant-alpha");
    expect(session.tenants.map((t) => t.id)).toEqual(["tenant-alpha", "tenant-beta"]);

    const seenHeaders: Record<string, string>[] = [];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (_input, init) => {
      seenHeaders.push((init?.headers ?? {}) as Record<string, string>);
      // Real /api/me again omits `tenants`
      return jsonResp({
        signed_in: true,
        mode: "oidc",
        tenant_id: "tenant-beta",
        identity: {
          id: "oidc|alice",
          name: "Alice",
          email: "alice@example.com",
          roles: ["operator", "planner", "approver"],
          tenant_id: "tenant-beta",
        },
        projects: [],
      });
    });

    app = mount(TopBar, {
      target: document.body,
      props: {
        crumbs: [{ label: "Projects", href: "#/" }, { label: "Example App" }],
        tabs: [
          { label: "Home", href: "#/p/example-app", current: true },
          { label: "Catalog", href: "#/p/example-app/catalog", current: false },
        ],
      },
    });
    await settle();

    expect(document.querySelector("[data-mfa-verified]")?.textContent).toBe("MFA");
    const switcher = document.querySelector<HTMLSelectElement>("[data-tenant-switcher]")!;
    expect(switcher).not.toBeNull();
    expect(switcher.value).toBe("tenant-alpha");

    // Switch tenant to tenant-beta
    switcher.value = "tenant-beta";
    switcher.dispatchEvent(new Event("change", { bubbles: true }));
    await settle();

    expect(session.activeTenant).toBe("tenant-beta");
    // Switcher must still keep both tenants!
    expect(session.tenants.map((t) => t.id)).toEqual(["tenant-alpha", "tenant-beta"]);
    expect(document.querySelector<HTMLSelectElement>("[data-tenant-switcher]")).not.toBeNull();

    await api.projects();
    expect(seenHeaders.at(-1)?.["X-Tenant-ID"]).toBe("tenant-beta");
  });

  it("reverts activeTenant and surfaces an alert when switching to an unauthorized tenant returns 403", async () => {
    setAvailableTenants([
      { id: "tenant-alpha", name: "Alpha Corp" },
      { id: "tenant-denied", name: "Denied Corp" },
    ]);
    syncIdentityFromMe({
      signed_in: true,
      mode: "oidc",
      tenant_id: "tenant-alpha",
      identity: {
        id: "oidc|alice",
        name: "Alice",
        email: "alice@example.com",
        roles: ["operator"],
      },
    });

    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      jsonResp({ error: { code: "tenant_forbidden", message: "membership denied for tenant-denied" } }, 403),
    );

    app = mount(TopBar, {
      target: document.body,
      props: { crumbs: [{ label: "Projects" }] },
    });
    await settle();

    const switcher = document.querySelector<HTMLSelectElement>("[data-tenant-switcher]")!;
    switcher.value = "tenant-denied";
    switcher.dispatchEvent(new Event("change", { bubbles: true }));
    await settle();

    expect(session.activeTenant).toBe("tenant-alpha");
    expect(switcher.value).toBe("tenant-alpha");
    expect(document.querySelector("[data-tenant-error]")?.textContent).toContain("membership denied");
  });
});

describe("CatalogPage (exact Go wire DTOs & cross-tenant race guard)", () => {
  it("loads and renders exact ao-control DTOs (total_cost_usd, config_json, enabled, spec_store_path, forge_kind)", async () => {
    session.identity = { id: "oidc|op", name: "Op", email: "op@example.com", roles: ["operator"], tenant_id: "tenant-a" };
    setActiveTenant("tenant-a");

    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = String(input);
      expect(((init?.headers ?? {}) as Record<string, string>)["X-Tenant-ID"]).toBe("tenant-a");
      if (url === "/api/v1/flows") {
        return jsonResp({
          flows: [{
            id: "f1",
            slug: "feature-dev",
            name: "Feature Dev",
            workclass: "feature-dev",
            enabled: true,
            default_budget_usd: 15,
            steps: [{ id: "s1", name: "Implement", kind: "agent" }],
            gates: [{ after_step: "s1", kind: "approval" }],
          }],
        });
      }
      if (url === "/api/v1/catalog/workclasses") {
        return jsonResp({
          workclasses: [{
            id: "wc-1",
            name: "standard-eng",
            description: "Standard engineering policy",
            config_json: JSON.stringify({ max_budget_usd: 25, tier: "medium" }),
            enabled: true,
          }],
        });
      }
      if (url === "/api/v1/catalog/projects") {
        return jsonResp({
          projects: [{
            id: "p1",
            slug: "example-app",
            name: "Example App",
            default_branch: "main",
            spec_store_path: "/srv/specs/example-app",
          }],
        });
      }
      if (url === "/api/v1/catalog/repositories") {
        return jsonResp({
          repositories: [{
            id: "r1",
            project_id: "p1",
            forge_kind: "github",
            slug: "example-org/example-app",
            default_branch: "main",
          }],
        });
      }
      if (url.startsWith("/api/v1/metering/usage")) {
        return jsonResp({
          records: [{ id: "u1", provider: "anthropic", model: "sonnet", billing_mode: "api", input_tokens: 1000, output_tokens: 500, cost_usd: 1.25 }],
          aggregate: { record_count: 1, input_tokens: 1000, output_tokens: 500, cached_tokens: 0, total_tokens: 1500, total_cost_usd: 4.75 },
        });
      }
      if (url === "/api/v1/metering/quotas") {
        return jsonResp({
          quotas: [{ id: "q1", scope: "tenant", scope_id: "tenant-a", period: "daily", limit_usd: 100, spent_usd: 12.5, limit_tokens: 1000000, spent_tokens: 50000 }],
        });
      }
      return jsonResp({}, 404);
    });

    app = mount(CatalogPage, { target: document.body, props: { slug: "example-app", projectName: "Example App" } });
    await settle();

    expect(document.querySelector('[data-flow="feature-dev"]')?.textContent).toContain("Feature Dev");
    const wcText = document.querySelector('[data-workclass="wc-1"]')?.textContent ?? "";
    expect(wcText).toContain("standard-eng");
    expect(wcText).toContain("enabled");
    expect(wcText).toContain("max_budget_usd: 25");
    expect(document.querySelector('[data-catalog-project="example-app"]')?.textContent).toContain("/srv/specs/example-app");
    expect(document.querySelector('[data-catalog-repo="example-org/example-app"]')?.textContent).toContain("github");
    expect(document.querySelector("[data-metering-aggregate]")?.textContent).toContain("$4.75");
    expect(document.querySelector('[data-quota-id="q1"]')?.textContent).toContain("$12.50 / $100.00");
  });

  it("drops stale out-of-order Tenant A responses when Tenant B is active", async () => {
    session.identity = { id: "oidc|op", name: "Op", email: "op@example.com", roles: ["operator"], tenant_id: "tenant-a" };
    setActiveTenant("tenant-a");

    let resolveTenantAFlows!: (r: Response) => void;
    vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
      const url = String(input);
      const tenant = ((init?.headers ?? {}) as Record<string, string>)["X-Tenant-ID"];
      if (url === "/api/v1/flows" && tenant === "tenant-a") {
        return new Promise<Response>((resolve) => { resolveTenantAFlows = resolve; });
      }
      if (url === "/api/v1/flows" && tenant === "tenant-b") {
        return Promise.resolve(jsonResp({
          flows: [{ id: "fb", slug: "tenant-b-flow", name: "Tenant B Flow", enabled: true }],
        }));
      }
      if (url.startsWith("/api/v1/metering/usage")) {
        return Promise.resolve(jsonResp({ records: [], aggregate: { record_count: 0, input_tokens: 0, output_tokens: 0, cached_tokens: 0, total_tokens: 0, total_cost_usd: 0 } }));
      }
      return Promise.resolve(jsonResp({ workclasses: [], projects: [], repositories: [], quotas: [] }));
    });

    app = mount(CatalogPage, { target: document.body, props: { slug: "example-app" } });
    await settle(3);

    // Switch to tenant-b while tenant-a's flows request is still in flight
    setActiveTenant("tenant-b");
    await settle();
    expect(document.querySelector('[data-flow="tenant-b-flow"]')).not.toBeNull();

    // Now tenant-a's stale response arrives late — MUST be ignored!
    resolveTenantAFlows(jsonResp({
      flows: [{ id: "fa", slug: "tenant-a-secret-flow", name: "Tenant A Secret", enabled: true }],
    }));
    await settle();

    expect(document.querySelector('[data-flow="tenant-b-flow"]')).not.toBeNull();
    expect(document.querySelector('[data-flow="tenant-a-secret-flow"]')).toBeNull();
  });
});

describe("OperationsPage (Goals, Remote Tasks, Spec PRs, Boundary Proposals, Provider Auth)", () => {
  it("exercises goals CRUD/pause/resume/reprioritize, remote tasks (workclass_id), spec PRs, boundary proposals, and provider auth", async () => {
    session.identity = {
      id: "oidc|planner",
      name: "Planner",
      email: "planner@example.com",
      roles: ["operator", "planner", "approver"],
      tenant_id: "tenant-a",
      can_plan: true,
    };
    setActiveTenant("tenant-a");

    const requests: { url: string; method: string; body: unknown }[] = [];
    let providersList = [{ provider: "openai", account: "work", status: "connected" }];

    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      const body = init?.body ? JSON.parse(String(init.body)) : undefined;
      requests.push({ url, method, body });

      if (url.startsWith("/api/ao/goals?") && method === "GET") {
        return jsonResp({
          goals: [{ id: "g1", title: "Ship v2", status: "active", priority: 20, project: "example-app" }],
          total: 1,
        });
      }
      if (url === "/api/ao/goals" && method === "POST") {
        return jsonResp({ goal: { id: "g2", title: (body as { title: string }).title, status: "active", priority: 10 } }, 201);
      }
      if (url === "/api/ao/goals/g1/pause") return jsonResp({ goal: { id: "g1", title: "Ship v2", status: "paused", priority: 20 } });
      if (url === "/api/ao/goals/g1/resume") return jsonResp({ goal: { id: "g1", title: "Ship v2", status: "active", priority: 20 } });
      if (url === "/api/ao/goals/g1/reprioritize") {
        return jsonResp({ goal: { id: "g1", title: "Ship v2", status: "active", priority: (body as { priority: number }).priority } });
      }
      if (url.startsWith("/api/v1/remote-tasks") && method === "GET") {
        return jsonResp({ tasks: [{ task_id: "rt-1", title: "Audit deps", workclass_id: "research-spike", status: "running" }], total: 1 });
      }
      if (url === "/api/v1/remote-tasks" && method === "POST") {
        return jsonResp({ task_id: "rt-2", title: (body as { title: string }).title, workclass_id: "research-spike", status: "queued" }, 201);
      }
      if (url === "/api/v1/remote-tasks/rt-1/cancel") return jsonResp({ status: "cancelled" });
      if (url.startsWith("/api/v1/spec-prs")) {
        return jsonResp({
          repository: "example-org/example-app",
          pulls: [{ number: 12, title: "Add flow schema", url: "https://example.com/pr/12", repository: "example-org/example-app", author: "alice", draft: false, head_branch: "feat/flows", base_branch: "main", changes: ["flows"], breakdown_changes: ["flows"], has_breakdown: true }],
          total: 1,
        });
      }
      if (url.startsWith("/api/v1/boundary-proposals")) {
        return jsonResp({
          proposals: [{
            attention_item_id: "bp-1",
            work_class: "boundary-proposal",
            pr_url: "https://example.com/pr/14",
            pr_number: 14,
            touched_proposal_paths: [".ael/system.k"],
            boundary_diff_summary: "**Breaking** <script>alert(1)</script>",
            breaking_change: true,
            proposal_pr_only: true,
            waiting_story_ids: ["chg/s2"],
            forge_merge_required: true,
          }],
          total: 1,
        });
      }
      if (url.startsWith("/api/v1/auth/providers")) {
        return jsonResp({ providers: providersList, total: providersList.length });
      }
      if (url === "/api/v1/auth/connect") {
        providersList = [...providersList, { provider: "anthropic", account: "personal", status: "connected" }];
        return jsonResp({ ok: true });
      }
      if (url === "/api/v1/auth/revoke") {
        providersList = providersList.filter((p) => p.provider !== (body as { provider: string }).provider);
        return jsonResp({ ok: true });
      }
      return jsonResp({}, 404);
    });

    app = mount(OperationsPage, { target: document.body, props: { slug: "example-app", projectName: "Example App" } });
    await settle();

    // Remote task renders real workclass_id field
    expect(document.querySelector('[data-remote-task="rt-1"]')?.textContent).toContain("research-spike");

    // Boundary proposal markdown is sanitized (no script tag)
    const bpEl = document.querySelector('[data-boundary-proposal="bp-1"]')!;
    expect(bpEl.innerHTML).toContain("<strong>Breaking</strong>");
    expect(bpEl.innerHTML).not.toMatch(/<script/i);
    expect(document.querySelector('[data-spec-pr="12"]')).not.toBeNull();

    // Create a goal
    const goalForm = document.querySelector<HTMLFormElement>("[data-goal-create]")!;
    const titleInput = goalForm.querySelector<HTMLInputElement>('input[aria-label="Goal title"]')!;
    titleInput.value = "Zero-trust egress";
    titleInput.dispatchEvent(new Event("input", { bubbles: true }));
    await settle();
    goalForm.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    await settle();
    expect(requests.some((r) => r.url === "/api/ao/goals" && r.method === "POST")).toBe(true);

    // Pause, Resume, and Reprioritize g1
    document.querySelector<HTMLButtonElement>('[data-goal-id="g1"] [data-act="pause"]')!.click();
    await settle();
    expect(requests.some((r) => r.url === "/api/ao/goals/g1/pause")).toBe(true);

    document.querySelector<HTMLButtonElement>('[data-goal-id="g1"] [data-act="resume"]')!.click();
    await settle();
    expect(requests.some((r) => r.url === "/api/ao/goals/g1/resume")).toBe(true);

    const prioInput = document.querySelector<HTMLInputElement>('[data-goal-id="g1"] input[type="number"]')!;
    prioInput.value = "5";
    prioInput.dispatchEvent(new Event("input", { bubbles: true }));
    await settle();
    document.querySelector<HTMLButtonElement>('[data-goal-id="g1"] [data-act="reprioritize"]')!.click();
    await settle();
    expect(requests.some((r) => r.url === "/api/ao/goals/g1/reprioritize" && JSON.stringify(r.body) === JSON.stringify({ priority: 5 }))).toBe(true);

    // Cancel remote task rt-1
    document.querySelector<HTMLButtonElement>('[data-remote-task="rt-1"] [data-act="cancel-task"]')!.click();
    await settle();
    expect(requests.some((r) => r.url === "/api/v1/remote-tasks/rt-1/cancel")).toBe(true);

    // Connect and revoke provider auth
    const connForm = document.querySelector<HTMLFormElement>("[data-provider-connect]")!;
    const provInput = connForm.querySelector<HTMLInputElement>('input[aria-label="Provider slug"]')!;
    const credInput = connForm.querySelector<HTMLInputElement>('input[aria-label="Provider credential"]')!;
    provInput.value = "anthropic";
    provInput.dispatchEvent(new Event("input", { bubbles: true }));
    credInput.value = "sk-test-123";
    credInput.dispatchEvent(new Event("input", { bubbles: true }));
    await settle();
    connForm.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    await settle();
    expect(requests.some((r) => r.url === "/api/v1/auth/connect" && (r.body as { provider: string }).provider === "anthropic")).toBe(true);
    expect(credInput.value).toBe("");

    document.querySelector<HTMLButtonElement>('[data-provider="openai"] [data-act="revoke-provider"]')!.click();
    await settle();
    expect(requests.some((r) => r.url === "/api/v1/auth/revoke" && JSON.stringify(r.body) === JSON.stringify({ provider: "openai" }))).toBe(true);
  });

  it("surfaces API errors visibly instead of silently swallowing them into empty lists", async () => {
    session.identity = { id: "oidc|op", name: "Op", email: "op@example.com", roles: ["operator"], tenant_id: "tenant-a" };
    setActiveTenant("tenant-a");

    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url.startsWith("/api/ao/goals")) {
        return jsonResp({ error: { code: "internal", message: "goals store offline" } }, 500);
      }
      if (url.startsWith("/api/v1/remote-tasks")) {
        return jsonResp({ error: { code: "forbidden", message: "missing operator role" } }, 403);
      }
      return jsonResp({ pulls: [], proposals: [], providers: [], total: 0 });
    });

    app = mount(OperationsPage, { target: document.body, props: { slug: "example-app" } });
    await settle();

    const alert = document.querySelector('[role="alert"]');
    expect(alert).not.toBeNull();
    expect(alert?.textContent).toContain("Goals: goals store offline");
    expect(alert?.textContent).toContain("Remote tasks: missing operator role");
  });
});

describe("telemetry installClientErrorHandlers and X-Tenant-ID propagation", () => {
  it("forwards window error and unhandledrejection events with X-Tenant-ID header", () => {
    session.identity = { id: "oidc|op", name: "Op", email: "op@example.com", roles: ["operator"], tenant_id: "tenant-obs" };
    setActiveTenant("tenant-obs");
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 202 }));

    installClientErrorHandlers();
    window.dispatchEvent(new ErrorEvent("error", { message: "uncaught boom", filename: "main.js", lineno: 10, colno: 2 }));

    const rejEv = new Event("unhandledrejection") as Event & { reason?: unknown };
    rejEv.reason = new TypeError("rejected promise");
    window.dispatchEvent(rejEv);

    expect(fetchSpy).toHaveBeenCalledTimes(2);
    expect(fetchSpy.mock.calls[0][0]).toBe("/api/v1/telemetry/client-error");
    expect((fetchSpy.mock.calls[0][1]?.headers as Record<string, string>)["X-Tenant-ID"]).toBe("tenant-obs");
    expect(String(fetchSpy.mock.calls[0][1]?.body)).toContain("uncaught boom");
    expect(String(fetchSpy.mock.calls[1][1]?.body)).toContain("rejected promise");
  });
});
