import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import WorkerPane from "../src/components/WorkerPane.svelte";
import { ApiError, api, projectApi } from "../src/lib/api";
import { clearAuthExpired, markAuthExpired, session } from "../src/lib/identity.svelte";
import { httpSpecs } from "../src/lib/spec";
import { reportClientError, resetTelemetryForTests } from "../src/lib/telemetry";
import type { GraphNode } from "../src/lib/types";

let mounted: ReturnType<typeof mount> | undefined;

beforeEach(() => {
  clearAuthExpired();
  resetTelemetryForTests();
  sessionStorage.clear();
  session.identity = { name: "Operator", email: "op@example.com", roles: ["planner", "approver"], id: "proxy|op" };
  session.mode = "local";
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  if (mounted) unmount(mounted);
  mounted = undefined;
  document.body.innerHTML = "";
  clearAuthExpired();
  session.identity = null;
});

function opaqueRedirectResponse(): Response {
  return {
    type: "opaqueredirect",
    status: 0,
    ok: false,
    statusText: "",
    json: async () => ({}),
  } as unknown as Response;
}

describe("forward-auth expiry handling", () => {
  it("catches opaqueredirect with redirect=manual, marks session expired, and stops further fetch storms", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(opaqueRedirectResponse());

    await expect(projectApi("store").graph()).rejects.toMatchObject({
      status: 401,
      code: "auth_expired",
    });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(fetchSpy.mock.calls[0][1]).toMatchObject({ redirect: "manual", credentials: "same-origin" });
    expect(session.authExpired).toBe(true);

    // Subsequent calls (including specs.requirements and RBAC story approvals) short-circuit without network traffic.
    await expect(httpSpecs("store").requirements("my-change")).rejects.toBeInstanceOf(ApiError);
    await expect(api.approveStory("chg/s1")).rejects.toBeInstanceOf(ApiError);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  it("reloads at most once per 30s cooldown in proxy mode", () => {
    session.mode = "proxy";
    const reload = vi.fn();
    expect(markAuthExpired(reload)).toBe(true);
    expect(reload).toHaveBeenCalledTimes(1);

    // Loop guard prevents reload storm within 30s.
    clearAuthExpired();
    expect(markAuthExpired(reload)).toBe(false);
    expect(reload).toHaveBeenCalledTimes(1);
  });

  it("displays session-expired notice in WorkerPane without polling legacy endpoints", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    const node = {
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
      tracker: { id: "1", identifier: "chg--s1", title: "Story 1", state: "In Progress", terminal: false, url: null, parent_id: null },
      runtime: { status: "running", stage: "build" },
    } satisfies GraphNode;

    session.authExpired = true;
    mounted = mount(WorkerPane, {
      target: document.body,
      props: { node, onclose: () => {} },
    });
    await tick();
    flushSync();

    expect(fetchSpy).not.toHaveBeenCalled();
    expect(document.body.textContent).toContain("Session expired");
  });
});

describe("client-side error telemetry", () => {
  it("posts deduplicated errors to /api/v1/telemetry/client-error and suppresses when auth expired", () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 202 }));

    reportClientError({ kind: "window_error", message: "boom", source: "app.js:1:1" });
    reportClientError({ kind: "window_error", message: "boom", source: "app.js:1:1" });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(fetchSpy.mock.calls[0][0]).toBe("/api/v1/telemetry/client-error");

    session.authExpired = true;
    reportClientError({ kind: "window_error", message: "after-expiry" });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });
});
