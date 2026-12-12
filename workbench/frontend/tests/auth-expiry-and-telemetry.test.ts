import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import WorkerPane from "../src/components/WorkerPane.svelte";
import { ApiError, projectApi } from "../src/lib/api";
import { clearAuthExpired, markAuthExpired, session } from "../src/lib/identity.svelte";
import { httpSpecs } from "../src/lib/spec";
import { reportClientError, resetTelemetryForTests } from "../src/lib/telemetry";
import type { GraphNode } from "../src/lib/types";
import type { WorkerClient } from "../src/lib/worker";

let mounted: ReturnType<typeof mount> | undefined;

beforeEach(() => {
  clearAuthExpired();
  resetTelemetryForTests();
  sessionStorage.clear();
  session.identity = { name: "Brian", email: "brian@example.com", roles: ["planner", "approver"], id: "proxy|brian" };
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

    await expect(projectApi("store").workerMessages("story-1")).rejects.toMatchObject({
      status: 401,
      code: "auth_expired",
    });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(fetchSpy.mock.calls[0][1]).toMatchObject({ redirect: "manual", credentials: "same-origin" });
    expect(session.authExpired).toBe(true);

    // Subsequent calls (including specs.requirements) short-circuit without spamming the network.
    await expect(httpSpecs("store").requirements("my-change")).rejects.toBeInstanceOf(ApiError);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  it("reloads at most once per 30s cooldown in proxy mode", () => {
    session.mode = "proxy";
    const reload = vi.fn();
    expect(markAuthExpired(reload)).toBe(true);
    expect(reload).toHaveBeenCalledTimes(1);

    // Even if cleared and hit again within 30s, loop guard prevents reload storm.
    clearAuthExpired();
    expect(markAuthExpired(reload)).toBe(false);
    expect(reload).toHaveBeenCalledTimes(1);
  });

  it("stops WorkerPane 3s polling immediately when auth expires", async () => {
    vi.useFakeTimers();
    const calls = vi.fn().mockRejectedValue(new ApiError(401, "auth_expired", "expired"));
    const fakeClient: WorkerClient = {
      messages: calls,
      command: vi.fn().mockResolvedValue({}),
      subscribe: () => () => {},
    };
    const node = {
      plan_key: "chg/s1",
      change: "chg",
      kind: "story",
      title: "Story 1",
      status: "in_progress",
      depends_on: [],
      covers: [],
      acceptance: [],
      tracker: { identifier: "chg--s1", state: "In Progress", terminal: false },
      runtime: { status: "running", stage: "build", watchable: true },
    } as unknown as GraphNode;

    mounted = mount(WorkerPane, {
      target: document.body,
      props: { node, client: fakeClient, onclose: () => {} },
    });
    await tick();
    flushSync();
    expect(calls).toHaveBeenCalledTimes(1);

    session.authExpired = true;
    await tick();
    flushSync();
    vi.advanceTimersByTime(12_000);
    await tick();
    expect(calls).toHaveBeenCalledTimes(1);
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
