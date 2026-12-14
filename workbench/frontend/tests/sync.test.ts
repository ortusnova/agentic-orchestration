import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, describe, expect, it, vi } from "vitest";
import ContextHarness from "./ContextHarness.svelte";
import GraphHarness from "./GraphHarness.svelte";
import SyncHarness from "./SyncHarness.svelte";
import { graph, node, planDoc } from "./fixtures";
import { api } from "../src/lib/api";
import { session as identity } from "../src/lib/identity.svelte";
import { GraphModel } from "../src/lib/model";
import { errorTarget, type SyncClient } from "../src/lib/sync";
import type { GraphNode, SyncStatus as SyncStatusT } from "../src/lib/types";

class FakeSync implements SyncClient {
  approved: { id: string; reason?: string }[] = [];
  rejected: { id: string; reason?: string }[] = [];
  cancelled: { id: string; reason?: string }[] = [];
  calls: string[] = [];
  async retry() { this.calls.push("retry"); return status({ state: "syncing" }); }
  async approve(id: string, reason?: string) { this.approved.push({ id, reason }); return {}; }
  async reject(id: string, reason?: string) { this.rejected.push({ id, reason }); return {}; }
  async cancel(id: string, reason?: string) { this.cancelled.push({ id, reason }); return {}; }
}

function status(extra: Partial<SyncStatusT> = {}): SyncStatusT {
  return { state: "synced", synced_at: 1_800_000_000, failed_at: null, reason: null, result: null, retry_at: null, runs: 1, ...extra };
}

let app: ReturnType<typeof mount> | undefined;
afterEach(() => {
  vi.restoreAllMocks();
  if (app) unmount(app);
  app = undefined;
  identity.identity = null;
  document.body.innerHTML = "";
});
async function settle() { for (let i = 0; i < 6; i++) { await tick(); await Promise.resolve(); } flushSync(); }
const $ = <T extends Element = HTMLElement>(s: string) => document.querySelector<T>(s);

describe("sync status notice", () => {
  function show(st: SyncStatusT | null, sync = new FakeSync()) {
    app = mount(SyncHarness, { target: document.body, props: { status: st, onretry: () => sync.retry() } });
    return sync;
  }

  it("shows nothing while synced, syncing, or idle", async () => {
    for (const st of [status({ state: "syncing" }), status(), status({ state: "idle", synced_at: null, runs: 0 }), null]) {
      show(st);
      await settle();
      expect($("[data-sync]")).toBeNull();
      unmount(app!);
      app = undefined;
      document.body.innerHTML = "";
    }
  });

  it("shows failure details and triggers retry", async () => {
    const sync = show(status({
      state: "failed",
      failed_at: 1_800_000_100,
      retry_at: 1_800_000_160,
      reason: { code: "sync_unreachable", message: "connection refused" },
      result: { created: [{ plan_key: "billing/b1", identifier: "T-1" }], failed: { op: "import", plan_key: "billing/b2", error: "boom" } },
    }));
    await settle();
    expect($("[data-sync]")!.dataset.sync).toBe("failed");
    expect($("[data-sync]")!.textContent).toContain("Sync failed");
    $<HTMLButtonElement>("[data-sync]")!.click();
    await settle();
    expect($("[role='alert']")!.textContent).toContain("connection refused");
    expect($("[data-sync-failed]")!.textContent).toContain("billing/b2");
    expect($("[data-sync-list='written']")!.textContent).toContain("T-1");
    $<HTMLButtonElement>("[data-act='retry-sync']")!.click();
    await settle();
    expect(sync.calls).toEqual(["retry"]);
  });

  it("shows read-only pill when sync is disabled", async () => {
    show(status({ state: "disabled" }));
    await settle();
    expect($("[data-sync]")!.textContent).toContain("Read-only");
  });
});

describe("validation panel", () => {
  it("lists every error and selecting one selects its node", async () => {
    const doc = planDoc();
    doc.validation = {
      valid: false,
      version: 2,
      errors: [
        { code: "cycle", message: "deliverables depend on each other in a cycle", file: "x", change: "billing", deliverable: "tax", members: ["billing/tax", "billing/invoice"] },
        { code: "unknown_change", message: "ghost is not active", file: "openspec/plan.yaml", change: "ghost", deliverable: null, members: [] },
      ],
    };
    const h = mount(GraphHarness, { target: document.body, props: { initial: doc } }) as ReturnType<typeof mount> & { getView: () => { epic: string | null; selected: string | null } };
    app = h;
    await settle();
    const errs = document.querySelectorAll<HTMLButtonElement>(".validation .err");
    expect(errs).toHaveLength(2);
    expect(errs[1].disabled).toBe(true);
    errs[0].click();
    await settle();
    expect(h.getView()).toMatchObject({ epic: "billing", selected: "billing/tax" });
  });

  it("finds an error target node", () => {
    const has = (k: string) => ["a", "a/b"].includes(k);
    expect(errorTarget({ change: "a", deliverable: "b", members: [] }, has)).toBe("a/b");
    expect(errorTarget({ change: "a", deliverable: "zz", members: [] }, has)).toBe("a");
    expect(errorTarget({ change: null, deliverable: null, members: [] }, has)).toBeNull();
  });
});

describe("RBAC story approve, reject, and cancel API & ContextCard actions", () => {
  const approver = () => { identity.identity = { name: "Ann", email: "", roles: ["planner", "approver"], id: "a" }; };

  function ctx(doc: ReturnType<typeof planDoc>, sync: FakeSync) {
    const h = mount(ContextHarness, { target: document.body, props: { initial: doc, actions: sync } }) as
      ReturnType<typeof mount> & { select: (k: string | null) => void; setEpic: (k: string | null) => void };
    app = h;
    return h;
  }

  function story(doc: ReturnType<typeof planDoc>, extra: Partial<GraphNode>): GraphNode {
    const n = doc.nodes.find((x) => x.plan_key === "billing/invoice")!;
    Object.assign(n, extra);
    return n;
  }

  it("posts directly to /api/v1/stories/{id}/{approve,reject,cancel} with optional reason", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ story_id: "billing/invoice", status: "approved" }), { status: 200 }),
    );
    await api.approveStory("billing/invoice", { reason: "looks good" });
    await api.rejectStory("billing/invoice", { reason: "missing tests" });
    await api.cancelStory("billing/invoice", { reason: "obsolete" });

    expect(fetchSpy.mock.calls.map(([url, init]) => [url, (init as RequestInit).method, JSON.parse(String((init as RequestInit).body))])).toEqual([
      ["/api/v1/stories/billing%2Finvoice/approve", "POST", { reason: "looks good" }],
      ["/api/v1/stories/billing%2Finvoice/reject", "POST", { reason: "missing tests" }],
      ["/api/v1/stories/billing%2Finvoice/cancel", "POST", { reason: "obsolete" }],
    ]);
  });

  it("approves, rejects, and cancels stories in ContextCard with reason confirmation", async () => {
    approver();
    const doc = planDoc();
    const s = story(doc, { plan_status: "draft", approval: "draft", story_id: "st-42" });
    const sync = new FakeSync();
    const h = ctx(doc, sync);
    await settle();
    h.select(s.plan_key);
    await settle();

    // Approve directly
    $<HTMLButtonElement>("[data-act='approve']")!.click();
    await settle();
    expect(sync.approved).toEqual([{ id: "st-42", reason: undefined }]);

    // Reject with reason
    $<HTMLButtonElement>("[data-act='reject']")!.click();
    await settle();
    const rejInput = $<HTMLInputElement>("[data-confirm='reject'] input")!;
    rejInput.value = "scope too broad";
    rejInput.dispatchEvent(new Event("input", { bubbles: true }));
    $<HTMLFormElement>("[data-confirm='reject']")!.requestSubmit();
    await settle();
    expect(sync.rejected).toEqual([{ id: "st-42", reason: "scope too broad" }]);

    // Cancel with reason
    $<HTMLButtonElement>("[data-act='cancel']")!.click();
    await settle();
    const canInput = $<HTMLInputElement>("[data-confirm='cancel'] input")!;
    canInput.value = "duplicate";
    canInput.dispatchEvent(new Event("input", { bubbles: true }));
    $<HTMLFormElement>("[data-confirm='cancel']")!.requestSubmit();
    await settle();
    expect(sync.cancelled).toEqual([{ id: "st-42", reason: "duplicate" }]);

    // Dead legacy buttons never appear
    expect($("[data-act='pull-back']")).toBeNull();
    expect($("[data-act='supersede']")).toBeNull();
  });

  it("approves all draft stories of an epic via RBAC story approve calls", async () => {
    approver();
    const doc = graph([
      node("homelab-gate", { approval: "draft" }),
      node("homelab-gate/a", { approval: "draft", plan_status: "draft" }),
      node("homelab-gate/b", { approval: "draft", plan_status: "draft" }),
      node("homelab-gate/no-spec", { approval: "draft", plan_status: "needs_spec", has_spec: false, covers: [] }),
    ]);
    const sync = new FakeSync();
    const h = ctx(doc, sync);
    await settle();
    h.select("homelab-gate");
    await settle();
    $<HTMLButtonElement>("[data-act='approve-epic']")!.click();
    await settle();
    expect(sync.approved.map((x) => x.id)).toEqual(["homelab-gate/a", "homelab-gate/b"]);
  });

  it("hides every RBAC story mutation action from a planner without approver role", async () => {
    identity.identity = { name: "Pat", email: "", roles: ["planner"], id: "p" };
    const doc = planDoc();
    const s = story(doc, { plan_status: "draft", approval: "draft" });
    const h = ctx(doc, new FakeSync());
    await settle();
    h.select(s.plan_key);
    await settle();
    expect($("[data-plan-status='draft']")).not.toBeNull();
    expect($("[data-act='approve']")).toBeNull();
    expect($("[data-act='reject']")).toBeNull();
    expect($("[data-act='cancel']")).toBeNull();
  });

  it("marks cancelled stories outside epic progress", () => {
    const doc = planDoc();
    const inv = doc.nodes.find((n) => n.plan_key === "billing/invoice")!;
    inv.plan_status = "cancelled";
    const model = new GraphModel(doc);
    expect(model.statusClass(inv)).toBe("cancelled");
    expect(model.isDone(inv)).toBe(false);
    expect(model.progress(doc.nodes.find((n) => n.plan_key === "billing")!)).toEqual({ done: 0, total: 2 });
  });
});
