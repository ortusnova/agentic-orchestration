import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import ContextHarness from "./ContextHarness.svelte";
import WorkersHarness from "./WorkersHarness.svelte";
import { planDoc } from "./fixtures";
import type { Fleet, Worker } from "../src/lib/fleet";
import { session as identity } from "../src/lib/identity.svelte";
import type { StoryActions } from "../src/lib/sync";
import type { MergedGraph } from "../src/lib/types";

const NOW = 1_793_700_000;

let app: ReturnType<typeof mount> | undefined;
beforeEach(() => {
  identity.identity = { name: "Ann", email: "", roles: ["planner", "approver"], id: "a" };
});
afterEach(() => {
  if (app) unmount(app);
  app = undefined;
  identity.identity = null;
  document.body.innerHTML = "";
});

async function settle() {
  for (let i = 0; i < 6; i++) {
    await tick();
    await Promise.resolve();
  }
  flushSync();
}
const $ = <T extends Element = HTMLElement>(s: string) => document.querySelector<T>(s);
const text = (s: string) => $(s)?.textContent?.replace(/\s+/g, " ").trim() ?? "";

function hatchetWorker(extra: Partial<Worker> = {}): Worker {
  return {
    id: "worker-01",
    name: "worker-01",
    last_seen: NOW - 12,
    slots: 4,
    busy: 1,
    capacity: { cpu: 16, mem_gib: 64, disk_gib: 400 },
    used: { cpu: 4, mem_gib: 16, disk_gib: 80 },
    verdict: "moving",
    reasons: [],
    capabilities: ["nested", "gvisor", "linux/amd64"],
    packs: ["go", "python", "node"],
    warm_baselines: ["debian-bookworm", "ubuntu-24.04"],
    jobs: [
      {
        identifier: "STORY-17",
        key: "accounts-api/open",
        label: "open",
        title: "Open accounts",
        worker: "worker-01",
        workflow_run_id: "wf-run-99",
        phase: "build",
        phase_text: "building",
        stage: "implement",
        step: "go test ./...",
        step_at: NOW - 5,
        started_at: NOW - 180,
        elapsed: 180,
        session_id: "sess-99",
        hold: null,
        pull: null,
        slot: 1,
      },
    ],
    stuck: [],
    waits: [],
    ...extra,
  };
}

function hatchetFleet(extra: Partial<Fleet> = {}): Fleet {
  return {
    generated_at: NOW,
    hatchet: { reachable: true, active_runs: 1, registered_workers: 1 },
    workers: [hatchetWorker()],
    pulls: [],
    ...extra,
  };
}

describe("WorkersPage: Hatchet workers, capabilities, packs, and warm baselines", () => {
  it("renders Hatchet workers with capabilities, packs, warm baselines, and active runs without Sortie chrome", async () => {
    const h = mount(WorkersHarness, { target: document.body, props: { initial: hatchetFleet() } }) as
      ReturnType<typeof mount> & { setFleet: (f: Fleet) => void };
    app = h;
    await settle();

    expect(document.body.textContent).not.toContain("Sortie");
    const row = $("[data-worker-row='worker-01']")!;
    expect(row.querySelector("[data-capabilities]")!.textContent).toContain("nested");
    expect(row.querySelector("[data-capabilities]")!.textContent).toContain("gvisor");
    expect(row.querySelector("[data-packs]")!.textContent).toContain("go");
    expect(row.querySelector("[data-packs]")!.textContent).toContain("python");
    expect(row.querySelector("[data-warm-baselines]")!.textContent).toContain("debian-bookworm");
    expect(row.querySelector("[data-job='STORY-17']")!.textContent).toContain("go test ./...");

    // Live SSE fleet update swaps to unreachable Hatchet notice cleanly.
    h.setFleet(hatchetFleet({ hatchet: { reachable: false, error: "gRPC deadline exceeded" }, workers: [] }));
    await settle();
    expect(text("[data-hatchet-unreachable]")).toContain("Hatchet is unreachable: gRPC deadline exceeded");
    expect(text(".empty")).toContain("No Hatchet workers registered yet");
  });
});

describe("WorkerPane: Hatchet run inspector in graph view", () => {
  function docWithRun(): MergedGraph {
    const doc = planDoc();
    doc.fleet = hatchetFleet();
    const open = doc.nodes.find((n) => n.plan_key === "accounts-api/open")!;
    open.story_id = "st-open";
    open.runtime = {
      status: "running",
      turn_count: 3,
      last_message: "running unit tests",
      stage: "implement",
      worker_id: "worker-01",
      workflow_run_id: "wf-run-99",
    };
    return doc;
  }

  it("opens from ContextCard, displays assigned Hatchet worker packs/capabilities, and lets approver cancel story", async () => {
    const cancelled: { id: string; reason?: string }[] = [];
    const actions: StoryActions = {
      approve: async () => ({}),
      reject: async () => ({}),
      cancel: async (id, reason) => { cancelled.push({ id, reason }); return {}; },
    };
    const h = mount(ContextHarness, { target: document.body, props: { initial: docWithRun(), actions } }) as
      ReturnType<typeof mount> & { select: (k: string | null) => void };
    app = h;
    await settle();

    // Active run listed in ContextCard glance view
    const listRow = $("[data-list='Workers'] [data-worker='STORY-17']")!;
    expect(listRow.textContent).toContain("running · implement · turn 3");
    listRow.querySelector<HTMLButtonElement>("[data-act='inspect-run']")!.click();
    await settle();

    // WorkerPane displays Hatchet worker capabilities, packs, and warm baselines
    expect(text("[data-worker-pane='STORY-17'] .state")).toContain("Hatchet run · STORY-17");
    expect(text("[data-worker-meta='worker-01']")).toContain("wf-run-99");
    expect(text("[data-worker-meta='worker-01']")).toContain("nested");
    expect(text("[data-worker-meta='worker-01']")).toContain("debian-bookworm");

    // Approver cancels story with optional reason
    $<HTMLButtonElement>("[data-act='cancel-worker']")!.click();
    await settle();
    const input = $<HTMLInputElement>("[data-confirm='cancel'] input")!;
    input.value = "aborting stalled run";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    $<HTMLButtonElement>("[data-confirm='cancel'] [data-act='confirm']")!.click();
    await settle();
    expect(cancelled).toEqual([{ id: "st-open", reason: "aborting stalled run" }]);

    // Close returns cleanly
    $<HTMLButtonElement>("[data-act='close-worker']")!.click();
    await settle();
    expect($("[data-worker-pane]")).toBeNull();
  });

  it("shows read-only notice for planners without approver role", async () => {
    identity.identity = { name: "Pat", email: "", roles: ["planner"], id: "p" };
    const h = mount(ContextHarness, { target: document.body, props: { initial: docWithRun() } }) as
      ReturnType<typeof mount> & { inspect: (k: string | null) => void };
    app = h;
    await settle();
    h.inspect("accounts-api/open");
    await settle();
    expect($("[data-act='cancel-worker']")).toBeNull();
    expect(text("[data-note='watch-only']")).toContain("approver role");
  });
});
