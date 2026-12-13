import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import Harness from "./HomeHarness.svelte";
import { graph, synced } from "./fixtures";
import type { EgressUsage } from "../src/lib/api";
import { changedStories, slackText, slackWidth, type HomeDoc, type NotReadyItem } from "../src/lib/home";
import { session as identity } from "../src/lib/identity.svelte";
import { parseRoute } from "../src/lib/router";
import type { MergedGraph } from "../src/lib/types";

type H = { setDoc: (d: MergedGraph) => void; mark: (keys: string[]) => void };
let app: (ReturnType<typeof mount> & H) | undefined;

beforeEach(() => {
  identity.identity = { name: "Approver", email: "a@example.com", roles: ["planner", "approver"], id: "u-approver" };
});

afterEach(() => {
  if (app) unmount(app);
  app = undefined;
  identity.identity = null;
  document.body.innerHTML = "";
});

const settle = async () => { for (let i = 0; i < 5; i++) { await tick(); await Promise.resolve(); } flushSync(); };
const $ = <T extends Element = HTMLElement>(sel: string) => document.querySelector<T>(sel);
const $$ = (sel: string) => [...document.querySelectorAll<HTMLElement>(sel)];
const text = (sel: string) => $(sel)?.textContent?.replace(/\s+/g, " ").trim() ?? "";

function item(key: string, extra: Partial<NotReadyItem> = {}): NotReadyItem {
  const story = key.includes("/");
  return {
    kind: story ? "story" : "change",
    key,
    label: story ? key.split("/")[1] : key,
    title: `Do ${key}`,
    change: key.split("/")[0],
    reason: "not_approved",
    column: "approve",
    slack: 0,
    urgency: "now",
    critical: false,
    dependents: 0,
    order: 0,
    rank: 1,
    after: [],
    action: { kind: "approve", keys: [key] },
    ...extra,
  };
}

function homeDoc(extra: Partial<HomeDoc> = {}): HomeDoc {
  const items: NotReadyItem[] = [
    item("apw/worker-daemon", { rank: 1, critical: true, story_id: "story-wd" }),
    item("apw/homelab-instance", {
      rank: 2, reason: "no_spec", column: "spec", slack: 1, urgency: "soon", critical: true,
      after: ["apw/control-plane-images"], action: { kind: "plan", story: "apw/homelab-instance" },
    }),
    item("ops#1.2", {
      kind: "task", rank: 3, label: "1.2", title: "Provision **NVMe** volume on `worker-01`.",
      reason: "operator_task", column: "operator", slack: 5, urgency: "later", change: "ops",
      task: { id: "ops#1.2", change: "ops", number: "1.2", text: "Provision NVMe", kind: "operator", line: 4 },
      action: { kind: "task", epic: "ops", task: "ops#1.2" },
    }),
    item("apw/later", { rank: null, reason: "waits_on_work", column: null, slack: 3, urgency: "soon", action: { kind: "plan", story: "apw/later" } }),
  ];
  return {
    generated_at: 1700000000,
    version: 3,
    plan: { valid: true, errors: 0, has_graph: true },
    not_ready: items,
    needs_person: { total: 3, approve: 1, approve_stories: 1, spec: 1, operator: 1, nearest: "apw/worker-daemon" },
    ...extra,
  };
}

function doc(home: HomeDoc | null, extra: Partial<MergedGraph> = {}): MergedGraph {
  return graph([synced("apw"), synced("apw/worker-daemon")], [], {
    home,
    fleet: {
      generated_at: 1700000000,
      hatchet: { reachable: true, active_runs: 1, registered_workers: 1 },
      workers: [
        {
          id: "w-1",
          name: "worker-01",
          last_seen: 1700000000,
          slots: 4,
          busy: 1,
          capacity: { cpu: 16, mem_gib: 64, disk_gib: 200 },
          used: { cpu: 4, mem_gib: 16, disk_gib: 50 },
          verdict: "moving",
          reasons: [],
          capabilities: ["nested", "linux/amd64"],
          packs: ["go", "node"],
          warm_baselines: ["debian-bookworm"],
          jobs: [
            {
              identifier: "RUN-10",
              key: "apw/worker-daemon",
              label: "worker-daemon",
              title: "Worker daemon",
              worker: "worker-01",
              workflow_run_id: "wf-10",
              phase: "build",
              phase_text: "building",
              stage: "build",
              step: "go test",
              step_at: 1699999990,
              started_at: 1699999800,
              elapsed: 200,
              session_id: "s-10",
              hold: null,
              pull: null,
              slot: 1,
              billing_mode: "api",
              cost_usd: 0.35,
              total_tokens: 9000,
            },
          ],
          stuck: [],
          waits: [],
        },
      ],
      pulls: [],
    },
    ...extra,
  });
}

const sampleEgress: EgressUsage = {
  configured: true,
  acp_gateway_configured: true,
  acp_breaker: { state: "closed" },
  jobs: {},
  workstreams: {},
  overrides: [],
};

async function render(
  d: MergedGraph,
  opts: {
    egress?: EgressUsage | null;
    onapprove?: (storyId: string, reason?: string) => Promise<string | null>;
    onreject?: (storyId: string, reason?: string) => Promise<string | null>;
    oncancel?: (storyId: string, reason?: string) => Promise<string | null>;
  } = {},
) {
  app = mount(Harness, { target: document.body, props: { initial: d, egress: sampleEgress, ...opts } }) as typeof app;
  await settle();
  return app!;
}

describe("home: pure-Go ao-control & Hatchet overview", () => {
  it("renders declarative overview, Hatchet active runs, egress/ACP status, and zero Sortie chrome", async () => {
    await render(doc(homeDoc()));
    expect(document.body.textContent).not.toContain("Sortie");
    expect($("[data-notice='sortie']")).toBeNull();
    expect($("[data-stat='hatchet']")!.textContent).toContain("1 running · 1 worker");
    expect($("[data-stat='egress']")!.textContent).toContain("egress metered · ACP closed");
    expect($("[data-stat='plan']")!.textContent).toContain("Valid");

    const runRow = $("[data-active-run='RUN-10']")!;
    expect(runRow.textContent).toContain("worker-daemon");
    expect(runRow.textContent).toContain("worker-01");
    expect(runRow.textContent).toContain("go");
    expect(runRow.textContent).toContain("$0.35");
  });

  it("shows Hatchet unreachable warning when fleet reports Hatchet disconnected", async () => {
    const d = doc(homeDoc());
    d.fleet = { generated_at: 1700000000, hatchet: { reachable: false, error: "dial tcp refused" }, workers: [], pulls: [] };
    await render(d);
    expect(text("[data-notice='hatchet']")).toContain("Hatchet is unreachable: dial tcp refused");
    expect(text(".live")).toContain("Hatchet unreachable");
  });

  it("ranks needs-person items across Approve, Write a spec, and Operator tasks columns", async () => {
    await render(doc(homeDoc()));
    expect($$("[data-column]").map((el) => el.dataset.column)).toEqual(["approve", "spec", "operator"]);
    expect(text("[data-key='apw/worker-daemon'] .sl")).toBe("blocking now");
    expect(text("[data-key='apw/homelab-instance'] .sl")).toBe("blocks in 1 story");
    expect(text("[data-key='ops#1.2'] .name")).toBe("Provision NVMe volume on worker-01.");
    expect(text("[data-waits-on-work]")).toContain("1 more story waits on work only");
    const plan = $<HTMLAnchorElement>("[data-key='apw/homelab-instance'] a.btn")!;
    expect(parseRoute(plan.getAttribute("href")!)).toMatchObject({ page: "graph", view: { epic: "apw", selected: "apw/homelab-instance" } });
  });

  it("wires RBAC story approve, reject, and cancel actions with optional reason and approver gating", async () => {
    const calls: string[] = [];
    await render(doc(homeDoc()), {
      onapprove: async (id) => { calls.push(`approve:${id}`); return null; },
      onreject: async (id, reason) => { calls.push(`reject:${id}:${reason ?? ""}`); return null; },
      oncancel: async (id, reason) => { calls.push(`cancel:${id}:${reason ?? ""}`); return null; },
    });

    $<HTMLButtonElement>("[data-key='apw/worker-daemon'] [data-act='approve-story']")!.click();
    await settle();
    expect(calls).toEqual(["approve:apw/worker-daemon"]);

    $<HTMLButtonElement>("[data-key='apw/worker-daemon'] [data-act='reject-story']")!.click();
    await settle();
    const input = $<HTMLInputElement>("[data-reason-form='reject'] input")!;
    input.value = "needs narrower scope";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    $<HTMLFormElement>("[data-reason-form='reject']")!.requestSubmit();
    await settle();
    expect(calls).toEqual(["approve:apw/worker-daemon", "reject:story-wd:needs narrower scope"]);

    $<HTMLButtonElement>("[data-key='apw/worker-daemon'] [data-act='cancel-story']")!.click();
    await settle();
    const cancelInput = $<HTMLInputElement>("[data-reason-form='cancel'] input")!;
    cancelInput.value = "superseded";
    cancelInput.dispatchEvent(new Event("input", { bubbles: true }));
    $<HTMLFormElement>("[data-reason-form='cancel']")!.requestSubmit();
    await settle();
    expect(calls).toEqual([
      "approve:apw/worker-daemon",
      "reject:story-wd:needs narrower scope",
      "cancel:story-wd:superseded",
    ]);

    // Planner without approver role sees no RBAC mutation buttons.
    identity.identity = { name: "Planner", email: "", roles: ["planner"], id: "u-planner" };
    await settle();
    expect($("[data-act='approve-story']")).toBeNull();
    expect($("[data-act='reject-story']")).toBeNull();
    expect($("[data-act='cancel-story']")).toBeNull();
  });

  it("surfaces invalid plan notice, empty state, and live SSE mark updates", async () => {
    const a = await render(doc(homeDoc({ plan: { valid: false, errors: 2, has_graph: true } })));
    expect(text("[data-notice='invalid']")).toContain("The plan has 2 problems");
    a.mark(["apw/worker-daemon"]);
    await settle();
    expect($("[data-key='apw/worker-daemon']")!.classList.contains("moved")).toBe(true);
    expect($("[data-key='apw/worker-daemon'] .upd")!.textContent).toBe("updated");

    a.setDoc(doc(null));
    await settle();
    expect(text(".empty")).toContain("Nothing to show yet");
  });

  it("computes story changes and slack helpers cleanly", () => {
    const before = graph([synced("apw/a", "Todo"), synced("apw/b", "Todo")]);
    const after = graph([synced("apw/a", "Done"), synced("apw/b", "Todo")]);
    const first = changedStories(new Map(), before.nodes);
    expect(first.changed).toEqual([]);
    expect(changedStories(first.now, after.nodes).changed).toEqual(["apw/a"]);
    expect(slackText(item("a/b", { slack: 0 }))).toBe("blocking now");
    expect(slackText(item("a/b", { slack: 2 }))).toBe("blocks in 2 stories");
    expect(slackWidth(0)).toBeLessThan(slackWidth(1));
    expect(slackWidth(40)).toBe(100);
  });
});
