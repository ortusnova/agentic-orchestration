import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, describe, expect, it } from "vitest";
import Harness from "./HomeHarness.svelte";
import { graph, synced } from "./fixtures";
import {
  attentionGroupsOf,
  attributionLabel,
  type AttentionInbox,
  type AttentionItem,
  type GoalsDrift,
  type HomeDelivery,
  type HomeDoc,
  type NotReadyItem,
} from "../src/lib/home";
import { session as identity } from "../src/lib/identity.svelte";
import { parseRoute } from "../src/lib/router";
import type { MergedGraph } from "../src/lib/types";

type H = { setDoc: (d: MergedGraph) => void; mark: (keys: string[]) => void };
let app: (ReturnType<typeof mount> & H) | undefined;

afterEach(() => {
  if (app) unmount(app);
  app = undefined;
  document.body.innerHTML = "";
  identity.identity = null;
});

const settle = async () => { for (let i = 0; i < 5; i++) { await tick(); await Promise.resolve(); } flushSync(); };
const $ = <T extends Element = HTMLElement>(sel: string) => document.querySelector<T>(sel);
const $$ = (sel: string) => [...document.querySelectorAll<HTMLElement>(sel)];
const text = (sel: string) => $(sel)?.textContent?.replace(/\s+/g, " ").trim() ?? "";

function baseHome(extra: Partial<HomeDoc> = {}): HomeDoc {
  return {
    generated_at: 1700000000,
    version: 1,
    plan: { valid: true, errors: 0, has_graph: true },
    not_ready: [],
    deliveries: [],
    goals_drift: null,
    attention_inbox: null,
    needs_person: { total: 0, approve: 0, approve_stories: 0, spec: 0, operator: 0, nearest: null },
    ...extra,
  };
}

function makeDoc(home: HomeDoc): MergedGraph {
  return graph([synced("alpha"), synced("alpha/s1"), synced("alpha/s2")], [], { home });
}

async function render(
  d: MergedGraph,
  opts: {
    onapprove?: (storyId: string, reason?: string) => Promise<string | null>;
    ongatedecide?: (gateId: string, decision: "approve" | "reject", reason?: string) => Promise<string | null>;
  } = {},
) {
  app = mount(Harness, { target: document.body, props: { initial: d, ...opts } }) as typeof app;
  await settle();
  return app!;
}

function makeAttentionItem(partial: Partial<AttentionItem> & { id: string; kind: string; title: string }): AttentionItem {
  return {
    category: "backlog",
    source: "openspec",
    severity: "high",
    summary: "",
    status: "pending",
    decision_mode: "informational",
    decision_command: "",
    workstream_id: "",
    gate_id: "",
    project: "example-app",
    environment: "",
    url: "",
    metadata: {},
    ...partial,
  };
}

function fullAttentionInbox(): AttentionInbox {
  const items: AttentionItem[] = [
    makeAttentionItem({
      id: "rt-inc-1",
      kind: "incident_brief",
      category: "runtime",
      source: "ops-triage",
      severity: "critical",
      title: "CNPG replica lag exceeded 10s",
      summary: "Primary wal_sender stalled on worker-02",
      decision_mode: "runtime_hitl",
      gate_id: "gate-inc-1",
      workstream_id: "ws-ops-42",
      environment: "prod",
      url: "https://forge.example.com/incidents/42",
      rank: 1,
      group: "runtime",
    }),
    makeAttentionItem({
      id: "backlog:example-app:goals-drift",
      kind: "goals_drift",
      severity: "high",
      title: "Goals drift detected in goals.yaml",
      summary: "1 missing linked change(s); 1 done goal(s) with active change(s); 1 unlinked active change(s): orphan-c",
      rank: 2,
      group: "goals_drift",
      metadata: {
        present: true,
        path: "goals.yaml",
        has_drift: true,
        missing_linked_changes: [{ goal: "g-core", status: "active", change: "gone-change" }],
        done_goal_active_changes: [{ goal: "g-old", status: "done", change: "upcoming-nb" }],
        unlinked_changes: ["orphan-c"],
      },
    }),
    makeAttentionItem({
      id: "backlog:example-app:draft-batch:alpha",
      gate_id: "backlog:example-app:draft-batch:alpha",
      kind: "draft_approval_batch",
      severity: "high",
      title: "Approve 2 unblocked draft story(s) in alpha",
      summary: "alpha/s1: Deliver s1; alpha/s2: Deliver s2",
      decision_mode: "rbac_postgres",
      rank: 3,
      group: "approve",
      metadata: {
        change: "alpha",
        stories: ["alpha/s1", "alpha/s2"],
      },
    }),
    makeAttentionItem({
      id: "backlog:example-app:needs-breakdown:upcoming-nb",
      kind: "needs_breakdown",
      severity: "high",
      title: "Break down change upcoming-nb (2 unchecked task(s))",
      summary: "Zero stories defined",
      rank: 4,
      group: "needs_breakdown",
      metadata: {
        change: "upcoming-nb",
        unchecked_tasks: 2,
      },
    }),
    makeAttentionItem({
      id: "backlog:example-app:operator-task:alpha#1.1",
      kind: "operator_task",
      severity: "high",
      title: "[operator] alpha#1.1: Rotate staging TLS certificate",
      summary: "Change alpha (tasks.md line 3)",
      rank: 5,
      group: "operator_metal",
      metadata: { id: "alpha#1.1", change: "alpha", kind: "operator", line: 3 },
    }),
    makeAttentionItem({
      id: "backlog:example-app:metal-task:alpha#1.2",
      kind: "metal_task",
      severity: "high",
      title: "[metal] alpha#1.2: Provision NVMe volume on worker-01",
      summary: "Change alpha (tasks.md line 4)",
      rank: 6,
      group: "operator_metal",
      metadata: { id: "alpha#1.2", change: "alpha", kind: "metal", line: 4 },
    }),
  ];

  const groups = attentionGroupsOf({
    items,
    groups: [],
    counts: { total: items.length, by_group: {}, by_kind: {}, by_severity: {}, by_category: {} },
  });
  return {
    items,
    groups,
    counts: {
      total: items.length,
      by_group: { runtime: 1, approve: 1, needs_breakdown: 1, operator_metal: 2, goals_drift: 1 },
      by_kind: {},
      by_severity: { critical: 1, high: 5 },
      by_category: { runtime: 1, backlog: 5 },
    },
  };
}

describe("CNPG-backed automatic deliveries with PR and commit attribution", () => {
  const ghDelivery: HomeDelivery = {
    id: 1,
    project: "example-app",
    plan_key: "alpha/s1",
    change: "alpha",
    story: "s1",
    label: "s1",
    story_title: "Deliver s1",
    forge_kind: "github",
    repository: "example-org/example-app",
    pr_number: 42,
    pr_ref: "example-org/example-app#42",
    pr_url: "https://github.com/example-org/example-app/pull/42",
    pr_title: "feat(alpha): s1",
    head_branch: "workstream/alpha--s1",
    merge_commit_sha: "abcdef1234567890abcdef1234567890abcdef12",
    commit_short: "abcdef1",
    commit_url: "https://github.com/example-org/example-app/commit/abcdef1234567890abcdef1234567890abcdef12",
    attribution: "branch",
    source: "webhook",
    merged_at: "2026-12-11T08:15:00Z",
    recorded_at: 1700000100,
  };

  const fjDelivery: HomeDelivery = {
    id: 2,
    project: "example-app",
    plan_key: "alpha/s2",
    change: "alpha",
    story: "s2",
    label: "s2",
    story_title: "Deliver s2",
    forge_kind: "forgejo",
    repository: "example-org/example-app",
    pr_number: 43,
    pr_ref: "example-org/example-app#43",
    pr_url: "https://forge.example.com/example-org/example-app/pulls/43",
    pr_title: "feat(alpha): s2",
    head_branch: "feat/custom-branch",
    merge_commit_sha: "1234567890abcdef1234567890abcdef12345678",
    commit_short: "1234567",
    commit_url: "https://forge.example.com/example-org/example-app/commit/1234567890abcdef1234567890abcdef12345678",
    attribution: "trailer",
    source: "poll",
    merged_at: "2026-12-11T08:20:00Z",
    recorded_at: 1700000200,
  };

  it("renders PR links, merge commit links, attribution labels, and source badges", async () => {
    expect(attributionLabel("branch")).toBe("workstream branch");
    expect(attributionLabel("trailer")).toBe("Story trailer");

    await render(makeDoc(baseHome({ deliveries: [ghDelivery, fjDelivery] })));
    expect($$("[data-deliveries] [data-delivery]")).toHaveLength(2);

    const row1 = $("[data-delivery='alpha/s1']")!;
    expect(row1.dataset.deliveryAttribution).toBe("branch");
    const pr1 = row1.querySelector<HTMLAnchorElement>("[data-delivery-pr='example-org/example-app#42']")!;
    expect(pr1.href).toBe("https://github.com/example-org/example-app/pull/42");
    const commit1 = row1.querySelector<HTMLAnchorElement>("[data-delivery-commit='abcdef1234567890abcdef1234567890abcdef12']")!;
    expect(commit1.textContent).toBe("abcdef1");
    expect(commit1.href).toBe("https://github.com/example-org/example-app/commit/abcdef1234567890abcdef1234567890abcdef12");
    expect(row1.textContent).toContain("workstream branch");
    expect(row1.textContent).toContain("webhook · github");

    const row2 = $("[data-delivery='alpha/s2']")!;
    expect(row2.dataset.deliveryAttribution).toBe("trailer");
    expect(row2.textContent).toContain("Story trailer");
    expect(row2.textContent).toContain("poll · forgejo");
    expect(parseRoute(row2.querySelector<HTMLAnchorElement>(".deliv-story")!.getAttribute("href")!)).toMatchObject({
      page: "graph",
      view: { epic: "alpha", selected: "alpha/s2" },
    });
  });
});

describe("Attention Inbox with RBAC story approval batches, person tasks, goals drift, and runtime HITL", () => {
  const drift: GoalsDrift = {
    present: true,
    path: "goals.yaml",
    has_drift: true,
    missing_linked_changes: [{ goal: "g-core", status: "active", change: "gone-change" }],
    done_goal_active_changes: [{ goal: "g-old", status: "done", change: "upcoming-nb" }],
    unlinked_changes: ["orphan-c"],
  };

  it("renders all five ranked Attention Inbox groups with RBAC batch approval and runtime HITL actions", async () => {
    identity.identity = { name: "Operator", email: "op@example.com", roles: ["planner", "approver"], id: "u1" };
    const decisions: { gateId: string; decision: string }[] = [];
    const approvedStories: string[] = [];
    const metalNotReady: NotReadyItem = {
      kind: "task",
      key: "alpha#1.2",
      label: "1.2",
      title: "Provision NVMe volume on worker-01",
      change: "alpha",
      reason: "metal_task",
      column: "operator",
      slack: 1,
      urgency: "soon",
      critical: false,
      dependents: 0,
      order: 10,
      rank: 2,
      task: { id: "alpha#1.2", change: "alpha", number: "1.2", text: "Provision NVMe volume on worker-01", kind: "metal", line: 4 },
      action: { kind: "task", epic: "alpha", task: "alpha#1.2" },
    };

    const h = await render(
      makeDoc(baseHome({
        not_ready: [metalNotReady],
        goals_drift: drift,
        attention_inbox: fullAttentionInbox(),
      })),
      {
        onapprove: async (storyId) => {
          approvedStories.push(storyId);
          return null;
        },
        ongatedecide: async (gateId, decision) => {
          decisions.push({ gateId, decision });
          return null;
        },
      },
    );

    // Top-level goals drift notice is visible.
    expect(text("[data-notice='goals-drift']")).toContain("goals.yaml");
    expect(text("[data-notice='goals-drift']")).toContain("1 missing linked");
    expect(text("[data-notice='goals-drift']")).toContain("1 done goal active");
    expect(text("[data-notice='goals-drift']")).toContain("1 unlinked active");

    // Metal task carries [metal] badge.
    expect($("[data-column='operator'] [data-key='alpha#1.2'] [data-task-kind='metal']")!.textContent).toBe("[metal]");

    // All 5 Attention Inbox groups render in canonical order.
    expect($$("[data-attention-inbox] [data-inbox-group]").map((el) => el.dataset.inboxGroup)).toEqual([
      "runtime",
      "approve",
      "needs_breakdown",
      "operator_metal",
      "goals_drift",
    ]);

    // 1. Runtime HITL & incidents group: rank 1, severity critical, approve/reject gate actions work.
    const rtItem = $("[data-inbox-group='runtime'] [data-inbox-item='rt-inc-1']")!;
    expect(rtItem.dataset.inboxRank).toBe("1");
    expect(rtItem.querySelector("[data-severity-badge='critical']")).not.toBeNull();
    rtItem.querySelector<HTMLButtonElement>("[data-gate-actions='gate-inc-1'] button.btn.go")!.click();
    await settle();
    expect(decisions).toEqual([{ gateId: "gate-inc-1", decision: "approve" }]);

    // 2. Approve group: RBAC batch approval triggers POST /api/v1/stories/{id}/approve per story.
    const approveBtn = $<HTMLButtonElement>("[data-inbox-group='approve'] [data-act='approve-batch']")!;
    approveBtn.click();
    await settle();
    expect(approvedStories).toEqual(["alpha/s1", "alpha/s2"]);

    // 3. Needs breakdown group
    expect(text("[data-inbox-group='needs_breakdown']")).toContain("upcoming-nb");
    expect(text("[data-inbox-group='needs_breakdown']")).toContain("2 unchecked tasks");

    // 4. Operator / Metal tasks group displays both kinds clearly.
    const opMetal = $("[data-inbox-group='operator_metal']")!;
    expect(opMetal.querySelector("[data-task-kind='operator']")!.textContent).toBe("[operator]");
    expect(opMetal.querySelector("[data-task-kind='metal']")!.textContent).toBe("[metal]");

    // 5. Goals drift group renders detailed drift findings.
    const driftDetails = text("[data-inbox-group='goals_drift'] [data-goals-drift-details]");
    expect(driftDetails).toContain("gone-change");
    expect(driftDetails).toContain("upcoming-nb");
    expect(driftDetails).toContain("orphan-c");

    // Live SSE update clears resolved gate & goals drift and displays new delivery.
    const nextInbox = fullAttentionInbox();
    const filteredItems = nextInbox.items.filter((i) => i.id !== "rt-inc-1" && i.id !== "backlog:example-app:goals-drift");
    const updatedHome = baseHome({
      version: 2,
      goals_drift: { ...drift, has_drift: false, missing_linked_changes: [], done_goal_active_changes: [], unlinked_changes: [] },
      deliveries: [{
        id: 99,
        project: "example-app",
        plan_key: "alpha/s1",
        change: "alpha",
        story: "s1",
        label: "s1",
        story_title: "Deliver s1",
        forge_kind: "github",
        repository: "example-org/example-app",
        pr_number: 99,
        pr_ref: "example-org/example-app#99",
        pr_url: "https://github.com/example-org/example-app/pull/99",
        pr_title: "feat(alpha): s1",
        head_branch: "workstream/alpha--s1",
        merge_commit_sha: "9999999890abcdef1234567890abcdef12345678",
        commit_short: "9999999",
        commit_url: "https://github.com/example-org/example-app/commit/9999999890abcdef1234567890abcdef12345678",
        attribution: "branch",
        source: "webhook",
        merged_at: "2026-12-11T09:00:00Z",
        recorded_at: 1700000900,
      }],
      attention_inbox: {
        items: filteredItems,
        groups: attentionGroupsOf({
          items: filteredItems,
          groups: [],
          counts: { total: filteredItems.length, by_group: {}, by_kind: {}, by_severity: {}, by_category: {} },
        }),
        counts: { total: filteredItems.length, by_group: { runtime: 0, approve: 1, needs_breakdown: 1, operator_metal: 2, goals_drift: 0 }, by_kind: {}, by_severity: {}, by_category: {} },
      },
    });
    h.setDoc(makeDoc(updatedHome));
    await settle();

    expect($("[data-notice='goals-drift']")).toBeNull();
    expect($("[data-inbox-group='runtime'] [data-inbox-item='rt-inc-1']")).toBeNull();
    expect($("[data-deliveries] [data-delivery='alpha/s1']")).not.toBeNull();
    expect($("[data-delivery-pr='example-org/example-app#99']")).not.toBeNull();
  });
});
