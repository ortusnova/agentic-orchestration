import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, describe, expect, it } from "vitest";
import Harness from "./HomeHarness.svelte";
import { graph, synced } from "./fixtures";
import {
  attentionGroupsOf, attributionLabel, milestoneDone, milestoneStories, needsBreakdownCount, progressLines,
  type AttentionInbox, type AttentionItem, type GoalsDrift, type HomeDelivery, type HomeDoc, type HomeMilestone, type NotReadyItem,
} from "../src/lib/home";
import { session as identity } from "../src/lib/identity.svelte";
import { parseRoute } from "../src/lib/router";
import type { MergedGraph } from "../src/lib/types";

globalThis.ResizeObserver ??= class { observe() {} unobserve() {} disconnect() {} } as unknown as typeof ResizeObserver;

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

function milestone(id: string, short: string, extra: Partial<HomeMilestone> = {}): HomeMilestone {
  const c = (done: number, total: number) => ({ done, total });
  return {
    id,
    title: `${short}: ${id}`,
    short,
    goal: false,
    next: false,
    done: false,
    implicit: false,
    depends_on: [],
    gate: null,
    changes: [id],
    needs_breakdown: [],
    needs_breakdown_count: 0,
    progress: {
      stories: c(0, 0),
      agent_tasks: c(0, 0),
      person_tasks: c(0, 0),
      metal_tasks: c(0, 0),
      operator_tasks: c(0, 0),
      needs_breakdown: c(0, 0),
    },
    ...extra,
  };
}

function baseHome(extra: Partial<HomeDoc> = {}): HomeDoc {
  return {
    generated_at: 1700000000,
    version: 1,
    plan: { valid: true, errors: 0, has_graph: true },
    milestones_declared: true,
    story_progress: "live",
    health: {
      verdict: "healthy",
      reasons: [{ code: "enough", text: "A runway of 3 stories against 2 agent slots" }],
      slots: 2,
      busy: 1,
      free: 1,
      running: [],
      held: [],
      runway: 3,
      history: [],
    },
    milestones: [
      milestone("m1", "M1", {
        goal: true,
        next: true,
        done: false,
        needs_breakdown: ["upcoming-nb"],
        needs_breakdown_count: 1,
        progress: {
          stories: { done: 10, total: 11 },
          agent_tasks: { done: 10, total: 12 },
          person_tasks: { done: 0, total: 2 },
          metal_tasks: { done: 0, total: 1 },
          operator_tasks: { done: 0, total: 1 },
          needs_breakdown: { done: 0, total: 1 },
        },
      }),
    ],
    goal: "m1",
    next: "m1",
    critical_path: null,
    not_ready: [],
    deliveries: [],
    goals_drift: null,
    attention_inbox: null,
    needs_person: { total: 0, approve: 0, approve_stories: 0, spec: 0, operator: 0, nearest: null },
    timeline: {
      axis: "stories_and_tasks",
      here: 0.8,
      to_goal: 0.8,
      spans: [{ id: "m1", start: 0, end: 1, size: 13, done: 10, blockers: [] }],
    },
    ...extra,
  };
}

function makeDoc(home: HomeDoc): MergedGraph {
  return graph([synced("alpha"), synced("alpha/s1"), synced("alpha/s2")], [], { home });
}

async function render(
  d: MergedGraph,
  opts: { ongatedecide?: (gateId: string, decision: "approve" | "reject", reason?: string) => Promise<string | null> } = {},
) {
  app = mount(Harness, { target: document.body, props: { initial: d, ...opts } }) as typeof app;
  await settle();
  return app!;
}

function makeAttentionItem(partial: Partial<AttentionItem> & { id: string; kind: string; title: string }): AttentionItem {
  return {
    category: "backlog",
    source: "planlib",
    severity: "high",
    summary: "",
    status: "pending",
    decision_mode: "informational",
    decision_command: "",
    workstream_id: "",
    gate_id: "",
    project: "homelab",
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
      url: "https://forge.ortusnova.local/incidents/42",
      rank: 1,
      group: "runtime",
    }),
    makeAttentionItem({
      id: "backlog:homelab:goals-drift",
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
      id: "backlog:homelab:draft-batch:alpha",
      gate_id: "backlog:homelab:draft-batch:alpha",
      kind: "draft_approval_batch",
      severity: "high",
      title: "Approve 2 unblocked draft story(s) in alpha",
      summary: "alpha/s1: Deliver s1; alpha/s2: Deliver s2",
      decision_mode: "signed_git",
      decision_command: "planlib decide approve alpha/s1 alpha/s2 --by <you>",
      rank: 3,
      group: "approve",
      metadata: {
        change: "alpha",
        stories: ["alpha/s1", "alpha/s2"],
        milestones: ["m1"],
        handoff_tools: ["planlib decide", "approve-stories"],
        approve_stories_command: "approve-stories alpha",
      },
    }),
    makeAttentionItem({
      id: "backlog:homelab:needs-breakdown:upcoming-nb",
      kind: "needs_breakdown",
      severity: "high",
      title: "Break down change upcoming-nb (2 unchecked task(s))",
      summary: "Zero stories defined; milestones: m1",
      rank: 4,
      group: "needs_breakdown",
      metadata: {
        change: "upcoming-nb",
        unchecked_tasks: 2,
        milestones: ["m1"],
      },
    }),
    makeAttentionItem({
      id: "backlog:homelab:operator-task:alpha#1.1",
      kind: "operator_task",
      severity: "high",
      title: "[operator] alpha#1.1: Rotate staging TLS certificate",
      summary: "Change alpha (tasks.md line 3)",
      rank: 5,
      group: "operator_metal",
      metadata: { id: "alpha#1.1", change: "alpha", kind: "operator", line: 3, milestones: ["m1"] },
    }),
    makeAttentionItem({
      id: "backlog:homelab:metal-task:alpha#1.2",
      kind: "metal_task",
      severity: "high",
      title: "[metal] alpha#1.2: Provision NVMe volume on worker-01",
      summary: "Change alpha (tasks.md line 4)",
      rank: 6,
      group: "operator_metal",
      metadata: { id: "alpha#1.2", change: "alpha", kind: "metal", line: 4, milestones: ["m1"] },
    }),
  ];

  const groups = attentionGroupsOf({ items, groups: [], counts: { total: items.length, by_group: {}, by_kind: {}, by_severity: {}, by_category: {} } });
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

describe("Scenario: Milestone table reflects needs_breakdown alongside delivered stories", () => {
  it("displays needs_breakdown clearly and never marks done or falsely shows 10/10", async () => {
    await render(makeDoc(baseHome()));
    const row = $("[data-milestone-row='m1']")!;
    const cells = [...row.querySelectorAll("td")];
    // Stories cell shows 10 / 11 + explicit 1 needs breakdown (never 10 / 10).
    expect(cells[0].textContent).toContain("10 / 11");
    expect(cells[0].textContent).not.toContain("10 / 10");
    expect(cells[0].querySelector("[data-needs-breakdown]")!.textContent).toBe("1 needs breakdown");
    // State cell shows next + needs breakdown + goal, NEVER done.
    expect(cells[3].querySelector(".st.done")).toBeNull();
    expect(cells[3].querySelector("[data-milestone-needs-breakdown='m1']")!.textContent).toBe("1 needs breakdown");
    // Timeline tick also shows needs breakdown and never "done".
    expect(text("[data-milestone='m1'] .cnt")).toContain("10 / 11 stories");
    expect(text("[data-milestone='m1'] .cnt")).toContain("1 needs breakdown");
    expect(text("[data-milestone='m1'] .cnt")).not.toBe("done");
    // Goal headline never claims the goal is reached while needs_breakdown > 0.
    expect(text("h1")).not.toContain("the goal is reached");
  });

  it("defensively refuses false done or 10/10 even if a stale payload reports done=true and 10/10 with needs_breakdown > 0", async () => {
    const staleMilestone = milestone("m1", "M1", {
      goal: true,
      next: true,
      done: true,
      needs_breakdown: ["a", "b"],
      needs_breakdown_count: 2,
      progress: {
        stories: { done: 10, total: 10 },
        agent_tasks: { done: 10, total: 10 },
        person_tasks: { done: 0, total: 0 },
        metal_tasks: { done: 0, total: 0 },
        operator_tasks: { done: 0, total: 0 },
        needs_breakdown: { done: 0, total: 2 },
      },
    });
    expect(needsBreakdownCount(staleMilestone)).toBe(2);
    expect(milestoneDone(staleMilestone)).toBe(false);
    expect(milestoneStories(staleMilestone)).toEqual({ done: 10, total: 12 });
    expect(progressLines(staleMilestone)).toContain("10 / 12 stories");
    expect(progressLines(staleMilestone)).toContain("2 needs breakdown");

    await render(makeDoc(baseHome({ milestones: [staleMilestone] })));
    const row = $("[data-milestone-row='m1']")!;
    const storiesCell = row.querySelectorAll("td")[0]!;
    expect(storiesCell.textContent).toContain("10 / 12");
    expect(storiesCell.textContent).not.toContain("10 / 10");
    expect(row.querySelector(".st.done")).toBeNull();
    expect(text("h1")).not.toContain("the goal is reached");
  });

  it("honors explicit declared_done=true even if legacy needs_breakdown changes remain", async () => {
    const declaredDone = milestone("m1", "M1: vm-complete", {
      short: "M1",
      goal: false,
      next: false,
      done: true,
      declared_done: true,
      needs_breakdown: ["remote-mgmt-access"],
      needs_breakdown_count: 1,
      progress: {
        stories: { done: 29, total: 32 },
        agent_tasks: { done: 123, total: 133 },
        person_tasks: { done: 1, total: 1 },
        metal_tasks: { done: 0, total: 0 },
        operator_tasks: { done: 1, total: 1 },
        needs_breakdown: { done: 0, total: 1 },
      },
    });
    expect(milestoneDone(declaredDone)).toBe(true);

    await render(makeDoc(baseHome({ milestones: [declaredDone] })));
    const row = $("[data-milestone-row='m1']")!;
    expect(row.querySelector(".st.done")?.textContent).toBe("done");
    expect(row.querySelector("[data-milestone-needs-breakdown='m1']")).toBeNull();
    expect(text("[data-milestone='m1'] .cnt")).toBe("done");
  });
});

describe("CNPG-backed automatic deliveries with PR and commit attribution", () => {
  const ghDelivery: HomeDelivery = {
    id: 1,
    project: "homelab",
    plan_key: "alpha/s1",
    change: "alpha",
    story: "s1",
    label: "s1",
    story_title: "Deliver s1",
    forge_kind: "github",
    repository: "ortusnova/homelab",
    pr_number: 42,
    pr_ref: "ortusnova/homelab#42",
    pr_url: "https://github.com/ortusnova/homelab/pull/42",
    pr_title: "feat(alpha): s1",
    head_branch: "sortie/alpha--s1",
    merge_commit_sha: "abcdef1234567890abcdef1234567890abcdef12",
    commit_short: "abcdef1",
    commit_url: "https://github.com/ortusnova/homelab/commit/abcdef1234567890abcdef1234567890abcdef12",
    attribution: "branch",
    source: "webhook",
    merged_at: "2026-12-11T08:15:00Z",
    recorded_at: 1700000100,
  };

  const fjDelivery: HomeDelivery = {
    id: 2,
    project: "homelab",
    plan_key: "alpha/s2",
    change: "alpha",
    story: "s2",
    label: "s2",
    story_title: "Deliver s2",
    forge_kind: "forgejo",
    repository: "ortusnova/homelab",
    pr_number: 43,
    pr_ref: "ortusnova/homelab#43",
    pr_url: "https://forge.ortusnova.local/ortusnova/homelab/pulls/43",
    pr_title: "feat(alpha): s2",
    head_branch: "feat/custom-branch",
    merge_commit_sha: "1234567890abcdef1234567890abcdef12345678",
    commit_short: "1234567",
    commit_url: "https://forge.ortusnova.local/ortusnova/homelab/commit/1234567890abcdef1234567890abcdef12345678",
    attribution: "trailer",
    source: "poll",
    merged_at: "2026-12-11T08:20:00Z",
    recorded_at: 1700000200,
  };

  it("renders PR links, merge commit links, attribution labels, and source badges", async () => {
    expect(attributionLabel("branch")).toBe("sortie branch");
    expect(attributionLabel("trailer")).toBe("Story trailer");

    await render(makeDoc(baseHome({ deliveries: [ghDelivery, fjDelivery] })));
    expect($$("[data-deliveries] [data-delivery]")).toHaveLength(2);

    const row1 = $("[data-delivery='alpha/s1']")!;
    expect(row1.dataset.deliveryAttribution).toBe("branch");
    const pr1 = row1.querySelector<HTMLAnchorElement>("[data-delivery-pr='ortusnova/homelab#42']")!;
    expect(pr1.href).toBe("https://github.com/ortusnova/homelab/pull/42");
    const commit1 = row1.querySelector<HTMLAnchorElement>("[data-delivery-commit='abcdef1234567890abcdef1234567890abcdef12']")!;
    expect(commit1.textContent).toBe("abcdef1");
    expect(commit1.href).toBe("https://github.com/ortusnova/homelab/commit/abcdef1234567890abcdef1234567890abcdef12");
    expect(row1.textContent).toContain("sortie branch");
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

describe("Scenario: Attention UI displays draft approval batches, person tasks, goals drift, and runtime HITL with live SSE updates", () => {
  const drift: GoalsDrift = {
    present: true,
    path: "goals.yaml",
    has_drift: true,
    missing_linked_changes: [{ goal: "g-core", status: "active", change: "gone-change" }],
    done_goal_active_changes: [{ goal: "g-old", status: "done", change: "upcoming-nb" }],
    unlinked_changes: ["orphan-c"],
  };

  it("renders all five ranked Attention Inbox groups with YubiKey handoff and runtime HITL actions", async () => {
    identity.identity = { name: "Brian", email: "b@ortusnova.local", roles: ["planner", "approver"], id: "u1" };
    const decisions: { gateId: string; decision: string }[] = [];
    const signedNotReady: NotReadyItem = {
      kind: "change",
      key: "alpha",
      label: "alpha",
      title: "alpha",
      change: "alpha",
      milestone: "m1",
      reason: "not_approved",
      column: "approve",
      slack: 0,
      urgency: "now",
      critical: true,
      dependents: 2,
      order: 0,
      rank: 1,
      stories: ["alpha/s1", "alpha/s2"],
      decision_mode: "signed_git",
      decision_command: "planlib decide approve alpha/s1 alpha/s2 --by <you>",
      approve_stories_command: "approve-stories alpha",
      action: {
        kind: "handoff",
        epic: "alpha",
        keys: ["alpha/s1", "alpha/s2"],
        command: "planlib decide approve alpha/s1 alpha/s2 --by <you>",
        approve_stories_command: "approve-stories alpha",
      },
    };
    const metalNotReady: NotReadyItem = {
      kind: "task",
      key: "alpha#1.2",
      label: "1.2",
      title: "Provision NVMe volume on worker-01",
      change: "alpha",
      milestone: "m1",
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
        not_ready: [signedNotReady, metalNotReady],
        goals_drift: drift,
        attention_inbox: fullAttentionInbox(),
      })),
      {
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

    // Signed-git not_ready batch renders handoff commands, NOT an Approve button.
    const nrBatch = $("[data-column='approve'] [data-key='alpha']")!;
    expect(nrBatch.querySelector("button.btn.go")).toBeNull();
    expect(nrBatch.querySelector("[data-decide-command]")!.textContent).toBe("planlib decide approve alpha/s1 alpha/s2 --by <you>");
    expect(nrBatch.querySelector("[data-approve-stories-command]")!.textContent).toBe("approve-stories alpha");

    // Metal task in Operator tasks column carries [metal] badge.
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

    // 2. Approve group: read-only YubiKey handoff commands, NO gate approve/reject buttons!
    const approveGroup = $("[data-inbox-group='approve']")!;
    expect(approveGroup.querySelector("[data-handoff='signed_git']")).not.toBeNull();
    expect(approveGroup.querySelector("[data-decide-command]")!.textContent).toBe("planlib decide approve alpha/s1 alpha/s2 --by <you>");
    expect(approveGroup.querySelector("[data-approve-stories-command]")!.textContent).toBe("approve-stories alpha");
    expect(approveGroup.querySelector("[data-gate-actions]")).toBeNull();

    // 3. Needs breakdown group
    expect(text("[data-inbox-group='needs_breakdown']")).toContain("upcoming-nb");
    expect(text("[data-inbox-group='needs_breakdown']")).toContain("2 unchecked tasks");

    // 4. Operator / Metal tasks group displays both kinds clearly.
    const opMetal = $("[data-inbox-group='operator_metal']")!;
    expect(opMetal.querySelector("[data-task-kind='operator']")!.textContent).toBe("[operator]");
    expect(opMetal.querySelector("[data-task-kind='metal']")!.textContent).toBe("[metal]");
    expect(opMetal.textContent).toContain("Rotate staging TLS certificate");
    expect(opMetal.textContent).toContain("Provision NVMe volume on worker-01");

    // 5. Goals drift group renders detailed drift findings.
    const driftDetails = text("[data-inbox-group='goals_drift'] [data-goals-drift-details]");
    expect(driftDetails).toContain("gone-change");
    expect(driftDetails).toContain("upcoming-nb");
    expect(driftDetails).toContain("orphan-c");

    // Live SSE update: gate resolved, goals drift cleared, and new CNPG delivery arrives.
    const nextInbox = fullAttentionInbox();
    const filteredItems = nextInbox.items.filter((i) => i.id !== "rt-inc-1" && i.id !== "backlog:homelab:goals-drift");
    const updatedHome = baseHome({
      version: 2,
      goals_drift: { ...drift, has_drift: false, missing_linked_changes: [], done_goal_active_changes: [], unlinked_changes: [] },
      deliveries: [{
        id: 99,
        project: "homelab",
        plan_key: "alpha/s1",
        change: "alpha",
        story: "s1",
        label: "s1",
        story_title: "Deliver s1",
        forge_kind: "github",
        repository: "ortusnova/homelab",
        pr_number: 99,
        pr_ref: "ortusnova/homelab#99",
        pr_url: "https://github.com/ortusnova/homelab/pull/99",
        pr_title: "feat(alpha): s1",
        head_branch: "sortie/alpha--s1",
        merge_commit_sha: "9999999890abcdef1234567890abcdef12345678",
        commit_short: "9999999",
        commit_url: "https://github.com/ortusnova/homelab/commit/9999999890abcdef1234567890abcdef12345678",
        attribution: "branch",
        source: "webhook",
        merged_at: "2026-12-11T09:00:00Z",
        recorded_at: 1700000900,
      }],
      attention_inbox: {
        items: filteredItems,
        groups: attentionGroupsOf({ items: filteredItems, groups: [], counts: { total: filteredItems.length, by_group: {}, by_kind: {}, by_severity: {}, by_category: {} } }),
        counts: { total: filteredItems.length, by_group: { runtime: 0, approve: 1, needs_breakdown: 1, operator_metal: 2, goals_drift: 0 }, by_kind: {}, by_severity: {}, by_category: {} },
      },
    });
    h.setDoc(makeDoc(updatedHome));
    await settle();

    expect($("[data-notice='goals-drift']")).toBeNull();
    expect($("[data-inbox-group='runtime'] [data-inbox-item='rt-inc-1']")).toBeNull();
    expect($("[data-deliveries] [data-delivery='alpha/s1']")).not.toBeNull();
    expect($("[data-delivery-pr='ortusnova/homelab#99']")).not.toBeNull();
  });
});
