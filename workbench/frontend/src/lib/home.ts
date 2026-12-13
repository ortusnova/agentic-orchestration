/** The project home the backend computes with the graph (planning/project-home). */
import type { Lanes, Lease } from "./fleet";
import type { GraphNode, Question } from "./types";

export interface Count { done: number; total: number }

export interface MilestoneProgress {
  stories: Count;
  agent_tasks: Count;
  person_tasks: Count;
  metal_tasks: Count;
  operator_tasks: Count;
  /** Active changes included in this milestone with zero stories and unchecked tasks. */
  needs_breakdown?: Count;
}

export interface HomeMilestone {
  id: string;
  title: string;
  /** "M1" from "M1: vm-complete". */
  short: string;
  goal: boolean;
  next: boolean;
  done: boolean;
  /** Explicitly declared `done: true` in openspec/milestones.yaml. */
  declared_done?: boolean;
  implicit: boolean;
  depends_on: string[];
  gate: string | null;
  changes: string[];
  /** The stories it waits on that no milestone, or only a later one, includes; absent from an older backend. */
  waits_on?: string[];
  /** Active changes in this milestone that still need breakdown into stories. */
  needs_breakdown?: string[];
  /** Explicit count of needs_breakdown changes in this milestone. */
  needs_breakdown_count?: number;
  progress: MilestoneProgress;
}

export type Verdict = "stuck" | "full" | "done" | "idle_now" | "will_idle" | "healthy" | "waiting";

export interface Health {
  /** Null when the sources cannot support a verdict. */
  verdict: Verdict | null;
  reasons: { code: string; text: string; key?: string | null }[];
  slots: number | null;
  busy: number | null;
  free: number | null;
  running: { identifier: string; key: string | null }[];
  held: { identifier: string; key: string | null; reason: string; holder: string | null }[];
  runway: number | null;
  history?: { end: number; busy: number | null; runway: number | null }[];
  /** What the released stories wait on, and who acts on each; absent from an older backend. */
  waits?: Wait[];
}

export type WaitKind = "review" | "merge" | "deploy" | "question" | "budget" | "hold" | "supervisor";

/** One thing released stories wait on while no agent works on them (agent-platform/run-supervision). */
export interface Wait {
  kind: WaitKind;
  /** Review, merge, deploy: the pull request, which stories may share. */
  pr: { ref: string; url: string | null } | null;
  /** Budget, hold: why. */
  reason: string | null;
  stories: { key: string; identifier: string | null }[];
  /** Who acts on it, and what they do: "a reviewer", "reviews it". */
  who: string;
  does: string;
  /** All of it in words, as the backend says it. */
  text: string;
}

/** What a wait is, in words, after its pull request when it has one: "in review", "a held budget (token budget)". */
export function waitWhat(w: Wait): string {
  if (w.kind === "review") return w.pr ? "in review" : "a review";
  if (w.kind === "merge") return w.pr ? "to merge" : "a merge";
  if (w.kind === "deploy") return w.pr ? "to deploy" : "a deploy";
  if (w.kind === "question") return "a question";
  if (w.kind === "supervisor") return w.reason ? `a supervisor hold (${w.reason})` : "a supervisor hold";
  const what = w.kind === "budget" ? "a held budget" : "a held run";
  return w.reason ? `${what} (${w.reason})` : what;
}

/** A story whose supervisor lease ran out: nobody is known to take care of it. */
export interface ExpiredHold {
  key: string;
  label: string;
  change: string;
  identifier: string;
  title: string;
  /** "the supervisor's hold expired at …; last evidence: …" */
  text: string;
  rank: number;
  lease: Lease;
}

export type Reason =
  | "no_breakdown" | "no_spec" | "needs_rereview" | "not_approved" | "held_for_approval"
  | "waits_on_person" | "waits_on_work" | "operator_task" | "metal_task";

export type Column = "approve" | "spec" | "operator";

export interface TaskRef { id: string; change: string; number: string | null; text: string; kind: string; line: number }

export interface NotReadyItem {
  kind: "story" | "change" | "task";
  key: string;
  label: string;
  title: string;
  change?: string;
  milestone: string;
  reason: Reason;
  column: Column | null;
  slack: number;
  urgency: "now" | "soon" | "later";
  critical: boolean;
  dependents: number;
  order: number;
  rank: number | null;
  after?: string[];
  after_milestones?: string[];
  stories?: string[];
  task?: TaskRef;
  unchecked_tasks?: number;
  decision_mode?: "signed_git" | "runtime_hitl" | "informational";
  decision_command?: string;
  approve_stories_command?: string;
  action: {
    kind: "approve" | "review" | "plan" | "task" | "handoff";
    keys?: string[];
    epic?: string;
    story?: string;
    task?: string;
    command?: string;
    approve_stories_command?: string;
  };
}

/** One CNPG-backed automatic merged PR delivery with PR/commit attribution. */
export interface HomeDelivery {
  id?: number | null;
  project: string;
  plan_key: string;
  change: string;
  story: string;
  label: string;
  story_title: string;
  forge_kind: "github" | "forgejo" | string;
  repository: string;
  pr_number: number;
  pr_ref: string;
  pr_url: string | null;
  pr_title: string;
  head_branch: string;
  merge_commit_sha: string | null;
  commit_short: string | null;
  commit_url: string | null;
  attribution: "branch" | "trailer" | "delivered_by" | string;
  source: "webhook" | "poll" | string;
  merged_at: string | null;
  recorded_at: number;
}

/** ``goals.yaml`` <-> ``changes`` drift summary from ``planlib next``. */
export interface GoalsDrift {
  present: boolean;
  path: string | null;
  has_drift: boolean;
  error?: string;
  missing_linked_changes: { goal: string; status: string; change: string }[];
  done_goal_active_changes: { goal: string; status: string; change: string }[];
  unlinked_changes: string[];
}

export type AttentionGroupId = "runtime" | "approve" | "needs_breakdown" | "operator_metal" | "goals_drift";

/** One ranked human-attention item from CNPG ``attention_items`` (runtime or backlog). */
export interface AttentionItem {
  id: string;
  kind: string;
  category: "runtime" | "backlog" | string;
  source: string;
  severity: "critical" | "high" | "medium" | "low" | string;
  title: string;
  summary: string;
  status: "pending" | "approved" | "rejected" | "resolved" | string;
  decision_mode: "runtime_hitl" | "signed_git" | "informational" | string;
  decision_command: string;
  workstream_id: string;
  gate_id: string;
  project: string;
  environment: string;
  url: string;
  dedup_key?: string;
  metadata: Record<string, unknown>;
  created_at?: number;
  updated_at?: number;
  resolved_at?: number | null;
  resolved_by?: string | null;
  resolution?: string | null;
  resolution_reason?: string | null;
  rank?: number;
  group?: AttentionGroupId;
}

export interface AttentionGroup {
  id: AttentionGroupId;
  title: string;
  count: number;
  items: AttentionItem[];
}

export interface AttentionInbox {
  items: AttentionItem[];
  groups: AttentionGroup[];
  counts: {
    total: number;
    by_group: Partial<Record<AttentionGroupId, number>>;
    by_kind: Record<string, number>;
    by_severity: Record<string, number>;
    by_category: Record<string, number>;
  };
}

/** An open question on the home, ranked before everything else that needs a person. */
export interface HomeQuestion extends Question {
  key: string;
  label: string;
  change: string;
  title: string;
  url: string | null;
  rank: number;
  /** The story the plan replaces this one with; closing it as replaced, not an answer, resolves the question. */
  replaced_by?: { key: string; label: string; title: string } | null;
}

/** What a Sortie's notifications sent the workbench (agent-platform/run-supervision), linked to its story and question. */
export interface HomeNotification {
  id: number;
  /** The host whose Sortie sent it. */
  host: string;
  /** Sortie's event type, such as session.stopped or escalation.ci_failure. */
  event_type: string;
  severity: string;
  category: string;
  title: string;
  body: string;
  /** What the agent said, such as the question it stopped on. */
  agent_text: string;
  identifier: string;
  escalation: { kind: string; rule: string; url: string } | null;
  /** When Sortie sent it, in Unix seconds. */
  sent_at: number;
  received_at: number;
  seen_at: number | null;
  seen_by: string | null;
  story: { key: string; label: string; change: string; title: string; url: string | null };
  /** The open question it is of, which is answered under Answer; null when it is of none. */
  question: { identifier: string; sortie: string | null; parked_at: number | null } | null;
  unread: boolean;
  /** Its question is still open four hours or more after it was sent. */
  again: boolean;
}

/** A notification's event in words: "stopped for a person", "CI still fails". */
export function eventText(n: Pick<HomeNotification, "event_type" | "escalation">): string {
  const words: Record<string, string> = {
    "session.stopped": "stopped for a person",
    "session.failed": "failed",
    "session.escalated": n.escalation?.kind === "question" ? "asks a person"
      : n.escalation?.kind === "permission" ? "asks permission" : "escalated to a person",
    "escalation.ci_failure": "CI still fails",
    "escalation.review_comments": "review comments need a person",
    "escalation.bot_review": "a bot review needs a person",
    "escalation.merge_conflicts": "still conflicts with its base",
    "escalation.auto_merge": "could not be merged",
    "escalation.merge_completion": "merged, but not finished",
    "budget.held": "held by its budget",
  };
  return words[n.event_type] ?? n.event_type.replace(/[._]/g, " ");
}

/** A platform fault only a person can clear (agent-platform/run-supervision): asked on the home
 * beside the agents' questions, ranked with them oldest first. Done makes Sortie check it again at once. */
export interface HomeFault {
  id: string;
  /** The Sortie that recorded it, by name. */
  sortie: string;
  class: string | null;
  step: string | null;
  /** The first line of the error. */
  cause: string;
  /** The failing step's whole output. */
  detail: string | null;
  /** The exact action that clears it, and where to take it. */
  action: string;
  where: string | null;
  /** When a person marked the action done, and who; the fault stays while Sortie's check still fails. */
  done_at: number | null;
  done_by: string | null;
  /** Every story it holds; key is null for a story of another project. */
  stories: { identifier: string; display: string | null; held_at: number | null; key: string | null; label: string | null;
    change: string | null; title: string | null }[];
  /** The plan keys of this project's stories it holds. */
  keys: string[];
  /** The first of them. */
  key: string;
  recorded_at: number | null;
  last_check_at: number | null;
  last_check_error: string | null;
  next_check_at: number | null;
  checking: boolean;
  rank: number;
}

export interface Span {
  id: string;
  start: number;
  end: number;
  size: number;
  done: number;
  blockers: { key: string; label: string; reason: Reason; rank: number | null }[];
}

export interface HomeDoc {
  version?: number;
  generated_at: number;
  error?: string;
  plan: { valid: boolean; errors: number; has_graph: boolean };
  milestones_declared: boolean;
  story_progress: "live" | "last_known" | "unknown";
  health: Health;
  milestones: HomeMilestone[];
  goal: string | null;
  next: string | null;
  critical_path: {
    milestone: string; gate: string | null;
    stories: { key: string; label: string; title: string; change: string; needs: Reason | null; running: boolean; estimate: number | null;
      /** The milestone waits on it without including its change. */
      waited_on?: boolean }[];
  } | null;
  not_ready: NotReadyItem[];
  /** Absent from an older backend. */
  questions?: HomeQuestion[];
  /** The platform faults only a person can clear, ranked with the questions; absent from an older backend. */
  faults?: HomeFault[];
  /** The stories whose supervisor lease ran out with no renewal, ranked after the questions; absent from an older backend. */
  expired_holds?: ExpiredHold[];
  /** What the Sorties' notifications sent: every unread one, and every one of an open question. Absent from an older backend. */
  notifications?: HomeNotification[];
  /** CNPG-backed automatic merged PR deliveries with PR/commit attribution. */
  deliveries?: HomeDelivery[];
  /** ``goals.yaml`` <-> ``changes`` drift summary when a goals file is present. */
  goals_drift?: GoalsDrift | null;
  /** Ranked Attention Inbox combining runtime HITL/incidents with backlog items. */
  attention_inbox?: AttentionInbox | null;
  needs_person: {
    total: number;
    questions?: number;
    faults?: number;
    expired_holds?: number;
    unread?: number;
    approve: number;
    approve_stories: number;
    spec: number;
    operator: number;
    metal?: number;
    needs_breakdown?: number;
    goals_drift?: number;
    inbox_runtime?: number;
    inbox_total?: number;
    nearest: string | null;
  };
  timeline: { spans: Span[]; here: number; to_goal: number; axis: string } | null;
  /** The workers as slot lanes, and what they say of the whole. Absent from an older backend. */
  lanes?: Lanes | null;
}

export const REASON_TEXT: Record<Reason, string> = {
  no_breakdown: "no breakdown",
  no_spec: "no spec",
  needs_rereview: "needs re-review",
  not_approved: "not approved",
  held_for_approval: "held for approval",
  waits_on_person: "waits on a person",
  waits_on_work: "waits on work",
  operator_task: "operator task",
  metal_task: "metal task",
};

export const VERDICT_TEXT: Record<Verdict, string> = {
  stuck: "Stuck",
  full: "Full",
  done: "Done",
  idle_now: "Idle now",
  will_idle: "Will idle",
  healthy: "Healthy",
  waiting: "Waiting on the supervisor",
};

/** A tasks.md line as plain words: no emphasis marks, no code ticks. */
export function plainTask(text: string): string {
  return text.replace(/\*\*|__|`/g, "").replace(/\s+/g, " ").trim();
}

const n = (k: number, one: string, many: string) => `${k} ${k === 1 ? one : many}`;
const fmt = (k: number) => (Number.isInteger(k) ? String(k) : k.toFixed(1));

/** The slack in words: shorter is more urgent. */
export function slackText(i: NotReadyItem): string {
  if (i.slack <= 0) return "blocking now";
  const stories = i.slack === 1 ? "1 story" : `${fmt(i.slack)} stories`;
  if (i.kind === "task" && i.after_milestones?.length) return `blocks after ${i.after_milestones.join(", ")}, ~${stories}`;
  return `blocks in ${stories}`;
}

/** The slack bar's length, in percent: 4% when blocking now, full at 8 stories or more. */
export function slackWidth(slack: number): number {
  return Math.max(4, Math.min(100, slack * 12.5));
}

export const share = (c: Count) => (c.total ? c.done / c.total : 0);

/** Count of active changes needing breakdown in a milestone. */
export function needsBreakdownCount(m: HomeMilestone): number {
  return Math.max(m.needs_breakdown_count ?? 0, m.needs_breakdown?.length ?? 0, m.progress.needs_breakdown?.total ?? 0);
}

/** A milestone is never done while active changes still need breakdown, unless explicitly declared done in milestones.yaml. */
export function milestoneDone(m: HomeMilestone): boolean {
  if (m.declared_done) return true;
  return m.done && needsBreakdownCount(m) === 0;
}

/** Story counts for a milestone, never falsely reporting done == total when needs_breakdown > 0. */
export function milestoneStories(m: HomeMilestone): Count {
  const nb = needsBreakdownCount(m);
  const done = m.progress.stories.done;
  const rawTotal = m.progress.stories.total;
  const total = nb > 0 && rawTotal <= done ? done + nb : rawTotal;
  return { done, total };
}

/** Human-readable attribution badge text for a CNPG delivery record. */
export function attributionLabel(attribution: string): string {
  if (attribution === "branch") return "sortie branch";
  if (attribution === "trailer") return "Story trailer";
  if (attribution === "delivered_by") return "delivered_by";
  return attribution;
}

/** Human-readable badge text for a CNPG attention item kind. */
export function attentionKindLabel(kind: string): string {
  const labels: Record<string, string> = {
    incident_brief: "Incident brief",
    escalation: "Escalation",
    hitl_gate: "HITL gate",
    release_promotion: "Release promotion",
    arch_boundary: "Arch boundary",
    draft_approval_batch: "Draft batch",
    needs_breakdown: "Needs breakdown",
    unattached_change: "Unattached change",
    operator_task: "[operator]",
    metal_task: "[metal]",
    goals_drift: "Goals drift",
  };
  return labels[kind] ?? kind.replace(/_/g, " ");
}

const CANONICAL_GROUPS: { id: AttentionGroupId; title: string; kinds: string[] }[] = [
  { id: "runtime", title: "Runtime HITL & incidents", kinds: ["incident_brief", "escalation", "hitl_gate", "release_promotion", "arch_boundary"] },
  { id: "approve", title: "Approve", kinds: ["draft_approval_batch"] },
  { id: "needs_breakdown", title: "Needs breakdown", kinds: ["needs_breakdown", "unattached_change"] },
  { id: "operator_metal", title: "Operator / Metal tasks", kinds: ["operator_task", "metal_task"] },
  { id: "goals_drift", title: "Goals drift", kinds: ["goals_drift"] },
];

/** Canonical ordered Attention Inbox groups, normalizing pre-grouped or flat payloads. */
export function attentionGroupsOf(inbox: AttentionInbox | null | undefined): AttentionGroup[] {
  if (!inbox) return [];
  if (inbox.groups?.length) return inbox.groups;
  const byId = new Map<AttentionGroupId, AttentionItem[]>(CANONICAL_GROUPS.map((g) => [g.id, []]));
  const kindToGroup = new Map<string, AttentionGroupId>();
  for (const g of CANONICAL_GROUPS) for (const k of g.kinds) kindToGroup.set(k, g.id);
  for (const item of inbox.items ?? []) {
    const gid = item.group ?? kindToGroup.get(item.kind) ?? "runtime";
    byId.get(gid)!.push(item);
  }
  return CANONICAL_GROUPS.map((g) => {
    const items = byId.get(g.id)!;
    return { id: g.id, title: g.title, count: items.length, items };
  });
}

/** A milestone's measures in words, never summed (D3). */
export function progressLines(m: HomeMilestone, storiesKnown = true): string[] {
  const p = m.progress;
  const stories = milestoneStories(m);
  const nb = needsBreakdownCount(m);
  const out: string[] = [];
  if (stories.total) out.push(`${storiesKnown ? stories.done : "?"} / ${n(stories.total, "story", "stories")}`);
  if (nb > 0) out.push(`${nb} needs breakdown`);
  if (p.agent_tasks.total) out.push(`${p.agent_tasks.done} / ${n(p.agent_tasks.total, "agent task", "agent tasks")}`);
  if (p.person_tasks.total) out.push(`${p.person_tasks.done} / ${n(p.person_tasks.total, "person task", "person tasks")}`);
  if (!out.length) out.push("nothing counted yet");
  return out;
}

/**
 * The timeline's visual scale. Each milestone's span is proportional to the
 * work it counts, with a floor so that every tick's label fits; a work share
 * maps to x through the same spans.
 */
export function visualSpans(spans: Span[], floor = 0.1): { id: string; x0: number; x1: number }[] {
  if (!spans.length) return [];
  const f = Math.min(floor, 1 / spans.length);
  const widths = spans.map((s) => s.end - s.start);
  // Raise the narrow spans to the floor, and take the difference from the wide ones in proportion.
  const small = widths.map((w) => w < f);
  const need = small.reduce((acc, isSmall, i) => acc + (isSmall ? f - widths[i] : 0), 0);
  const wide = widths.reduce((acc, w, i) => acc + (small[i] ? 0 : w), 0);
  const scaled = widths.map((w, i) => (small[i] ? f : wide ? w - (need * w) / wide : 1 / spans.length));
  const out = [];
  let at = 0;
  for (let i = 0; i < spans.length; i++) {
    out.push({ id: spans[i].id, x0: at, x1: at + scaled[i] });
    at += scaled[i];
  }
  return out;
}

/** Where a share of all the work sits on the visual scale. */
export function mapShare(share: number, spans: Span[], visual: { x0: number; x1: number }[]): number {
  for (let i = 0; i < spans.length; i++) {
    const s = spans[i];
    if (share <= s.end || i === spans.length - 1) {
      const t = s.end > s.start ? Math.min(1, Math.max(0, (share - s.start) / (s.end - s.start))) : 0;
      return visual[i].x0 + t * (visual[i].x1 - visual[i].x0);
    }
  }
  return 0;
}

/** What about a story the home shows: a change in it marks the story briefly (D9). */
export function storySignature(n: GraphNode): string {
  return [
    n.tracker?.state ?? "",
    n.plan_status ?? "",
    n.runtime?.status ?? "",
    n.approval ?? "",
    n.question ? "asks" : "",
    n.delivery?.state ?? "",
    String(n.delivery?.pulls?.length ?? 0),
  ].join("|");
}

/** The stories whose state changed between two graphs. */
export function changedStories(before: Map<string, string>, nodes: GraphNode[]): { changed: string[]; now: Map<string, string> } {
  const now = new Map<string, string>();
  const changed: string[] = [];
  for (const node of nodes) {
    if (node.kind !== "story") continue;
    const sig = storySignature(node);
    now.set(node.plan_key, sig);
    const old = before.get(node.plan_key);
    if (before.size && old !== undefined && old !== sig) changed.push(node.plan_key);
  }
  return { changed, now };
}
