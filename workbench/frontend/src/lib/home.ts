/** Project home projections computed by ao-control from pkg/openspec, CNPG, and Hatchet. */
import type { GraphNode } from "./types";

export type Reason =
  | "no_breakdown"
  | "no_spec"
  | "needs_rereview"
  | "not_approved"
  | "held_for_approval"
  | "waits_on_person"
  | "waits_on_work"
  | "operator_task"
  | "metal_task";

export type Column = "approve" | "spec" | "operator";

export interface TaskRef {
  id: string;
  change: string;
  number: string | null;
  text: string;
  kind: string;
  line: number;
}

export interface NotReadyItem {
  kind: "story" | "change" | "task";
  key: string;
  story_id?: string | null;
  label: string;
  title: string;
  change?: string;
  reason: Reason;
  column: Column | null;
  slack: number;
  urgency: "now" | "soon" | "later";
  critical: boolean;
  dependents: number;
  order: number;
  rank: number | null;
  after?: string[];
  stories?: string[];
  task?: TaskRef;
  unchecked_tasks?: number;
  decision_mode?: "rbac_postgres" | "runtime_hitl" | "informational" | string;
  action: {
    kind: "approve" | "review" | "plan" | "task";
    keys?: string[];
    epic?: string;
    story?: string;
    task?: string;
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

/** goals.yaml <-> changes drift summary. */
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

/** One ranked human-attention item from CNPG attention_items. */
export interface AttentionItem {
  id: string;
  kind: string;
  category: "runtime" | "backlog" | string;
  source: string;
  severity: "critical" | "high" | "medium" | "low" | string;
  title: string;
  summary: string;
  status: "pending" | "approved" | "rejected" | "resolved" | string;
  decision_mode: "runtime_hitl" | "rbac_postgres" | "informational" | string;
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

export interface HomeDoc {
  version?: number;
  generated_at: number;
  error?: string;
  plan: { valid: boolean; errors: number; has_graph: boolean };
  not_ready: NotReadyItem[];
  deliveries?: HomeDelivery[];
  goals_drift?: GoalsDrift | null;
  attention_inbox?: AttentionInbox | null;
  needs_person: {
    total: number;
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

/** A tasks.md line as plain words: no emphasis marks, no code ticks. */
export function plainTask(text: string): string {
  return text.replace(/\*\*|__|`/g, "").replace(/\s+/g, " ").trim();
}

const fmt = (k: number) => (Number.isInteger(k) ? String(k) : k.toFixed(1));

/** The slack in words: shorter is more urgent. */
export function slackText(i: NotReadyItem): string {
  if (i.slack <= 0) return "blocking now";
  const stories = i.slack === 1 ? "1 story" : `${fmt(i.slack)} stories`;
  return `blocks in ${stories}`;
}

/** The slack bar's length, in percent: 4% when blocking now, full at 8 stories or more. */
export function slackWidth(slack: number): number {
  return Math.max(4, Math.min(100, slack * 12.5));
}

/** Human-readable attribution badge text for a CNPG delivery record. */
export function attributionLabel(attribution: string): string {
  if (attribution === "branch") return "workstream branch";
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

/** What about a story the home shows: a change in it marks the story briefly. */
export function storySignature(n: GraphNode): string {
  return [
    n.tracker?.state ?? "",
    n.plan_status ?? "",
    n.runtime?.status ?? "",
    n.approval ?? "",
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
