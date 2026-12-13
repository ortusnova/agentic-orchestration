/** The merged graph the Go control plane serves on /api/projects/{slug}/graph and SSE /events. */
import type { Fleet, RunState } from "./fleet";
import type { HomeDoc } from "./home";

export type NodeStatus = "draft" | "synced" | "orphaned";

export interface Runtime {
  status: "running" | "retrying" | "budget_held";
  turn_count?: number | null;
  last_message?: string | null;
  attempt?: number | null;
  stage?: string | null;
  session_id?: string | null;
  workflow_run_id?: string | null;
  worker_id?: string | null;
  capabilities?: string[];
  held?: boolean;
  holder?: string | null;
  watchable?: boolean;
}

export interface TrackerView {
  id: string;
  identifier: string;
  title: string;
  state: string;
  terminal: boolean;
  url: string | null;
  parent_id: string | null;
  pr?: string | null;
}

export interface GraphNode {
  plan_key: string;
  /** Authoritative story ID in CNPG (falls back to plan_key when absent). */
  story_id?: string | null;
  kind: "epic" | "story";
  change: string;
  title: string;
  body?: string;
  approval: "approved" | "draft" | "unplanned" | null;
  has_spec: boolean | null;
  depth: number;
  deliverable_kind: string | null;
  covers: string[];
  acceptance_criteria: string[];
  status: NodeStatus;
  tracker: TrackerView | null;
  runtime: Runtime | null;
  /** Stories only: active Hatchet run / pull-request state. */
  run_state?: RunState | null;
  plan_status?: PlanStatus | null;
  held_by?: string[];
  rereview?: { reason: string; ref: string } | null;
  frozen?: boolean;
  approved_by?: { name: string; id: string } | null;
  approved_at?: number | null;
  review?: "human" | "criteria" | "ui";
  state?: "delivered" | "cancelled" | "retired" | "needs_revision" | "approved" | "draft";
  state_reason?: string;
  lineage?: string[];
  /** Merged pull requests recorded for this story in CNPG. */
  delivery?: Delivery | null;
}

export type PlanStatus =
  | "needs_spec"
  | "draft"
  | "held"
  | "ready"
  | "released"
  | "frozen"
  | "building"
  | "in_review"
  | "click_proofs"
  | "merging"
  | "needs_rereview"
  | "delivered"
  | "delivery_unconfirmed"
  | "cancelled"
  | "retired"
  | "needs_revision";

/** One pull request a story names, as forge sync reported it. */
export interface DeliveryPull {
  ref: string;
  state: "merged" | "open" | "closed" | "unknown" | "pending";
  url: string;
  merge_commit: string | null;
  merge_commit_url: string | null;
  merged_at: string | null;
  reason: string | null;
  attribution?: string | null;
  source?: string | null;
  forge_kind?: string | null;
  head_branch?: string | null;
  pr_title?: string | null;
}

/** "delivered" once every pull request is merged. */
export interface Delivery {
  state: "delivered" | "unconfirmed";
  pulls: DeliveryPull[];
}

export interface PlanError {
  code: string;
  message: string;
  file: string | null;
  change: string | null;
  deliverable: string | null;
  members: string[];
}

export interface PlanStates {
  release: string;
  backlog: string;
  cancel: string;
  done: string;
}

export interface MergedGraph {
  version: number;
  generated_at: number;
  nodes: GraphNode[];
  parents: { child: string; parent: string }[];
  blocks: { blocker: string; blocked: string }[];
  unplanned_changes: string[];
  plan_states?: PlanStates | null;
  validation: { valid: boolean; errors: PlanError[]; version: number };
  sync?: SyncStatus | null;
  home?: HomeDoc | null;
  /** Hatchet workers, capabilities, packs, warm baselines, and active runs. */
  fleet?: Fleet | null;
}

export interface SyncIssueRef {
  plan_key: string;
  issue_id?: string;
  identifier?: string;
}

export interface SyncResult {
  created?: SyncIssueRef[];
  updated?: SyncIssueRef[];
  released?: SyncIssueRef[];
  orphans?: SyncIssueRef[];
  failed?: { op: string; plan_key: string; error: string } | null;
}

export interface SyncStatus {
  state: "idle" | "syncing" | "synced" | "failed" | "disabled";
  synced_at: number | null;
  failed_at: number | null;
  reason: { code: string; message: string } | null;
  result: SyncResult | null;
  retry_at: number | null;
  runs: number;
}

/** A declarative read-only project served by GET /api/projects. */
export interface ProjectSummary {
  slug: string;
  name: string;
  store_path: string;
  valid: boolean;
  errors: number;
  epics: number;
  stories: number;
  active_runs?: number;
  sync?: SyncStatus | null;
}

export function emptyGraph(): MergedGraph {
  return {
    version: 0,
    generated_at: 0,
    nodes: [],
    parents: [],
    blocks: [],
    unplanned_changes: [],
    validation: { valid: true, errors: [], version: 0 },
  };
}

/** Where the operator is in the graph; kept across live SSE updates. */
export interface ViewState {
  epic: string | null;
  selected: string | null;
  showCross: boolean;
}
