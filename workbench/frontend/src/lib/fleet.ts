/** Hatchet workers, capabilities, packs, warm baselines, and active runs served via /graph and SSE. */

import type { BillingModeSummary, SubscriptionQuota } from "./api";
import type { BillingMode, QuotaConfidence } from "./billing";

export type Phase = "build" | "review" | "fix" | "live_proof" | "deploy";
export type WorkerVerdict = "stuck" | "moving" | "idle" | "draining";
export type HoldKind = "budget" | "permission" | "gate";
export type WaitKind = "slot" | "capability" | "live_proof" | "drain";
export type PullWait = "review" | "ci" | "conflict" | "live_proof" | "person" | "none";
export type Action = "open" | "pull" | "story" | null;

export interface Size {
  cpu?: number;
  mem_gib?: number;
  disk_gib?: number;
}

export interface StoryRef {
  identifier: string | null;
  key: string | null;
  label: string | null;
  title: string | null;
}

export interface PullRef {
  number: number;
  repository: string | null;
  url: string | null;
  waits_on: PullWait;
}

/** One active Hatchet run executing on a worker. */
export interface Job extends StoryRef {
  worker: string;
  workflow_run_id?: string | null;
  workstream_id?: string | null;
  phase: Phase;
  phase_text: string;
  stage: string | null;
  step: string | null;
  step_at: number | null;
  started_at: number;
  elapsed: number;
  ends_at?: number;
  estimated?: boolean;
  session_id: string | null;
  watchable?: boolean;
  hold: { kind: HoldKind; reason: string; since: number | null; action: Action } | null;
  pull: { number: number; repository: string | null; url: string | null } | null;
  slot?: number;
  status_text?: string | null;
  billing_mode?: BillingMode | null;
  cost_usd?: number | null;
  total_tokens?: number | null;
  estimated_quota_used_pct?: number | null;
  calibration_samples?: number | null;
  confidence?: QuotaConfidence | null;
  window_tokens_used?: number | null;
  provider?: string | null;
  account?: string | null;
  model?: string | null;
}

export interface Stuck extends StoryRef {
  worker: string;
  workflow_run_id?: string | null;
  kind: HoldKind;
  reason: string;
  since: number | null;
  action: Action;
  slot?: number | null;
  phase?: Phase | null;
  billing_mode?: BillingMode | null;
  cost_usd?: number | null;
  total_tokens?: number | null;
  estimated_quota_used_pct?: number | null;
  calibration_samples?: number | null;
  confidence?: QuotaConfidence | null;
  window_tokens_used?: number | null;
  provider?: string | null;
  account?: string | null;
  model?: string | null;
}

export interface Wait extends StoryRef {
  kind: WaitKind;
  reason: string;
  release: string | null;
  since: number | null;
  pull?: PullRef | null;
}

export interface Reason {
  code: string;
  text: string;
  identifier?: string | null;
  key?: string | null;
  action?: Action;
  url?: string | null;
  worker?: string | null;
}

/** One capability-advertising Hatchet worker (worker-daemon) in the fleet. */
export interface Worker {
  id?: string;
  name: string;
  last_seen: number | null;
  slots: number;
  slots_known?: boolean;
  busy: number;
  capacity: Size | null;
  used: Size | null;
  verdict: WorkerVerdict;
  reasons: Reason[];
  capabilities?: string[];
  packs?: string[];
  warm_baselines?: string[];
  jobs: Job[];
  stuck: Stuck[];
  waits: Wait[];
  draining?: { reason: string | null; since: number | null } | null;
}

export interface Pull extends StoryRef {
  number: number;
  repository: string | null;
  url: string | null;
  waits_on: PullWait;
  waits_text: string;
  reason: string | null;
  since: number | null;
  worker: string;
  stuck: boolean;
}

export interface HatchetStatus {
  reachable: boolean;
  error?: string | null;
  active_runs?: number;
  registered_workers?: number;
}

export interface Fleet {
  generated_at?: number;
  hatchet?: HatchetStatus | null;
  workers: Worker[];
  pulls: Pull[];
  billing_modes?: Record<string, BillingModeSummary>;
  subscription_quotas?: SubscriptionQuota[];
  error?: string;
}

/** A story's active Hatchet run state in its inspector panel. */
export interface RunState {
  status: "running" | "stuck" | "waiting" | "pull";
  worker: string | null;
  workflow_run_id?: string | null;
  workstream_id?: string | null;
  slot: number | null;
  why: string;
  release: string | null;
  kind: string | null;
  action: Action;
  phase: Phase | null;
  step: string | null;
  started_at?: number;
  pull: (PullRef & { waits_text: string; reason: string | null; stuck: boolean }) | null;
  billing_mode?: BillingMode | null;
  cost_usd?: number | null;
  total_tokens?: number | null;
  estimated_quota_used_pct?: number | null;
  calibration_samples?: number | null;
  confidence?: QuotaConfidence | null;
  window_tokens_used?: number | null;
  provider?: string | null;
  account?: string | null;
  model?: string | null;
}

export const WORKER_VERDICT_TEXT: Record<WorkerVerdict, string> = {
  stuck: "stuck",
  moving: "moving",
  idle: "idle",
  draining: "draining",
};

export const WAIT_TEXT: Record<WaitKind, string> = {
  slot: "a slot",
  capability: "a capability",
  live_proof: "a live proof",
  drain: "the host to drain",
};

/** A time in UTC, to the minute: "14:00 UTC", with the date when it is not today's. */
export function clockText(t: number, now: number): string {
  const iso = new Date(t * 1000).toISOString();
  const day = iso.slice(0, 10) === new Date(now * 1000).toISOString().slice(0, 10) ? "" : `${iso.slice(0, 10)} `;
  return `${day}${iso.slice(11, 16)} UTC`;
}

/** A duration in words: "40 s", "25 min", "2.0 h". */
export function duration(seconds: number | null | undefined): string {
  if (seconds == null || !Number.isFinite(seconds)) return "—";
  const s = Math.max(0, Math.round(seconds));
  if (s < 90) return `${s} s`;
  if (s < 5400) return `${Math.round(s / 60)} min`;
  if (s < 172800) return `${(s / 3600).toFixed(1)} h`;
  return `${Math.round(s / 86400)} d`;
}

const gib = (n: number | undefined) => (n == null ? "?" : Number.isInteger(n) ? `${n}` : n.toFixed(1));

/** A worker's capacity and use in words, each resource apart. */
export function capacityText(w: Pick<Worker, "slots" | "busy" | "capacity" | "used">): string[] {
  const out = [`${w.busy} / ${w.slots} slots`];
  if (w.capacity) {
    const u = w.used ?? {};
    out.push(
      `${gib(u.cpu)} / ${gib(w.capacity.cpu)} CPU`,
      `${gib(u.mem_gib)} / ${gib(w.capacity.mem_gib)} GiB memory`,
      `${gib(u.disk_gib)} / ${gib(w.capacity.disk_gib)} GiB disk`,
    );
  }
  return out;
}

/** What releases a wait, as one sentence. */
export function releaseText(release: string, lead: "by" | "when" = "by"): string {
  const r = release.trim();
  if (/^released\b/i.test(r)) return /[.!?]$/.test(r) ? r : `${r}.`;
  return `Released ${lead} ${r.replace(/[.]$/, "")}.`;
}

export const ACTION_TEXT: Record<Exclude<Action, null>, string> = {
  open: "Inspect run",
  pull: "Open pull request",
  story: "Open story",
};
