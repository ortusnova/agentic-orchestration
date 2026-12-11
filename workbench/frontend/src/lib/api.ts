/** The workbench backend: the browser's only server. */
import type { About, Identity } from "./identity.svelte";
import type { BillingMode, QuotaConfidence } from "./billing";
import type { Fleet } from "./fleet";
import type { AttentionInbox, AttentionItem, HomeDelivery } from "./home";
import type { MergedGraph, ProjectSummary, Supervisor, SyncStatus, TrackerProject } from "./types";

export type { BillingMode, QuotaConfidence } from "./billing";

export class ApiError extends Error {
  constructor(readonly status: number, readonly code: string, message: string, readonly body: unknown = null) {
    super(message);
  }
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  const r = await fetch(path, {
    method,
    credentials: "same-origin",
    headers: body === undefined ? {} : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const err = (data as { error?: { code?: string; message?: string } }).error ?? {};
    throw new ApiError(r.status, err.code ?? "error", err.message ?? r.statusText, data);
  }
  return data as T;
}

export const api = {
  me: () => request<{ signed_in: boolean; mode: "oidc" | "local" | "proxy"; identity: Identity }>("GET", "/api/me"),
  authMode: () => request<{ mode: "oidc" | "local" | "proxy" }>("GET", "/api/auth/mode"),
  about: () => request<About>("GET", "/api/about"),
  login: (password: string) => request<{ signed_in: boolean }>("POST", "/api/login", { password }),
  logout: () => request<{ signed_in: false; end_session_url: string | null }>("POST", "/api/logout"),
  projects: () => request<{ projects: ProjectSummary[] }>("GET", "/api/projects"),
  createProject: (body: { name: string; slug: string; huly_project: string }) =>
    request<{ project: ProjectSummary; tracker: TrackerProject }>("POST", "/api/projects", body),
  project: (slug: string) =>
    request<{ project: ProjectSummary; tracker: TrackerProject | null; tracker_error: string | null }>("GET", projectPath(slug)),
  renameProject: (slug: string, name: string) => request<{ project: ProjectSummary }>("PATCH", projectPath(slug), { name }),
  deleteProject: (slug: string) => request<{ deleted: string; store_path: string; huly_project: string }>("DELETE", projectPath(slug)),
  inbox: (project?: string) =>
    request<AttentionInbox>("GET", project ? `/api/v1/inbox?project=${encodeURIComponent(project)}` : "/api/v1/inbox"),
  deliveries: (project?: string) =>
    request<{ deliveries: HomeDelivery[]; total: number }>(
      "GET",
      project ? `/api/v1/deliveries?project=${encodeURIComponent(project)}` : "/api/v1/deliveries",
    ),
  gateDecision: (gateId: string, body: { decision: "approve" | "reject"; reason?: string; comment?: string }) =>
    request<{ item: AttentionItem; audit_id: number }>("POST", `/api/ao/gates/${encodeURIComponent(gateId)}/decision`, body),
};

export const projectPath = (slug: string) => `/api/projects/${encodeURIComponent(slug)}`;

/** The routes of one project: its graph, sync, approval, and planning session. */
export function projectApi(slug: string) {
  const p = projectPath(slug);
  return {
    graph: () => request<MergedGraph>("GET", `${p}/graph`),
    syncStatus: () => request<SyncStatus>("GET", `${p}/sync`),
    retrySync: () => request<SyncStatus>("POST", `${p}/sync/retry`),
    approve: (target: { keys?: string[]; epic?: string }) => request<{ approved: string[] }>("POST", `${p}/approve`, target),
    pullBack: (key: string) => request<unknown>("POST", `${p}/stories/pull-back`, { key }),
    cancel: (key: string) => request<{ cancelled: string; rereview: string[] }>("POST", `${p}/stories/cancel`, { key }),
    supersede: (key: string) => request<{ superseded: string; by: string }>("POST", `${p}/stories/supersede`, { key }),
    answer: (key: string, text: string) => request<{ answered: string; identifier: string }>("POST", `${p}/stories/answer`, { key, text }),
    supervisor: (op: "pause" | "resume", sortie: string | null = null) =>
      request<{ supervisor: Supervisor | null }>("POST", `${p}/supervisor/${op}${sortie ? `?sortie=${encodeURIComponent(sortie)}` : ""}`),
    seeNotifications: (ids: number[]) => request<{ seen: number }>("POST", `${p}/notifications/seen`, { ids }),
    grantSessions: (key: string, sessions: number) =>
      request<{ granted: number; sortie: string }>("POST", `${p}/stories/sessions`, { key, sessions }),
    faultDone: (id: string) =>
      request<{ done: string; resolved: boolean; released: string[]; last_check_error: string | null }>("POST", `${p}/faults/done`, { id }),
    workers: () => request<Fleet>("GET", `${p}/workers`),
    egressUsage: () => request<EgressUsage>("GET", `${p}/egress/usage`),
    egressBudgetOverride: (body: BudgetOverrideBody) =>
      request<{ ok: boolean; subject: EgressSubjectUsage; override: EgressOverrideRecord }>("POST", `${p}/egress/budget-override`, body),
    session: () => request<SessionStatus>("GET", `${p}/session`),
    startSession: (message: string) => request<SessionStatus>("POST", `${p}/session`, { message }),
    stopSession: () => request<SessionStatus>("DELETE", `${p}/session`),
    command: (cmd: Record<string, unknown>) => request<unknown>("POST", `${p}/session/commands`, cmd),
    sessionConfig: () => request<SessionConfig>("GET", `${p}/session/config`),
    setSessionConfig: (category: ConfigCategory, value: string) => request<SessionConfig>("PUT", `${p}/session/config`, { category, value }),
    sessionEvents: `${p}/session/events`,
    workerMessages: (id: string) => request<{ commands: WorkerCommand[] }>("GET", `${p}/workers/${encodeURIComponent(id)}/messages`),
    workerCommand: (id: string, cmd: Record<string, unknown>) => request<unknown>("POST", `${p}/workers/${encodeURIComponent(id)}/commands`, cmd),
    workerEvents: (id: string) => `${p}/workers/${encodeURIComponent(id)}/events`,
    events: `${p}/events`,
  };
}

/** One empirical 429 / RESOURCE_EXHAUSTED calibration trip observation. */
export interface SubscriptionQuotaTrip {
  tokens_consumed_in_window: number;
  window_elapsed: string;
  window_elapsed_seconds: number;
  observed_cooldown: string;
  observed_cooldown_seconds: number;
  timestamp: string;
}

/** Empirical rolling-window quota status for one subscription (provider, account, model) bucket. */
export interface SubscriptionQuota {
  provider: string;
  account: string;
  model: string;
  billing_mode: BillingMode;
  source?: string;
  window?: string;
  window_seconds?: number;
  window_started_at?: string;
  window_resets_at?: string;
  window_elapsed_seconds?: number;
  active?: boolean;
  input_tokens?: number;
  output_tokens?: number;
  cache_read_tokens?: number;
  cache_write_tokens?: number;
  tokens_consumed_in_window: number;
  window_tokens_used: number;
  total_tokens: number;
  requests?: number;
  estimated_window_tokens?: number | null;
  estimated_window_capacity_tokens: number | null;
  estimated_quota_used_pct: number | null;
  calibration_samples: number;
  confidence: QuotaConfidence;
  trip_count?: number;
  last_trip_at?: string | null;
  last_observed_cooldown?: string;
  last_observed_cooldown_seconds?: number;
  recent_trips?: SubscriptionQuotaTrip[];
  updated_at?: string;
}

/** Aggregated usage totals for one billing mode (api, subscription, or local). */
export interface BillingModeSummary {
  billing_mode: BillingMode;
  input_tokens: number;
  output_tokens: number;
  cache_read_tokens: number;
  cache_write_tokens: number;
  total_tokens: number;
  requests: number;
  job_count: number;
  cost_usd: number | null;
}

/** One job or workstream's cumulative LLM usage and quota status from cp-egress. */
export interface EgressSubjectUsage {
  id: string;
  scope: "job" | "workstream";
  workstream_id?: string;
  billing_mode?: BillingMode;
  provider?: string;
  account?: string;
  model?: string;
  input_tokens: number;
  output_tokens: number;
  cache_read_tokens: number;
  cache_write_tokens: number;
  total_tokens: number;
  cost_usd: number | null;
  requests: number;
  limit_usd: number;
  limit_tokens: number;
  override_usd: number;
  override_tokens: number;
  soft_warned: boolean;
  runaway_locked: boolean;
  blocked: boolean;
  stop_reason?: string;
  breaches: number;
  estimated_quota_used_pct?: number | null;
  calibration_samples?: number;
  confidence?: QuotaConfidence;
  window_tokens_used?: number;
}

export interface EgressOverrideRecord {
  scope: string;
  id: string;
  add_usd?: number;
  add_tokens?: number;
  reset_runaway?: boolean;
  operator: string;
  reason: string;
  at: string;
}

export interface EgressUsage {
  configured: boolean;
  acp_gateway_configured?: boolean;
  pricing_version?: string;
  jobs: Record<string, EgressSubjectUsage>;
  workstreams: Record<string, EgressSubjectUsage>;
  overrides: EgressOverrideRecord[];
  billing_modes?: Record<string, BillingModeSummary>;
  subscription_quotas?: SubscriptionQuota[];
  acp_breaker?: { state?: string; trip_count?: number; blocked_count?: number } | null;
  warnings?: string[];
}

export interface BudgetOverrideBody {
  job?: string;
  workstream_id?: string;
  add_usd?: number;
  add_tokens?: number;
  reset_runaway?: boolean;
  reason: string;
}

/** A command a person sent to a worker, and who sent it. */
export interface WorkerCommand {
  id: number;
  op: string;
  text: string | null;
  session_id: string | null;
  actor_id: string;
  actor_name: string;
  time: number;
}

export interface SessionStatus {
  active: boolean;
  key?: string;
  acp_session_id?: string | null;
  /** False for a session whose driver predates model choice: it cannot change model. */
  can_configure?: boolean;
  model?: string | null;
  thought_level?: string | null;
  error?: string | null;
}

/** The ACP config option categories a person may choose. */
export type ConfigCategory = "model" | "thought_level";

/** One choosable session config option, as the agent reports it over ACP. */
export interface ConfigOption {
  id: string;
  category: ConfigCategory;
  name: string;
  currentValue: string | null;
  options: { value: string; name: string }[];
}

export interface SessionConfig {
  options: ConfigOption[];
  /** False while the session starts and its model is still being selected. */
  ready: boolean;
}

/** Subscribe to graph updates; the browser's EventSource reconnects by itself. */
export function subscribeGraph(slug: string, onGraph: (g: MergedGraph) => void, onError?: () => void): () => void {
  const es = new EventSource(projectApi(slug).events, { withCredentials: true });
  es.addEventListener("graph", (e) => onGraph(JSON.parse((e as MessageEvent).data)));
  if (onError) es.onerror = onError;
  return () => es.close();
}
