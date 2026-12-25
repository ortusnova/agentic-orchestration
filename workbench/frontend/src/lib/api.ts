/** The ao-control backend: the browser's only server. */
import {
  clearAuthExpired,
  markAuthExpired,
  session,
  tenantHeaders,
  type About,
  type MePayload,
  type TenantOption,
} from "./identity.svelte";
import type { BillingMode, QuotaConfidence } from "./billing";
import type { AttentionItem } from "./home";
import { reportClientError } from "./telemetry";
import type { MergedGraph, ProjectSummary, SyncStatus } from "./types";

export type { BillingMode, QuotaConfidence } from "./billing";

export class ApiError extends Error {
  constructor(readonly status: number, readonly code: string, message: string, readonly body: unknown = null) {
    super(message);
  }
}

export function isAuthExpiredError(err: unknown): boolean {
  return err instanceof ApiError && (err.code === "auth_expired" || err.status === 401);
}

export function isMfaRequiredError(err: unknown): boolean {
  if (!(err instanceof ApiError) || err.status !== 403) return false;
  return err.code === "mfa_required" || /\bmfa\b/i.test(err.message);
}

/** Append ?tenant_id= for browser EventSource SSE endpoints (which cannot send custom headers)
 * and proxy-mode requests where ao-control resolves tenant_id from query params. */
function withTenantQuery(base: string): string {
  const tenant = session.activeTenant.trim();
  if (!tenant) return base;
  return withQuery(base, { tenant_id: tenant });
}

/** Probe /api/me to distinguish an expired forward-auth cookie from a backend disconnect. */
export async function probeAuthSession(): Promise<boolean> {
  if (session.authExpired) return false;
  try {
    const r = await fetch("/api/me", {
      method: "GET",
      credentials: "same-origin",
      redirect: "manual",
      headers: tenantHeaders(false),
    });
    if (r.type === "opaqueredirect" || (r.status >= 300 && r.status < 400) || r.status === 401) {
      if (session.identity !== null) markAuthExpired();
      return false;
    }
    return r.ok;
  } catch {
    return !session.authExpired;
  }
}

/** Attach auth-expiry teardown to any EventSource so expired cookies do not cause reconnect storms. */
export function attachSSEAuthGuard(es: EventSource, onError?: () => void): void {
  es.onerror = () => {
    onError?.();
    if (session.authExpired) {
      es.close();
      return;
    }
    void probeAuthSession().then((ok) => {
      if (!ok && session.authExpired) es.close();
    });
  };
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  if (session.authExpired && path !== "/api/me" && path !== "/api/login" && path !== "/api/auth/mode") {
    throw new ApiError(401, "auth_expired", "Your session expired. Sign in again to continue.");
  }
  let r: Response;
  try {
    r = await fetch(path, {
      method,
      credentials: "same-origin",
      redirect: "manual",
      headers: tenantHeaders(body !== undefined),
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (err) {
    const msg = err instanceof Error ? err.message : "Network error";
    reportClientError({ kind: "api_network", message: msg, path, status: 0 });
    throw err;
  }
  // Forward-auth proxies respond 302 to an external IdP origin when the session cookie expires.
  // With `redirect: "manual"`, fetch surfaces `type === "opaqueredirect"` (status 0) instead of failing CORS.
  if (r.type === "opaqueredirect" || (r.status >= 300 && r.status < 400)) {
    if (session.identity !== null) markAuthExpired();
    throw new ApiError(401, "auth_expired", "Your session expired. Sign in again to continue.");
  }
  if (r.status === 401 && path !== "/api/me" && path !== "/api/login" && path !== "/api/auth/mode") {
    if (session.identity !== null) markAuthExpired();
    throw new ApiError(401, "auth_expired", "Your session expired. Sign in again to continue.");
  }
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const err = (data as { error?: { code?: string; message?: string } }).error ?? {};
    const message = err.message ?? r.statusText;
    if (r.status >= 500) {
      reportClientError({ kind: "api_http", message, path, status: r.status });
    }
    throw new ApiError(r.status, err.code ?? "error", message, data);
  }
  if (path === "/api/me") clearAuthExpired();
  return data as T;
}

function withQuery(base: string, params: Record<string, string | number | boolean | undefined>): string {
  const [rawPath, existingQuery = ""] = base.split("?");
  const q = new URLSearchParams(existingQuery);
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") q.set(k, String(v));
  }
  const s = q.toString();
  return s ? `${rawPath}?${s}` : rawPath;
}

export interface StoryDecisionBody {
  reason?: string;
}

export interface StoryDecisionResponse {
  story_id: string;
  status: string;
  decision?: string;
  audit_id?: number;
}

export interface BrokerCommandBody {
  op: "steer" | "prompt" | "permit" | "interrupt" | "handback" | "state";
  text?: string;
  id?: string;
  option_id?: string;
}

/** Matches SessionDTO in control-plane/internal/api/http/interactive_sessions.go. */
export interface InteractiveSession {
  id: string;
  owner_principal?: string;
  owner_key?: string;
  status: string;
  model?: string;
  provider?: string;
  profile?: string;
  workclass?: string;
  workspace_uri?: string;
  worker_id?: string;
  hatchet_run_id?: string;
  sandbox_id?: string;
  broker_url?: string;
  acp_session_id?: string;
  checkpoint_ref?: string;
  created_at?: number;
  updated_at?: number;
}

/** Matches ModelCatalogItem in control-plane/internal/api/http/provider_auth_routes.go. */
export interface ModelCatalogEntry {
  id: string;
  model: string;
  provider: string;
  scope: string;
  billing_mode: string;
  adapter?: string;
  available: boolean;
  connected?: boolean;
}

export interface CreateSessionBody {
  model?: string;
  profile?: string;
  workclass?: string;
  workspace?: string;
  workspace_uri?: string;
  metadata?: Record<string, unknown>;
}

/** Matches WorkstreamFlow in control-plane/internal/api/domain/catalog.go. */
export interface WorkstreamFlow {
  id: string;
  slug: string;
  name: string;
  description?: string;
  workclass?: string;
  steps?: { id: string; name: string; kind: string; workclass?: string; agent?: string; timeout_seconds?: number }[];
  gates?: { after_step: string; kind: string; required_role?: string; require_mfa?: boolean; description?: string }[];
  default_budget_usd?: number;
  enabled: boolean;
  metadata?: Record<string, unknown>;
  created_at?: string;
  updated_at?: string;
}

/** Matches WorkClassRecord in control-plane/internal/api/domain/catalog.go. */
export interface CatalogWorkClass {
  id: string;
  name: string;
  description?: string;
  config_json: string;
  enabled: boolean;
  created_at?: string;
  updated_at?: string;
}

/** Matches ProjectRecord in control-plane/internal/api/domain/catalog.go. */
export interface CatalogProject {
  id: string;
  slug: string;
  name: string;
  description?: string;
  default_branch?: string;
  spec_store_path?: string;
  metadata?: Record<string, unknown>;
  created_at?: string;
  updated_at?: string;
}

/** Matches RepositoryRecord in control-plane/internal/api/domain/catalog.go. */
export interface CatalogRepository {
  id: string;
  project_id: string;
  forge_kind: string;
  slug: string;
  default_branch?: string;
  metadata?: Record<string, unknown>;
  created_at?: string;
  updated_at?: string;
}

/** Matches UsageRecord in control-plane/internal/api/domain/metering.go. */
export interface MeteringUsageRecord {
  id: string;
  workstream_id?: string;
  session_id?: string;
  provider?: string;
  model?: string;
  billing_mode?: string;
  input_tokens: number;
  output_tokens: number;
  cached_tokens?: number;
  cost_usd: number;
  recorded_at?: string;
}

/** Matches UsageAggregate in control-plane/internal/api/store/tenant/metering.go. */
export interface MeteringUsageAggregate {
  record_count: number;
  input_tokens: number;
  output_tokens: number;
  cached_tokens: number;
  total_tokens: number;
  total_cost_usd: number;
}

/** Matches QuotaWindow in control-plane/internal/api/domain/metering.go. */
export interface MeteringQuotaWindow {
  id: string;
  scope: string;
  scope_id: string;
  period: string;
  limit_usd: number;
  spent_usd: number;
  limit_tokens: number;
  spent_tokens: number;
  window_start?: string;
  window_end?: string;
}

/** Autonomous goal record from /api/ao/goals. */
export interface AOGoal {
  id: string;
  title: string;
  description?: string;
  status: string;
  priority: number;
  project?: string;
  tags?: string[];
  created_by?: string;
  created_at?: number;
  updated_at?: number;
  status_reason?: string;
}

export interface CreateGoalBody {
  title: string;
  description?: string;
  priority?: number;
  project?: string;
  tags?: string[];
}

/** Matches formatTask() in control-plane/internal/api/http/remote_tasks.go. */
export interface RemoteTask {
  task_id?: string;
  workstream_id?: string;
  id?: string;
  title?: string;
  workclass_id?: string;
  workflow_name?: string;
  workflow_run_id?: string;
  hatchet_status?: string;
  dispatch_backend?: string;
  status: string;
  repository?: string;
  branch?: string;
  pr_ref?: string;
  project?: string;
  plan_key?: string;
  worker_host?: string;
  session_id?: string;
  created_at?: number;
  updated_at?: number;
}

export interface DispatchRemoteTaskBody {
  workclass: string;
  title: string;
  repo?: string;
  project?: string;
  prompt?: string;
}

/** Open specification pull request from /api/v1/spec-prs. */
export interface SpecPRSummary {
  number: number;
  title: string;
  url: string;
  repository: string;
  author: string;
  draft: boolean;
  head_branch: string;
  head_sha?: string;
  base_branch: string;
  updated_at?: string;
  changes: string[];
  breakdown_changes: string[];
  has_breakdown: boolean;
}

/** Stage 1 boundary proposal from /api/v1/boundary-proposals. */
export interface BoundaryProposal {
  attention_item_id: string;
  workstream_id?: string;
  project?: string;
  work_class?: string;
  pr_url?: string;
  pr_number?: number;
  touched_proposal_paths: string[];
  boundary_diff_summary?: string;
  breaking_change: boolean;
  proposal_pr_only: boolean;
  waiting_story_ids: string[];
  status?: string;
  forge_merge_required: boolean;
}

/** Provider auth connection from /api/v1/auth/providers. */
export interface ProviderConnection {
  principal?: string;
  provider: string;
  account?: string;
  status: string;
  opt_in_autonomous?: boolean;
  scopes?: string[];
  connected_at?: number;
  revoked_at?: number | null;
  updated_at?: number;
}

export interface ConnectProviderBody {
  provider: string;
  credential?: string;
  account?: string;
  opt_in_autonomous?: boolean;
  scopes?: string[];
}

export const api = {
  me: () => request<MePayload>("GET", "/api/me"),
  authMode: () => request<{ mode: "oidc" | "local" | "proxy" }>("GET", "/api/auth/mode"),
  tenants: () => request<{ tenants: (string | TenantOption)[] }>("GET", "/api/v1/tenants"),
  about: () => request<About>("GET", "/api/about"),
  login: (password: string) => request<{ signed_in: boolean }>("POST", "/api/login", { password }),
  logout: () => request<{ signed_in: false; end_session_url: string | null }>("POST", "/api/logout"),
  projects: () => request<{ projects: ProjectSummary[] }>("GET", "/api/projects"),
  project: (slug: string) => request<{ project: ProjectSummary }>("GET", projectPath(slug)),
  gateDecision: (gateId: string, body: { decision: "approve" | "reject"; reason?: string; comment?: string }) =>
    request<{ item: AttentionItem; audit_id: number }>("POST", `/api/ao/gates/${encodeURIComponent(gateId)}/decision`, body),
  approveStory: (storyId: string, body: StoryDecisionBody = {}) =>
    request<StoryDecisionResponse>("POST", `/api/v1/stories/${encodeURIComponent(storyId)}/approve`, body),
  rejectStory: (storyId: string, body: StoryDecisionBody = {}) =>
    request<StoryDecisionResponse>("POST", `/api/v1/stories/${encodeURIComponent(storyId)}/reject`, body),
  cancelStory: (storyId: string, body: StoryDecisionBody = {}) =>
    request<StoryDecisionResponse>("POST", `/api/v1/stories/${encodeURIComponent(storyId)}/cancel`, body),
  workstreamEventsUrl: (workstreamId: string) =>
    withTenantQuery(`/api/ao/workstreams/${encodeURIComponent(workstreamId)}/events`),
  workstreamCommand: (workstreamId: string, body: BrokerCommandBody) =>
    request<Record<string, unknown>>("POST", `/api/ao/workstreams/${encodeURIComponent(workstreamId)}/commands`, body),
  sessions: (all = false) =>
    request<{ sessions: InteractiveSession[]; total: number }>("GET", all ? "/api/v1/sessions?all=true" : "/api/v1/sessions"),
  createSession: (body: CreateSessionBody) =>
    request<{ session: InteractiveSession }>("POST", "/api/v1/sessions", body),
  sessionEventsUrl: (sessionId: string) =>
    withTenantQuery(`/api/v1/sessions/${encodeURIComponent(sessionId)}/events`),
  sessionCommand: (sessionId: string, body: BrokerCommandBody) =>
    request<Record<string, unknown>>("POST", `/api/v1/sessions/${encodeURIComponent(sessionId)}/commands`, body),
  checkpointSession: (sessionId: string) =>
    request<Record<string, unknown>>("POST", `/api/v1/sessions/${encodeURIComponent(sessionId)}/checkpoint`, {}),
  stopSession: (sessionId: string) =>
    request<Record<string, unknown>>("POST", `/api/v1/sessions/${encodeURIComponent(sessionId)}/stop`, {}),
  models: () =>
    request<{
      principal?: string;
      session_mode?: string;
      providers?: Record<string, string[]>;
      models: ModelCatalogEntry[];
      connected_providers?: ProviderConnection[];
    }>("GET", "/api/v1/models"),
  // WorkstreamFlows, Catalog, and Metering
  flows: (params: { enabled?: boolean; workclass?: string } = {}) =>
    request<{ flows: WorkstreamFlow[] }>("GET", withQuery("/api/v1/flows", params)),
  catalogWorkclasses: () =>
    request<{ workclasses: CatalogWorkClass[] }>("GET", "/api/v1/catalog/workclasses"),
  catalogProjects: () =>
    request<{ projects: CatalogProject[] }>("GET", "/api/v1/catalog/projects"),
  catalogRepositories: () =>
    request<{ repositories: CatalogRepository[] }>("GET", "/api/v1/catalog/repositories"),
  meteringUsage: (params: { workstream_id?: string; provider?: string; limit?: number } = {}) =>
    request<{ records: MeteringUsageRecord[]; aggregate: MeteringUsageAggregate }>(
      "GET",
      withQuery("/api/v1/metering/usage", params),
    ),
  meteringQuotas: (params: { scope?: string; scope_id?: string } = {}) =>
    request<{ quotas: MeteringQuotaWindow[] }>("GET", withQuery("/api/v1/metering/quotas", params)),
  // Goals management
  goals: (params: { project?: string; status?: string } = {}) =>
    request<{ goals: AOGoal[]; total: number }>("GET", withQuery("/api/ao/goals", params)),
  createGoal: (body: CreateGoalBody) =>
    request<{ goal: AOGoal }>("POST", "/api/ao/goals", body),
  pauseGoal: (goalId: string, reason = "") =>
    request<{ goal: AOGoal }>("POST", `/api/ao/goals/${encodeURIComponent(goalId)}/pause`, reason ? { reason } : {}),
  resumeGoal: (goalId: string, reason = "") =>
    request<{ goal: AOGoal }>("POST", `/api/ao/goals/${encodeURIComponent(goalId)}/resume`, reason ? { reason } : {}),
  reprioritizeGoal: (goalId: string, priority: number, reason = "") =>
    request<{ goal: AOGoal }>(
      "POST",
      `/api/ao/goals/${encodeURIComponent(goalId)}/reprioritize`,
      reason ? { priority, reason } : { priority },
    ),
  // Remote tasks, Spec PRs, Boundary Proposals, Provider Auth
  remoteTasks: (params: { project?: string; status?: string; workclass?: string; limit?: number } = {}) =>
    request<{ tasks: RemoteTask[]; total?: number }>("GET", withQuery("/api/v1/remote-tasks", params)),
  dispatchRemoteTask: (body: DispatchRemoteTaskBody) =>
    request<RemoteTask>("POST", "/api/v1/remote-tasks", body),
  cancelRemoteTask: (taskId: string, reason = "") =>
    request<Record<string, unknown>>(
      "POST",
      `/api/v1/remote-tasks/${encodeURIComponent(taskId)}/cancel`,
      reason ? { reason } : {},
    ),
  specPrs: (project?: string) =>
    request<{ repository?: string; pulls: SpecPRSummary[]; total: number }>(
      "GET",
      withQuery("/api/v1/spec-prs", { project }),
    ),
  boundaryProposals: (project?: string, includeResolved = false) =>
    request<{ proposals: BoundaryProposal[]; total: number }>(
      "GET",
      withQuery("/api/v1/boundary-proposals", { project, include_resolved: includeResolved || undefined }),
    ),
  authProviders: (includeRevoked = false) =>
    request<{ principal?: string; providers: ProviderConnection[]; total: number }>(
      "GET",
      withQuery("/api/v1/auth/providers", { include_revoked: includeRevoked || undefined }),
    ),
  connectProvider: (body: ConnectProviderBody) =>
    request<Record<string, unknown>>("POST", "/api/v1/auth/connect", body),
  revokeProvider: (provider: string) =>
    request<Record<string, unknown>>("POST", "/api/v1/auth/revoke", { provider }),
};

export const projectPath = (slug: string) => `/api/projects/${encodeURIComponent(slug)}`;

/** Declarative project routes served by ao-control. */
export function projectApi(slug: string) {
  const p = projectPath(slug);
  return {
    graph: () => request<MergedGraph>("GET", `${p}/graph`),
    retrySync: () => request<SyncStatus>("POST", `${p}/sync/retry`),
    egressUsage: () => request<EgressUsage>("GET", `${p}/egress/usage`),
    egressBudgetOverride: (body: BudgetOverrideBody) =>
      request<{ ok: boolean; subject: EgressSubjectUsage; override: EgressOverrideRecord }>("POST", `${p}/egress/budget-override`, body),
    changeRequirements: <T>(change: string) =>
      request<{ capabilities: T }>("GET", `${p}/changes/${encodeURIComponent(change)}/requirements`),
    get events() {
      return withTenantQuery(`${p}/events`);
    },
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

/** One job or workstream's cumulative LLM usage and quota status from egress metering. */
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

/** Subscribe to graph SSE updates; pauses cleanly if forward-auth expires. */
export function subscribeGraph(slug: string, onGraph: (g: MergedGraph) => void, onError?: () => void): () => void {
  const es = new EventSource(projectApi(slug).events, { withCredentials: true });
  es.addEventListener("graph", (e) => onGraph(JSON.parse((e as MessageEvent).data)));
  attachSSEAuthGuard(es, onError);
  return () => es.close();
}
