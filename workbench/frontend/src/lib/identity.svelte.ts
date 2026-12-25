/** Who is signed in, for the whole app. The backend's role and tenant checks
 * are authoritative; this only shapes client state and hides unavailable actions. */

export type Role = "operator" | "planner" | "approver";

export interface TenantOption {
  id: string;
  name?: string;
}

export interface Identity {
  name: string;
  email: string;
  roles: Role[];
  id: string;
  tenant_id?: string;
  org_id?: string;
  groups?: string[];
  has_mfa?: boolean;
  auth_method?: string;
  can_approve?: boolean;
  can_plan?: boolean;
  can_operate?: boolean;
  tenants?: (string | TenantOption)[];
}

export interface MePayload {
  signed_in: boolean;
  mode: "oidc" | "local" | "proxy";
  identity: Identity;
  tenant_id?: string;
  org_id?: string;
  groups?: string[];
  has_mfa?: boolean;
  auth_method?: string;
  can_approve?: boolean;
  can_plan?: boolean;
  can_operate?: boolean;
  tenants?: (string | TenantOption)[];
}

/** The license, and where the source of this workbench is, from /api/about. */
export interface About {
  license: string;
  source_url: string;
}

const ACTIVE_TENANT_KEY = "workbench:active_tenant";

function readSavedTenant(): string {
  if (typeof sessionStorage === "undefined") return "";
  try {
    return (sessionStorage.getItem(ACTIVE_TENANT_KEY) ?? "").trim();
  } catch {
    return "";
  }
}

export function normalizeTenants(raw?: (string | TenantOption)[] | null, currentTenant?: string): TenantOption[] {
  const seen = new Map<string, TenantOption>();
  for (const entry of raw ?? []) {
    if (typeof entry === "string") {
      const id = entry.trim();
      if (id && !seen.has(id)) seen.set(id, { id, name: id });
    } else if (entry && typeof entry.id === "string") {
      const id = entry.id.trim();
      if (id) {
        const existing = seen.get(id);
        const label = entry.name?.trim();
        seen.set(id, { id, name: (label && label !== id ? label : existing?.name) || id });
      }
    }
  }
  const cur = (currentTenant ?? "").trim();
  if (cur && !seen.has(cur)) {
    seen.set(cur, { id: cur, name: cur });
  }
  return [...seen.values()];
}

export const session = $state<{
  identity: Identity | null;
  mode: "oidc" | "local" | "proxy";
  about: About | null;
  authExpired: boolean;
  activeTenant: string;
  tenants: TenantOption[];
}>({
  identity: null,
  mode: "local",
  about: null,
  authExpired: false,
  activeTenant: readSavedTenant(),
  tenants: [],
});

/** Build standard request headers, attaching X-Tenant-ID when an active tenant is set. */
export function tenantHeaders(hasJsonBody = false): Record<string, string> {
  const headers: Record<string, string> = {};
  if (hasJsonBody) headers["Content-Type"] = "application/json";
  const tenant = session.activeTenant.trim();
  if (tenant) headers["X-Tenant-ID"] = tenant;
  return headers;
}

/** Populate session identity, capabilities, and tenant context from GET /api/me.
 * Preserves any previously discovered tenants when /api/me does not include a tenants list. */
export function syncIdentityFromMe(me: MePayload): Identity {
  const raw = me.identity;
  const tenantId = (raw.tenant_id ?? me.tenant_id ?? "").trim() || undefined;
  const orgId = (raw.org_id ?? me.org_id ?? "").trim() || undefined;
  const groups = raw.groups ?? me.groups;
  const hasMfa = raw.has_mfa ?? me.has_mfa;
  const authMethod = raw.auth_method ?? me.auth_method;
  const canApprove = raw.can_approve ?? me.can_approve;
  const canPlan = raw.can_plan ?? me.can_plan;
  const canOperate = raw.can_operate ?? me.can_operate;
  const rawTenants = raw.tenants ?? me.tenants;

  const identity: Identity = {
    ...raw,
    tenant_id: tenantId,
    org_id: orgId,
    groups: groups ? [...groups] : undefined,
    has_mfa: hasMfa,
    auth_method: authMethod,
    can_approve: canApprove,
    can_plan: canPlan,
    can_operate: canOperate,
    tenants: rawTenants,
  };

  session.identity = identity;
  session.mode = me.mode;

  const mergedInputs: (string | TenantOption)[] = [...session.tenants, ...(rawTenants ?? [])];
  session.tenants = normalizeTenants(mergedInputs, tenantId);

  const saved = session.activeTenant.trim();
  const savedValid = saved !== "" && session.tenants.some((t) => t.id === saved);
  if (tenantId && (!savedValid || saved !== tenantId)) {
    setActiveTenant(tenantId);
  } else if (!savedValid) {
    setActiveTenant(session.tenants[0]?.id ?? "");
  }
  return identity;
}

/** Merge available tenants returned by /api/v1/tenants into session state. */
export function setAvailableTenants(raw: (string | TenantOption)[]): void {
  const current = session.activeTenant || session.identity?.tenant_id || "";
  session.tenants = normalizeTenants([...session.tenants, ...raw], current);
  if (!session.activeTenant && session.tenants.length > 0) {
    setActiveTenant(session.tenants[0].id);
  }
}

/** Set active tenant ID for subsequent X-Tenant-ID / ?tenant_id= API requests. */
export function setActiveTenant(tenantId: string): void {
  const clean = tenantId.trim();
  session.activeTenant = clean;
  if (clean && !session.tenants.some((t) => t.id === clean)) {
    session.tenants = [...session.tenants, { id: clean, name: clean }];
  }
  if (typeof sessionStorage !== "undefined") {
    try {
      if (clean) sessionStorage.setItem(ACTIVE_TENANT_KEY, clean);
      else sessionStorage.removeItem(ACTIVE_TENANT_KEY);
    } catch {
      // Ignore storage quota or privacy-mode errors.
    }
  }
}

const REAUTH_KEY = "workbench:proxy_reauth_at";
const REAUTH_COOLDOWN_MS = 30_000;

/** Mark the current browser session expired (stops polling storms) and, in proxy mode,
 * trigger at most one clean top-level reload per 30s so forward-auth renews the session
 * through the identity provider without CORS failures or redirect loops. */
export function markAuthExpired(reload: () => void = () => location.reload()): boolean {
  const wasExpired = session.authExpired;
  session.authExpired = true;
  if (wasExpired || session.mode !== "proxy" || typeof sessionStorage === "undefined") return false;
  try {
    const now = Date.now();
    const last = Number(sessionStorage.getItem(REAUTH_KEY) ?? "0");
    if (Number.isFinite(last) && now - last < REAUTH_COOLDOWN_MS) return false;
    sessionStorage.setItem(REAUTH_KEY, String(now));
  } catch {
    return false;
  }
  reload();
  return true;
}

export function clearAuthExpired(): void {
  session.authExpired = false;
}

/** Whether the signed-in person holds role (honoring capability flags when provided). */
export function can(role: Role): boolean {
  const id = session.identity;
  if (!id) return false;
  if (role === "approver" && typeof id.can_approve === "boolean") return id.can_approve;
  if (role === "planner" && typeof id.can_plan === "boolean") return id.can_plan;
  if (role === "operator" && typeof id.can_operate === "boolean") return id.can_operate;
  return id.roles.includes(role);
}

/** Whether the signed-in principal satisfied MFA step-up claims. */
export function hasMfa(): boolean {
  return Boolean(session.identity?.has_mfa);
}

/** The sign-in errors the backend redirects back with. */
export const SIGN_IN_ERRORS: Record<string, string> = {
  unverified: "The sign-in could not be verified. Try again.",
  expired: "The sign-in took too long. Try again.",
  no_role: "You have no role in the plan workbench. Ask to be added to its planner or approver group.",
  provider_refused: "The identity provider did not sign you in.",
};
