/** Who is signed in, for the whole app. The backend's role checks are the
 * ones that count; this only hides what the person cannot do. */

export type Role = "operator" | "planner" | "approver";

export interface Identity {
  name: string;
  email: string;
  roles: Role[];
  id: string;
}

/** The license, and where the source of this workbench is, from /api/about. */
export interface About {
  license: string;
  source_url: string;
}

export const session = $state<{
  identity: Identity | null;
  mode: "oidc" | "local" | "proxy";
  about: About | null;
  authExpired: boolean;
}>({
  identity: null,
  mode: "local",
  about: null,
  authExpired: false,
});

const REAUTH_KEY = "workbench:proxy_reauth_at";
const REAUTH_COOLDOWN_MS = 30_000;

/** Mark the current browser session expired (stops polling storms) and, in proxy mode,
 * trigger at most one clean top-level reload per 30s so Authentik forward-auth renews
 * the cookie without CORS failures or redirect loops. */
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

/** Whether the signed-in person holds role. */
export function can(role: Role): boolean {
  return session.identity?.roles.includes(role) ?? false;
}

/** The sign-in errors the backend redirects back with. */
export const SIGN_IN_ERRORS: Record<string, string> = {
  unverified: "The sign-in could not be verified. Try again.",
  expired: "The sign-in took too long. Try again.",
  no_role: "You have no role in the plan workbench. Ask to be added to its planner or approver group.",
  provider_refused: "The identity provider did not sign you in.",
};
