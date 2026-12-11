/** Shared billing-mode types, formatters, and null-safe sorters for API, subscription, and local LLM telemetry. */

export type BillingMode = "api" | "subscription" | "local";
export type QuotaConfidence = "uncalibrated" | "low" | "medium" | "high";

export interface SubscriptionQuotaLike {
  provider?: string;
  account?: string;
  model?: string;
  window_tokens_used?: number | null;
  tokens_consumed_in_window?: number | null;
  total_tokens?: number | null;
  estimated_window_capacity_tokens?: number | null;
  estimated_quota_used_pct?: number | null;
  calibration_samples?: number | null;
  confidence?: QuotaConfidence | string | null;
}

export interface BillingDisplayInput {
  billing_mode?: string | null;
  cost_usd?: number | null;
  total_tokens?: number | null;
  window_tokens_used?: number | null;
  tokens_consumed_in_window?: number | null;
  estimated_quota_used_pct?: number | null;
  calibration_samples?: number | null;
  confidence?: QuotaConfidence | string | null;
  limit_usd?: number | null;
  limit_tokens?: number | null;
  provider?: string | null;
  account?: string | null;
  model?: string | null;
}

/** Normalize a billing_mode string ('metered' -> 'api', else 'api' | 'subscription' | 'local'). */
export function normalizeBillingMode(raw: string | null | undefined, fallback: BillingMode = "api"): BillingMode {
  if (typeof raw !== "string") return fallback;
  const val = raw.trim().toLowerCase();
  if (!val) return fallback;
  if (val === "metered") return "api";
  if (val === "api" || val === "subscription" || val === "local") return val;
  return fallback;
}

/** Whether a run or job carries any billing-mode or token/cost telemetry worth rendering. */
export function hasBillingTelemetry(input: BillingDisplayInput | null | undefined): boolean {
  if (!input) return false;
  return (
    (typeof input.billing_mode === "string" && input.billing_mode.trim().length > 0)
    || (input.cost_usd != null && Number.isFinite(input.cost_usd))
    || (input.total_tokens != null && Number.isFinite(input.total_tokens))
    || (input.window_tokens_used != null && Number.isFinite(input.window_tokens_used))
    || (input.estimated_quota_used_pct != null && Number.isFinite(input.estimated_quota_used_pct))
  );
}

/** Format a token count concisely (e.g. "850 tok", "18.1k tok", "42.3k tok", "1.2M tok"). */
export function formatTokens(tokens: number | null | undefined): string {
  const n = tokens != null && Number.isFinite(tokens) ? Math.max(0, Math.trunc(tokens)) : 0;
  if (n < 1_000) return `${n} tok`;
  if (n < 999_950) return `${(n / 1_000).toFixed(1)}k tok`;
  if (n < 999_950_000) return `${(n / 1_000_000).toFixed(1)}M tok`;
  return `${(n / 1_000_000_000).toFixed(1)}B tok`;
}

/** Format a nullable USD amount without ever producing "$0.0000". */
export function formatUsd(cost: number | null | undefined): string | null {
  if (cost == null || !Number.isFinite(cost)) return null;
  if (cost === 0) return "$0.00";
  if (Math.abs(cost) < 0.0001) return "<$0.0001";
  if (Math.abs(cost) < 0.01) return `$${cost.toFixed(4)}`;
  return `$${cost.toFixed(2)}`;
}

/** Whether a subscription quota has no estimated percentage yet (uncalibrated & unseeded). */
export function isQuotaCalibrating(quota: Pick<SubscriptionQuotaLike, "estimated_quota_used_pct" | "calibration_samples"> | null | undefined): boolean {
  const pct = quota?.estimated_quota_used_pct;
  return pct == null || !Number.isFinite(pct);
}

/** Format the empirical subscription quota status ("~18% est. quota" or "calibrating"). */
export function formatQuotaStatus(quota: Pick<SubscriptionQuotaLike, "estimated_quota_used_pct" | "calibration_samples"> | null | undefined): string {
  const pct = quota?.estimated_quota_used_pct;
  if (pct != null && Number.isFinite(pct)) {
    return `~${Math.max(0, Math.round(pct))}% est. quota`;
  }
  return "calibrating";
}

/** Clamp a percentage into [0, 100] for progress-bar widths, or null while calibrating. */
export function clampQuotaPct(pct: number | null | undefined): number | null {
  if (pct == null || !Number.isFinite(pct)) return null;
  return Math.max(0, Math.min(100, pct));
}

/** Match a subscription run or subject to the most specific subscription quota bucket. */
export function matchSubscriptionQuota<T extends SubscriptionQuotaLike>(
  entry: Pick<BillingDisplayInput, "provider" | "account" | "model">,
  quotas: readonly T[] | null | undefined,
): T | null {
  if (!quotas || quotas.length === 0) return null;
  const provider = (entry.provider ?? "").trim();
  const account = (entry.account ?? "").trim();
  const model = (entry.model ?? "").trim();
  if (provider || account || model) {
    const exact = quotas.find(
      (q) =>
        (!provider || q.provider === provider)
        && (!account || q.account === account)
        && (!model || q.model === model),
    );
    if (exact) return exact;
    if (provider && model) {
      const pm = quotas.find((q) => q.provider === provider && q.model === model);
      if (pm) return pm;
    }
    if (provider) {
      const p = quotas.find((q) => q.provider === provider);
      if (p) return p;
    }
  }
  if (quotas.length === 1) return quotas[0];
  return null;
}

/** Aggregate fleet-wide subscription quota percentage (highest active estimate) or null when all calibrating. */
export function aggregateSubscriptionQuota(
  quotas: readonly SubscriptionQuotaLike[] | null | undefined,
): { estimated_quota_used_pct: number | null; calibration_samples: number } {
  if (!quotas || quotas.length === 0) {
    return { estimated_quota_used_pct: null, calibration_samples: 0 };
  }
  let bestPct: number | null = null;
  let bestSamples = 0;
  for (const q of quotas) {
    const pct = q.estimated_quota_used_pct;
    const samples = q.calibration_samples != null && Number.isFinite(q.calibration_samples)
      ? Math.max(0, Math.trunc(q.calibration_samples))
      : 0;
    if (pct != null && Number.isFinite(pct)) {
      if (bestPct == null || pct > bestPct) {
        bestPct = pct;
        bestSamples = samples;
      }
    } else if (samples > bestSamples) {
      bestSamples = samples;
    }
  }
  return { estimated_quota_used_pct: bestPct, calibration_samples: bestSamples };
}

/** Render one billing-mode usage string across api, subscription, and local providers.
 *
 * - api          -> "$0.42" (or "$0.42 / $2.00" when limit_usd > 0; never "$0.0000")
 * - subscription -> "42.3k tok · ~18% est. quota" or "42.3k tok · calibrating"
 * - local        -> "local · 18.1k tok"
 */
export function formatBillingUsage(
  input: BillingDisplayInput,
  quota?: SubscriptionQuotaLike | null,
): string {
  const mode = normalizeBillingMode(input.billing_mode);
  const tokens = input.total_tokens ?? input.window_tokens_used ?? input.tokens_consumed_in_window ?? 0;

  if (mode === "api") {
    const usd = formatUsd(input.cost_usd);
    if (usd != null) {
      if (input.limit_usd != null && Number.isFinite(input.limit_usd) && input.limit_usd > 0) {
        const lim = formatUsd(input.limit_usd);
        if (lim != null) return `${usd} / ${lim}`;
      }
      return usd;
    }
    return formatTokens(tokens);
  }

  if (mode === "subscription") {
    const pct = input.estimated_quota_used_pct ?? quota?.estimated_quota_used_pct ?? null;
    const samples = input.calibration_samples ?? quota?.calibration_samples ?? 0;
    return `${formatTokens(tokens)} · ${formatQuotaStatus({ estimated_quota_used_pct: pct, calibration_samples: samples })}`;
  }

  return `local · ${formatTokens(tokens)}`;
}

/** Format one subscription quota bucket ("42.3k tok · ~18% est. quota" or "42.3k tok · calibrating"). */
export function formatSubscriptionQuota(q: SubscriptionQuotaLike): string {
  const tokens = q.window_tokens_used ?? q.tokens_consumed_in_window ?? q.total_tokens ?? 0;
  return `${formatTokens(tokens)} · ${formatQuotaStatus(q)}`;
}

/** Deterministic, null-safe comparator for job/workstream usage rows.
 *
 * API rows with finite cost_usd sort first by cost descending, followed by
 * null-cost (subscription/local) rows sorted by total_tokens descending,
 * tie-breaking by id ascending.
 */
export function compareSubjectUsage<
  T extends { id: string; billing_mode?: string | null; cost_usd?: number | null; total_tokens?: number | null },
>(
  a: T,
  b: T,
): number {
  const aMode = a.billing_mode != null ? normalizeBillingMode(a.billing_mode) : "api";
  const bMode = b.billing_mode != null ? normalizeBillingMode(b.billing_mode) : "api";
  const aCost = aMode === "api" && a.cost_usd != null && Number.isFinite(a.cost_usd) ? a.cost_usd : null;
  const bCost = bMode === "api" && b.cost_usd != null && Number.isFinite(b.cost_usd) ? b.cost_usd : null;
  if (aCost != null && bCost == null) return -1;
  if (aCost == null && bCost != null) return 1;
  if (aCost != null && bCost != null && aCost !== bCost) return bCost - aCost;
  const aTok = a.total_tokens != null && Number.isFinite(a.total_tokens) ? a.total_tokens : 0;
  const bTok = b.total_tokens != null && Number.isFinite(b.total_tokens) ? b.total_tokens : 0;
  if (aTok !== bTok) return bTok - aTok;
  return a.id.localeCompare(b.id);
}
