/** Sync retry and RBAC story decision actions backed by ao-control. */
import { api, projectApi } from "./api";
import type { Delivery, SyncStatus } from "./types";

/** RBAC-gated story approval decisions; the backend enforces the approver role. */
export interface StoryActions {
  approve(storyId: string, reason?: string): Promise<unknown>;
  reject(storyId: string, reason?: string): Promise<unknown>;
  cancel(storyId: string, reason?: string): Promise<unknown>;
}

export interface SyncClient extends StoryActions {
  retry(): Promise<SyncStatus>;
}

/** Sync retry and RBAC story actions for one project. */
export function httpSync(slug: string): SyncClient {
  const p = projectApi(slug);
  return {
    retry: () => p.retrySync(),
    approve: (storyId, reason) => api.approveStory(storyId, reason ? { reason } : {}),
    reject: (storyId, reason) => api.rejectStory(storyId, reason ? { reason } : {}),
    cancel: (storyId, reason) => api.cancelStory(storyId, reason ? { reason } : {}),
  };
}

const STATUS_LABELS: Record<string, string> = {
  needs_spec: "Needs a spec",
  draft: "Draft",
  held: "Held",
  ready: "Ready",
  released: "Released",
  frozen: "Started",
  needs_rereview: "Re-review",
  building: "Building",
  in_review: "In review",
  click_proofs: "Waiting for click-proofs",
  merging: "Merging",
  delivered: "Delivered",
  delivery_unconfirmed: "Not confirmed",
  cancelled: "Cancelled",
  retired: "Retired",
  needs_revision: "Needs revision",
};

/** The short label of a plan status. */
export function planStatusLabel(s: string | null | undefined): string {
  return s ? (STATUS_LABELS[s] ?? s) : "";
}

/** Why a story needs re-review, in a sentence. */
export function rereviewText(r: { reason: string; ref: string } | null | undefined): string {
  if (!r) return "";
  if (r.reason === "blocker_canceled") return `Its blocker ${r.ref} was cancelled. Approve it again if it still makes sense, or cancel it.`;
  if (r.reason === "unverified_no_change") return `The agent said the work was already done, but its evidence could not be confirmed (${r.ref || "no citation"}). Reject or cancel it.`;
  return r.ref ? `${r.reason}: ${r.ref}` : r.reason;
}

/** Why a story's pull requests do not confirm its delivery, in a sentence. */
export function deliveryText(d: Delivery | null | undefined): string {
  if (!d || d.state === "delivered") return "";
  const open = d.pulls.filter((p) => p.state !== "merged");
  return "Delivery not confirmed: " + open.map((p) => `${p.ref}: ${p.reason ?? p.state}`).join("; ") + ".";
}

/** The plan key an error points at, when the graph holds it. */
export function errorTarget(e: { change: string | null; deliverable: string | null; members: string[] }, has: (key: string) => boolean): string | null {
  const candidates = [
    e.change && e.deliverable ? `${e.change}/${e.deliverable}` : null,
    ...e.members,
    e.change,
  ].filter((k): k is string => !!k);
  return candidates.find(has) ?? null;
}
