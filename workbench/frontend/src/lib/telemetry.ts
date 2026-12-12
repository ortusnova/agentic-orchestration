/** Lightweight, deduplicated browser error reporter -> POST /api/v1/telemetry/client-error. */
import { session } from "./identity.svelte";

export interface ClientErrorEvent {
  kind: string;
  message: string;
  source?: string;
  path?: string;
  status?: number;
}

const DEDUP_MS = 30_000;
const recent = new Map<string, number>();
let installed = false;

export function resetTelemetryForTests(): void {
  recent.clear();
}

export function reportClientError(ev: ClientErrorEvent): void {
  if (typeof fetch !== "function" || session.authExpired || !session.identity) return;
  const message = (ev.message || "unknown client error").slice(0, 512);
  const path = (ev.path ?? "").slice(0, 256);
  if (path.includes("/api/v1/telemetry/client-error")) return;
  const kind = (ev.kind || "runtime").slice(0, 64);
  const key = `${kind}|${path}|${message}`;
  const now = Date.now();
  const prev = recent.get(key);
  if (prev !== undefined && now - prev < DEDUP_MS) return;
  recent.set(key, now);
  if (recent.size > 100) {
    for (const [k, ts] of recent) {
      if (now - ts >= DEDUP_MS) recent.delete(k);
    }
  }
  const route = typeof location !== "undefined" ? (location.hash || location.pathname || "").slice(0, 256) : "";
  try {
    void fetch("/api/v1/telemetry/client-error", {
      method: "POST",
      credentials: "same-origin",
      redirect: "manual",
      keepalive: true,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        kind,
        message,
        source: (ev.source ?? "").slice(0, 256),
        path,
        route,
        status: ev.status ?? null,
        count: 1,
      }),
    }).catch(() => {});
  } catch {
    // Telemetry must never throw into application code.
  }
}

export function installClientErrorHandlers(): void {
  if (installed || typeof window === "undefined") return;
  installed = true;
  window.addEventListener("error", (event) => {
    reportClientError({
      kind: "window_error",
      message: event.message || String(event.error ?? "Uncaught error"),
      source: event.filename ? `${event.filename}:${event.lineno}:${event.colno}` : "",
    });
  });
  window.addEventListener("unhandledrejection", (event) => {
    const reason = event.reason;
    const message = reason instanceof Error ? reason.message : String(reason ?? "Unhandled promise rejection");
    reportClientError({
      kind: "unhandled_rejection",
      message,
      source: reason instanceof Error ? (reason.name || "") : "",
    });
  });
}
