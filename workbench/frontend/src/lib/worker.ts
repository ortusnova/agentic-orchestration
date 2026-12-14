/** Pure Hatchet worker and active run helpers derived from /graph + SSE. */
import type { Fleet, Job, Worker } from "./fleet";
import type { GraphNode } from "./types";

/** The stories Hatchet currently runs, retries, or holds, in plan order. */
export function workersOf(nodes: GraphNode[]): GraphNode[] {
  return nodes.filter((n) => n.kind === "story" && n.runtime);
}

/** A story runtime's status in a few words. */
export function workerStatus(n: GraphNode): string {
  const rt = n.runtime;
  if (!rt) return "";
  if (rt.status === "retrying") return rt.attempt ? `retrying, attempt ${rt.attempt}` : "retrying";
  if (rt.status === "budget_held") return "held: budget used";
  if (rt.held) return rt.holder ? `held by ${rt.holder}` : "held";
  return "running";
}

/** Flatten active Hatchet jobs across all registered workers. */
export function activeJobsOf(fleet: Fleet | null | undefined): { worker: Worker; job: Job }[] {
  if (!fleet?.workers?.length) return [];
  const out: { worker: Worker; job: Job }[] = [];
  for (const w of fleet.workers) {
    for (const j of w.jobs) {
      out.push({ worker: w, job: j });
    }
  }
  return out;
}

/** Find the Hatchet worker currently running a given story node, if any. */
export function workerForStory(fleet: Fleet | null | undefined, node: GraphNode): { worker: Worker; job: Job | null } | null {
  if (!fleet?.workers?.length) return null;
  const id = node.tracker?.identifier ?? node.plan_key;
  for (const w of fleet.workers) {
    const job = w.jobs.find((j) => j.key === node.plan_key || (j.identifier && j.identifier === id));
    if (job) return { worker: w, job };
    if (node.run_state?.worker && w.name === node.run_state.worker) return { worker: w, job: null };
    if (node.runtime?.worker_id && (w.id === node.runtime.worker_id || w.name === node.runtime.worker_id)) {
      return { worker: w, job: null };
    }
  }
  return null;
}
