import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, describe, expect, it } from "vitest";
import ChatHarness from "./ChatHarness.svelte";
import { graph, node } from "./fixtures";
import { GraphModel } from "../src/lib/model";
import { session as identity } from "../src/lib/identity.svelte";
import type { SessionClient } from "../src/lib/session";
import type { StoryActions } from "../src/lib/sync";
import type { MergedGraph } from "../src/lib/types";

const C = "repo-declared-egress";
const OLD = `${C}/kit-credential-egress`;
const NEW = `${C}/kit-credential-egress-rework`;

function signed(): MergedGraph {
  return graph([
    node(C, { approval: "draft" }),
    node(OLD, { approval: "draft", plan_status: "retired", state: "retired", state_reason: `replaced by ${NEW}`, lineage: [OLD, NEW], decide: [] }),
    node(NEW, { approval: "draft", plan_status: "draft", state: "draft", lineage: [OLD, NEW],
      decide: [{ action: "approve", command: `planlib decide approve ${NEW} --by <you>` },
               { action: "cancel", command: `planlib decide cancel ${NEW} --by <you> --reason "..."` }] }),
  ], []);
}

class FakeActions implements StoryActions {
  async retry() { return {}; }
  async approve() { return {}; }
  async pullBack() { return {}; }
  async cancel() { return {}; }
  async supersede() { return {}; }
  async answer() { return {}; }
  async sessions() { return {}; }
}

const noSession: SessionClient = {
  status: async () => ({ active: false }), start: async () => ({ active: true }), stop: async () => ({ active: false }),
  command: async () => ({}), subscribe: () => () => {},
  config: async () => ({ options: [], ready: true }), setConfig: async () => ({ options: [], ready: true }),
};

let app: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (app) unmount(app);
  app = undefined;
  document.body.innerHTML = "";
  identity.identity = null;
});
async function settle() { for (let i = 0; i < 6; i++) { await tick(); await Promise.resolve(); } flushSync(); }
const $ = <T extends Element = HTMLElement>(s: string) => document.querySelector<T>(s);

function select(key: string) {
  identity.identity = { name: "Ann", email: "", roles: ["planner", "approver"], id: "a" };
  const h = mount(ChatHarness, { target: document.body, props: { initial: signed(), session: noSession, actions: new FakeActions() } }) as
    ReturnType<typeof mount> & { select: (k: string | null) => void };
  app = h;
  h.select(key);
}

describe("a store with signed decisions", () => {
  it("shows the planlib decide commands and no workbench approval", async () => {
    select(NEW);
    await settle();
    expect($("[data-decide-action='approve']")!.textContent).toBe(`planlib decide approve ${NEW} --by <you>`);
    expect($("[data-act='approve']")).toBeNull();
    expect($("[data-act='cancel']")).toBeNull();
    expect($("[data-why='lineage']")!.textContent).toContain(OLD);
  });

  it("reads a retired story as cancelled, outside its epic's count", () => {
    const m = new GraphModel(signed());
    expect(m.statusLabel(m.node(OLD)!)).toBe("Retired");
    expect(m.isCancelled(m.node(OLD))).toBe(true);
    expect(m.progress(m.node(C)!)).toEqual({ done: 0, total: 1 });
  });
});
