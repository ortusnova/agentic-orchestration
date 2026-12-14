import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, describe, expect, it, vi } from "vitest";
import ProjectsPage from "../src/components/ProjectsPage.svelte";
import { ApiError } from "../src/lib/api";
import { formatRoute, parseRoute } from "../src/lib/router";
import type { ProjectSummary, SyncStatus } from "../src/lib/types";
import Harness from "./GraphHarness.svelte";
import { planDoc } from "./fixtures";

let app: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (app) unmount(app);
  app = undefined;
  document.body.innerHTML = "";
});

const settle = async () => { for (let i = 0; i < 5; i++) { await tick(); await Promise.resolve(); } flushSync(); };
const $ = <T extends Element = HTMLElement>(sel: string) => document.querySelector<T>(sel);
const $$ = (sel: string) => [...document.querySelectorAll<HTMLElement>(sel)];
const text = (sel: string) => $(sel)?.textContent?.replace(/\s+/g, " ").trim() ?? "";

function summary(slug: string, extra: Partial<ProjectSummary> = {}): ProjectSummary {
  return {
    slug,
    name: `Project ${slug}`,
    store_path: `/srv/specs/${slug}`,
    valid: true,
    errors: 0,
    epics: 2,
    stories: 5,
    active_runs: 0,
    ...extra,
  };
}

describe("router", () => {
  it("round-trips active routes and drops removed #/new route", () => {
    for (const hash of [
      "#/",
      "#/p/billing",
      "#/p/billing/graph",
      "#/p/billing/workers",
      "#/p/billing/graph?epic=billing&sel=billing%2Ftax&cross=0",
    ]) {
      expect(formatRoute(parseRoute(hash))).toBe(hash);
    }
    expect(parseRoute("")).toEqual({ name: "projects" });
    expect(parseRoute("#/new")).toEqual({ name: "projects" });
    expect(parseRoute("#/nonsense/here")).toEqual({ name: "projects" });
    expect(parseRoute("#/p/billing/graph?epic=billing")).toMatchObject({
      slug: "billing",
      page: "graph",
      view: { epic: "billing", selected: null, showCross: true },
    });
  });

  it("opens a project on its home and keeps the graph one link away", () => {
    expect(parseRoute("#/p/billing")).toMatchObject({ name: "project", page: "home" });
    expect(parseRoute("#/p/billing/graph")).toMatchObject({ name: "project", page: "graph" });
    expect(parseRoute("#/p/billing?epic=billing&sel=billing%2Ftax")).toMatchObject({
      page: "graph",
      view: { epic: "billing", selected: "billing/tax" },
    });
    expect(formatRoute(parseRoute("#/p/billing?epic=billing"))).toBe("#/p/billing/graph?epic=billing");
  });
});

describe("declarative read-only projects page", () => {
  function render(projects: ProjectSummary[], retryImpl?: (slug: string) => Promise<SyncStatus>) {
    const client = {
      projects: vi.fn(async () => ({ projects })),
      retrySync: vi.fn(retryImpl ?? (async () => ({
        state: "synced" as const,
        synced_at: 1700000000,
        failed_at: null,
        reason: null,
        result: null,
        retry_at: null,
        runs: 1,
      }))),
    };
    app = mount(ProjectsPage, { target: document.body, props: { client } });
    return client;
  }

  it("lists declarative projects without Huly keys or create/rename/delete CRUD", async () => {
    render([
      summary("billing", { active_runs: 2 }),
      summary("ops", { valid: false, errors: 3, sync: { state: "failed", synced_at: null, failed_at: 1700000000, reason: { code: "git", message: "fetch timed out" }, result: null, retry_at: null, runs: 1 } }),
    ]);
    await settle();
    expect($$(".row .name").map((a) => a.getAttribute("href"))).toEqual(["#/p/billing", "#/p/ops"]);
    expect(text(".strip")).toContain("2 projects · 2 active Hatchet runs");
    expect(document.body.textContent).not.toContain("New project");
    expect(document.body.textContent).not.toContain("Rename");
    expect(document.body.textContent).not.toContain("Remove");
    expect(document.body.textContent).not.toContain("Huly");
    expect(document.body.textContent).not.toContain("Sortie");

    const [billing, ops] = $$(".row");
    expect(billing.textContent).toContain("2 active Hatchet runs");
    expect(ops.textContent).toContain("3 problems");
    expect(ops.textContent).toContain("Sync failed: fetch timed out");
  });

  it("shows empty guidance when no declarative spec stores are configured", async () => {
    render([]);
    await settle();
    expect(text(".empty h1")).toBe("No projects configured");
    expect($("a[href='#/new']")).toBeNull();
  });

  it("triggers POST /api/projects/{slug}/sync/retry per project and surfaces errors", async () => {
    const client = render([summary("billing"), summary("broken")], async (slug) => {
      if (slug === "broken") throw new ApiError(503, "sync_failed", "upstream unavailable");
      return { state: "synced", synced_at: 1700000010, failed_at: null, reason: null, result: null, retry_at: null, runs: 2 };
    });
    await settle();

    $<HTMLButtonElement>("[data-project='billing'] [data-act='retry-sync']")!.click();
    await settle();
    expect(client.retrySync).toHaveBeenCalledWith("billing");
    expect(text("[data-project='billing'] [role='status']")).toBe("Synced");

    $<HTMLButtonElement>("[data-project='broken'] [data-act='retry-sync']")!.click();
    await settle();
    expect(text("[data-project='broken'] [role='alert']")).toBe("upstream unavailable");
  });
});

describe("graph breadcrumb", () => {
  it("names the project as the current level and links back to projects", () => {
    app = mount(Harness, { target: document.body, props: { initial: planDoc() } });
    flushSync();
    expect($(".crumbs a.up")?.getAttribute("href")).toBe("#/");
    expect($(".crumbs [aria-current=page]")?.tagName).toBe("SPAN");
    expect($(".crumbs button")).toBeNull();
  });
});
