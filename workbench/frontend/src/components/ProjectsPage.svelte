<script lang="ts">
  import { api, ApiError, projectApi } from "../lib/api";
  import { projectHref } from "../lib/router";
  import type { ProjectSummary, SyncStatus } from "../lib/types";
  import TopBar from "./TopBar.svelte";

  export interface ProjectsClient {
    projects(): Promise<{ projects: ProjectSummary[] }>;
    retrySync(slug: string): Promise<SyncStatus>;
  }

  const defaultClient: ProjectsClient = {
    projects: () => api.projects(),
    retrySync: (slug: string) => projectApi(slug).retrySync(),
  };

  let { client = defaultClient }: { client?: ProjectsClient } = $props();

  let projects: ProjectSummary[] | null = $state(null);
  let loadError = $state("");
  let retrying: string | null = $state(null);
  let rowStatus: Record<string, string> = $state({});
  let rowError: Record<string, string> = $state({});

  const totalRuns = $derived((projects ?? ([] as ProjectSummary[])).reduce((sum, p) => sum + (p.active_runs ?? 0), 0));

  async function load() {
    try {
      projects = (await client.projects()).projects;
      loadError = "";
    } catch {
      loadError = "The control plane did not answer. Reload to try again.";
    }
  }
  load();

  async function retrySync(p: ProjectSummary) {
    retrying = p.slug;
    rowError = { ...rowError, [p.slug]: "" };
    rowStatus = { ...rowStatus, [p.slug]: "" };
    try {
      const sync = await client.retrySync(p.slug);
      projects = (projects ?? []).map((x) => (x.slug === p.slug ? { ...x, sync } : x));
      rowStatus = { ...rowStatus, [p.slug]: sync.state === "synced" ? "Synced" : `Sync ${sync.state}` };
    } catch (err) {
      rowError = {
        ...rowError,
        [p.slug]: err instanceof ApiError ? err.message : "Could not trigger sync retry.",
      };
    } finally {
      retrying = null;
    }
  }
</script>

<svelte:head><title>Projects · Plan workbench</title></svelte:head>

<div class="page">
  <TopBar crumbs={[{ label: "Projects" }]} />

  <div class="strip">
    {#if projects}
      <p>
        <b>{projects.length} {projects.length === 1 ? "project" : "projects"}</b>
        · {totalRuns} active Hatchet {totalRuns === 1 ? "run" : "runs"}
        · declarative spec stores
      </p>
    {/if}
  </div>

  <main class="body">
    {#if loadError}
      <p class="load-error" role="alert">{loadError}</p>
    {:else if projects === null}
      <p class="loading">Loading projects…</p>
    {:else if projects.length === 0}
      <div class="empty">
        <h1>No projects configured</h1>
        <p>Configure one or more declarative spec stores in <code>ao-control</code> (<code>--spec-store</code> or <code>workclasses.json</code>) to display plans here.</p>
      </div>
    {:else}
      <ul class="list" aria-label="Projects">
        {#each projects as p (p.slug)}
          <li class="row" data-project={p.slug}>
            <div class="who">
              <a class="name" href={projectHref(p.slug)}>{p.name}</a>
              <p class="ids"><code>{p.slug}</code></p>
              <p class="path" title={p.store_path}>{p.store_path}</p>
            </div>

            <dl class="facts">
              <div><dt>Epics</dt><dd>{p.epics}</dd></div>
              <div><dt>Stories</dt><dd>{p.stories}</dd></div>
              <div>
                <dt>Plan</dt>
                <dd class:bad={!p.valid}>{p.valid ? "Valid" : `${p.errors} ${p.errors === 1 ? "problem" : "problems"}`}</dd>
              </div>
            </dl>

            <ul class="signals">
              {#if (p.active_runs ?? 0) > 0}
                <li class="live"><i class="pulse" aria-hidden="true"></i>{p.active_runs} active Hatchet {p.active_runs === 1 ? "run" : "runs"}</li>
              {:else}
                <li class="muted">No active runs</li>
              {/if}
              {#if p.sync?.state === "failed"}
                <li class="bad-sig" data-sync-state="failed">Sync failed{p.sync.reason?.message ? `: ${p.sync.reason.message}` : ""}</li>
              {:else if p.sync?.state}
                <li class="muted" data-sync-state={p.sync.state}>Sync: {p.sync.state}</li>
              {/if}
              {#if rowStatus[p.slug]}
                <li class="muted" role="status">{rowStatus[p.slug]}</li>
              {/if}
            </ul>

            <div class="actions">
              <button
                type="button"
                class="small"
                data-act="retry-sync"
                disabled={retrying === p.slug}
                onclick={() => retrySync(p)}
              >
                {retrying === p.slug ? "Syncing…" : "Retry sync"}
              </button>
            </div>

            {#if rowError[p.slug]}
              <p class="row-error" role="alert">{rowError[p.slug]}</p>
            {/if}
          </li>
        {/each}
      </ul>
    {/if}
  </main>
</div>

<style>
  .page { height: 100%; display: flex; flex-direction: column; background: var(--paper); }

  .strip { flex: none; min-height: 48px; display: flex; align-items: center; padding: 8px var(--s-gutter); border-bottom: 1px solid var(--line); background: var(--strip); font-size: 12px; color: var(--mute); }
  .strip b { color: var(--ink); font-size: 13px; }

  .body { flex: 1; min-height: 0; overflow: auto; padding: var(--s-section) var(--s-gutter) 48px; }
  .loading, .load-error { color: var(--mute); }
  .load-error { color: var(--alert); }

  .empty { max-width: 52ch; margin: 64px 0 0 20px; }
  .empty h1 { font: italic 400 26px/1.1 var(--font-serif); margin-bottom: 10px; }
  .empty p { color: var(--mute); }

  .list { list-style: none; max-width: 980px; border-top: 1px solid var(--line); }
  .row { display: grid; grid-template-columns: minmax(0, 1fr) auto 210px auto; align-items: center; column-gap: 32px; padding: 16px 4px; border-bottom: 1px solid var(--line); }
  .row:hover { background: rgba(244, 244, 242, 0.6); }

  .who { min-width: 0; }
  .name { font-size: 15px; font-weight: 600; letter-spacing: -0.005em; color: var(--ink); text-decoration: none; }
  .name:hover { text-decoration: underline; text-underline-offset: 3px; text-decoration-color: var(--line); }
  .ids { display: flex; gap: 6px; margin-top: 3px; color: var(--mute); font-size: 11px; }
  code { font: 500 11px var(--font-mono); color: var(--mute); }
  .path { margin-top: 2px; font: 500 10.5px var(--font-mono); color: var(--mute); opacity: 0.8; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

  .facts { display: flex; gap: 24px; }
  .facts dt { font-size: 10px; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase; color: var(--mute); }
  .facts dd { margin-top: 2px; font-size: 15px; font-weight: 700; font-variant-numeric: tabular-nums; }
  .facts dd.bad { color: var(--alert); font-size: 13px; padding-top: 2px; }

  .signals { list-style: none; display: flex; flex-direction: column; gap: 4px; font-size: 12px; }
  .signals .muted { color: var(--mute); }
  .signals .bad-sig { color: var(--alert); font-weight: 600; }
  .live { display: flex; align-items: center; gap: 7px; color: var(--amber-ink); font-weight: 600; }
  .pulse { width: 8px; height: 8px; border-radius: 50%; background: var(--amber); box-shadow: var(--shadow-pulse); }

  .actions { display: flex; gap: 6px; justify-content: flex-end; }
  .small { height: 30px; padding: 0 12px; border: 1px solid var(--line); border-radius: var(--r-button); background: var(--panel); color: var(--ink); font-size: 12.5px; font-weight: 600; white-space: nowrap; }
  .small:hover:not(:disabled) { background: var(--strip); }
  .small:disabled { opacity: 0.5; cursor: default; }
  .row-error { grid-column: 1 / -1; margin-top: 8px; color: var(--alert); font-size: 12.5px; }

  @media (max-width: 900px) {
    .row { grid-template-columns: minmax(0, 1fr) auto; row-gap: 12px; }
    .signals { grid-column: 1; }
    .actions { grid-column: 2; grid-row: 1; }
    .facts { grid-column: 1 / -1; grid-row: 2; }
  }
</style>
