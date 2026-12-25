<script lang="ts">
  import { onDestroy } from "svelte";
  import {
    api,
    ApiError,
    isAuthExpiredError,
    isMfaRequiredError,
    projectApi,
    subscribeGraph,
    type BudgetOverrideBody,
    type EgressUsage,
  } from "../lib/api";
  import { changedStories } from "../lib/home";
  import { GraphModel } from "../lib/model";
  import {
    catalogHref,
    graphHref,
    homeHref,
    operationsHref,
    sessionsHref,
    workersHref,
    type ProjectPage,
  } from "../lib/router";
  import { httpSpecs } from "../lib/spec";
  import { httpSync } from "../lib/sync";
  import { emptyGraph, type GraphNode, type MergedGraph, type ViewState } from "../lib/types";
  import CatalogPage from "./CatalogPage.svelte";
  import ContextCard from "./ContextCard.svelte";
  import GraphPane from "./GraphPane.svelte";
  import HomePage from "./HomePage.svelte";
  import OperationsPage from "./OperationsPage.svelte";
  import SessionsPage from "./SessionsPage.svelte";
  import Shell from "./Shell.svelte";
  import SyncStatus from "./SyncStatus.svelte";
  import TopBar from "./TopBar.svelte";
  import WorkerPane from "./WorkerPane.svelte";
  import WorkersPage from "./WorkersPage.svelte";

  let { slug, page = "home", view = $bindable(), onmissing }: { slug: string; page?: ProjectPage; view: ViewState; onmissing: () => void } = $props();

  let doc: MergedGraph = $state(emptyGraph());
  let egress: EgressUsage | null = $state(null);
  let name = $state("");
  let inspectingRun: string | null = $state(null);
  let loadError: { kind: "auth" | "mfa" | "forbidden" | "server"; message: string } | null = $state(null);

  // svelte-ignore state_referenced_locally
  const sync = httpSync(slug);
  // svelte-ignore state_referenced_locally
  const specs = httpSpecs(slug);
  let unsubscribe: (() => void) | null = null;
  let destroyed = false;
  let loadToken = 0;

  const model = $derived(new GraphModel(doc));
  const inspectedNode = $derived(inspectingRun ? model.node(inspectingRun) : undefined);

  const tabs = $derived([
    { label: "Home", href: homeHref(slug), current: page === "home" },
    { label: "Graph", href: graphHref(slug), current: page === "graph" },
    { label: "Workers", href: workersHref(slug), current: page === "workers" },
    { label: "Sessions", href: sessionsHref(slug), current: page === "sessions" },
    { label: "Catalog", href: catalogHref(slug), current: page === "catalog" },
    { label: "Operations", href: operationsHref(slug), current: page === "operations" },
  ]);

  const title = $derived(name ? `${name} · Plan workbench` : "Plan workbench");

  function formatActionError(err: unknown, actionVerb: string, requiredRole: string, fallback: string): string {
    if (isAuthExpiredError(err)) return "Your session expired. Sign in again to continue.";
    if (isMfaRequiredError(err)) {
      return `MFA step-up authentication is required before ${actionVerb}. Re-authenticate with MFA and try again.`;
    }
    if (err instanceof ApiError && err.status === 403) {
      return `${actionVerb.charAt(0).toUpperCase()}${actionVerb.slice(1)} requires the ${requiredRole} role.`;
    }
    if (err instanceof ApiError && err.status === 409) return err.message;
    if (err instanceof ApiError && err.status >= 500) {
      return err.message ? `Server error (${err.status}): ${err.message}` : `Server error (${err.status}). Please try again.`;
    }
    return err instanceof Error ? err.message : fallback;
  }

  // A story whose state changed is marked briefly.
  const MARK_MS = 4000;
  let seen = new Map<string, string>();
  let marks: Set<string> = $state(new Set());
  function show(next: MergedGraph) {
    const { changed, now } = changedStories(seen, next.nodes);
    seen = now;
    doc = next;
    if (!changed.length) return;
    marks = new Set([...marks, ...changed]);
    setTimeout(() => (marks = new Set([...marks].filter((k) => !changed.includes(k)))), MARK_MS);
  }

  async function approveStory(storyId: string, reason?: string): Promise<string | null> {
    try {
      await api.approveStory(storyId, reason ? { reason } : {});
      return null;
    } catch (err) {
      return formatActionError(err, "approving", "approver", "The approval did not go through.");
    }
  }

  async function rejectStory(storyId: string, reason?: string): Promise<string | null> {
    try {
      await api.rejectStory(storyId, reason ? { reason } : {});
      return null;
    } catch (err) {
      return formatActionError(err, "rejecting", "approver", "The rejection did not go through.");
    }
  }

  async function cancelStory(storyId: string, reason?: string): Promise<string | null> {
    try {
      await api.cancelStory(storyId, reason ? { reason } : {});
      return null;
    } catch (err) {
      return formatActionError(err, "cancelling", "approver", "The cancellation did not go through.");
    }
  }

  async function gateDecide(gateId: string, decision: "approve" | "reject", reason = ""): Promise<string | null> {
    try {
      await api.gateDecision(gateId, { decision, reason });
      return null;
    } catch (err) {
      return formatActionError(err, "resolving a gate", "approver", "The gate decision did not go through.");
    }
  }

  async function refreshEgress() {
    try {
      egress = await projectApi(slug).egressUsage();
    } catch {
      egress = null;
    }
  }

  async function egressOverride(body: BudgetOverrideBody): Promise<string | null> {
    try {
      await projectApi(slug).egressBudgetOverride(body);
      await refreshEgress();
      return null;
    } catch (err) {
      return formatActionError(err, "granting a budget override", "approver", "The budget override did not go through.");
    }
  }

  $effect(() => {
    if (page === "home" || page === "workers") {
      refreshEgress();
    }
  });

  function selectAnywhere(key: string | null) {
    const n = key ? doc.nodes.find((x) => x.plan_key === key) : undefined;
    if (n) view.epic = n.kind === "story" ? (doc.parents.find((p) => p.child === key)?.parent ?? n.change) : null;
    view.selected = key;
  }

  function inspectStoryRun(node: GraphNode) {
    selectAnywhere(node.plan_key);
    inspectingRun = node.plan_key;
  }

  async function start() {
    const token = ++loadToken;
    loadError = null;
    unsubscribe?.();
    unsubscribe = null;
    try {
      const detail = await api.project(slug);
      if (destroyed || token !== loadToken) return;
      name = detail.project.name;
      const g = await projectApi(slug).graph();
      if (destroyed || token !== loadToken) return;
      show(g);
      unsubscribe = subscribeGraph(slug, show);
    } catch (err) {
      if (destroyed || token !== loadToken) return;
      if (isAuthExpiredError(err)) {
        loadError = { kind: "auth", message: "Your session expired. Sign in again to load this project." };
        return;
      }
      if (err instanceof ApiError && err.status === 404) {
        onmissing();
        return;
      }
      if (isMfaRequiredError(err)) {
        loadError = { kind: "mfa", message: "MFA step-up authentication is required to access this project." };
        return;
      }
      if (err instanceof ApiError && err.status === 403) {
        loadError = { kind: "forbidden", message: err.message || "You do not have permission to view this project." };
        return;
      }
      loadError = {
        kind: "server",
        message: err instanceof Error && err.message ? err.message : "The control plane returned an unexpected error.",
      };
    }
  }
  start();
  onDestroy(() => {
    destroyed = true;
    loadToken++;
    unsubscribe?.();
    unsubscribe = null;
  });
</script>

<svelte:head><title>{title}</title></svelte:head>

{#if loadError}
  <div class="home-page">
    <TopBar crumbs={[{ label: "Projects", href: "#/" }, { label: name || slug }]} />
    <main class="load-error" role="alert" data-project-error={loadError.kind}>
      <h1>
        {#if loadError.kind === "auth"}Session expired
        {:else if loadError.kind === "mfa"}MFA verification required
        {:else if loadError.kind === "forbidden"}Access denied
        {:else}Unable to load project{/if}
      </h1>
      <p>{loadError.message}</p>
      <div class="err-actions">
        {#if loadError.kind === "auth"}
          <button type="button" class="primary" onclick={() => location.reload()}>Sign in again</button>
        {:else}
          <button type="button" class="primary" onclick={start}>Retry</button>
        {/if}
        <a class="ghost" href="#/">Back to projects</a>
      </div>
    </main>
  </div>
{:else if page === "home"}
  <div class="home-page">
    <HomePage
      {doc}
      {slug}
      projectName={name}
      {tabs}
      {marks}
      {egress}
      onapprove={approveStory}
      onreject={rejectStory}
      oncancel={cancelStory}
      ongatedecide={gateDecide}
    >
      {#snippet actions()}
        <SyncStatus status={doc.sync} onretry={() => sync.retry()} />
      {/snippet}
    </HomePage>
  </div>
{:else if page === "workers"}
  <div class="home-page">
    <WorkersPage fleet={doc.fleet} {slug} projectName={name} {tabs} {egress} onoverride={egressOverride}>
      {#snippet actions()}
        <SyncStatus status={doc.sync} onretry={() => sync.retry()} />
      {/snippet}
    </WorkersPage>
  </div>
{:else if page === "sessions"}
  <div class="home-page">
    <SessionsPage {slug} projectName={name} {tabs}>
      {#snippet actions()}
        <SyncStatus status={doc.sync} onretry={() => sync.retry()} />
      {/snippet}
    </SessionsPage>
  </div>
{:else if page === "catalog"}
  <div class="home-page">
    <CatalogPage {slug} projectName={name} {tabs}>
      {#snippet actions()}
        <SyncStatus status={doc.sync} onretry={() => sync.retry()} />
      {/snippet}
    </CatalogPage>
  </div>
{:else if page === "operations"}
  <div class="home-page">
    <OperationsPage {slug} projectName={name} {tabs}>
      {#snippet actions()}
        <SyncStatus status={doc.sync} onretry={() => sync.retry()} />
      {/snippet}
    </OperationsPage>
  </div>
{:else}
  <Shell>
    {#snippet graph()}
      <GraphPane
        {doc}
        {view}
        {tabs}
        projectName={name}
        onselect={(k) => (view.selected = k)}
        onopen={(k) => { view.epic = k; view.selected = null; }}
        onback={() => { view.selected = view.epic; view.epic = null; }}
        ontogglecross={(b) => (view.showCross = b)}
      >
        {#snippet actions()}
          <SyncStatus status={doc.sync} onretry={() => sync.retry()} />
        {/snippet}
      </GraphPane>
    {/snippet}
    {#snippet chat()}
      <ContextCard
        {model}
        {view}
        actions={sync}
        {specs}
        oninspect={inspectStoryRun}
        inspecting={inspectingRun}
        onselect={(k) => selectAnywhere(k)}
      />
      {#if inspectedNode}
        <WorkerPane
          node={inspectedNode}
          fleet={doc.fleet}
          actions={sync}
          onclose={() => (inspectingRun = null)}
        />
      {/if}
    {/snippet}
  </Shell>
{/if}

<style>
  .home-page { height: 100%; display: flex; flex-direction: column; min-height: 0; }
  .load-error { flex: 1 1 0; display: flex; flex-direction: column; align-items: flex-start; gap: 12px; padding: 48px var(--s-gutter); max-width: 56ch; }
  .load-error h1 { font-size: 22px; font-weight: 700; }
  .load-error p { color: var(--mute); font-size: 14px; }
  .err-actions { display: flex; gap: 8px; margin-top: 8px; }
  .primary { height: 34px; padding: 0 14px; border-radius: var(--r-button); background: var(--ink); color: #fff; font-size: 13px; font-weight: 700; }
  .ghost { height: 34px; padding: 0 14px; border-radius: var(--r-button); background: #fff; border: 1px solid var(--line); color: var(--ink); font-size: 13px; font-weight: 600; display: inline-flex; align-items: center; text-decoration: none; }
</style>
