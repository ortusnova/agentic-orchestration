<script lang="ts">
  import { onDestroy } from "svelte";
  import { api, ApiError, projectApi, subscribeGraph, type BudgetOverrideBody, type EgressUsage } from "../lib/api";
  import { changedStories } from "../lib/home";
  import { GraphModel } from "../lib/model";
  import { graphHref, homeHref, sessionsHref, workersHref, type ProjectPage } from "../lib/router";
  import { httpSpecs } from "../lib/spec";
  import { httpSync } from "../lib/sync";
  import { emptyGraph, type GraphNode, type MergedGraph, type ViewState } from "../lib/types";
  import ContextCard from "./ContextCard.svelte";
  import GraphPane from "./GraphPane.svelte";
  import HomePage from "./HomePage.svelte";
  import SessionsPage from "./SessionsPage.svelte";
  import Shell from "./Shell.svelte";
  import SyncStatus from "./SyncStatus.svelte";
  import WorkerPane from "./WorkerPane.svelte";
  import WorkersPage from "./WorkersPage.svelte";

  let { slug, page = "home", view = $bindable(), onmissing }: { slug: string; page?: ProjectPage; view: ViewState; onmissing: () => void } = $props();

  let doc: MergedGraph = $state(emptyGraph());
  let egress: EgressUsage | null = $state(null);
  let name = $state("");
  let inspectingRun: string | null = $state(null);

  // svelte-ignore state_referenced_locally
  const sync = httpSync(slug);
  // svelte-ignore state_referenced_locally
  const specs = httpSpecs(slug);
  let unsubscribe: (() => void) | null = null;

  const model = $derived(new GraphModel(doc));
  const inspectedNode = $derived(inspectingRun ? model.node(inspectingRun) : undefined);

  const tabs = $derived([
    { label: "Home", href: homeHref(slug), current: page === "home" },
    { label: "Graph", href: graphHref(slug), current: page === "graph" },
    { label: "Workers", href: workersHref(slug), current: page === "workers" },
    { label: "Sessions", href: sessionsHref(slug), current: page === "sessions" },
  ]);

  const title = $derived(name ? `${name} · Plan workbench` : "Plan workbench");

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
      if (err instanceof ApiError && err.status === 403) return "Approving requires the approver role.";
      return err instanceof Error ? err.message : "The approval did not go through.";
    }
  }

  async function rejectStory(storyId: string, reason?: string): Promise<string | null> {
    try {
      await api.rejectStory(storyId, reason ? { reason } : {});
      return null;
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) return "Rejecting requires the approver role.";
      return err instanceof Error ? err.message : "The rejection did not go through.";
    }
  }

  async function cancelStory(storyId: string, reason?: string): Promise<string | null> {
    try {
      await api.cancelStory(storyId, reason ? { reason } : {});
      return null;
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) return "Cancelling requires the approver role.";
      return err instanceof Error ? err.message : "The cancellation did not go through.";
    }
  }

  async function gateDecide(gateId: string, decision: "approve" | "reject", reason = ""): Promise<string | null> {
    try {
      await api.gateDecision(gateId, { decision, reason });
      return null;
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) return "Resolving a gate requires the approver role.";
      if (err instanceof ApiError && err.status === 409) return err.message;
      return err instanceof Error ? err.message : "The gate decision did not go through.";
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
      if (err instanceof ApiError && err.status === 403) return "Granting a budget override requires the approver role.";
      return err instanceof Error ? err.message : "The budget override did not go through.";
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
    try {
      const detail = await api.project(slug);
      name = detail.project.name;
      show(await projectApi(slug).graph());
      unsubscribe = subscribeGraph(slug, show);
    } catch {
      onmissing();
    }
  }
  start();
  onDestroy(() => unsubscribe?.());
</script>

<svelte:head><title>{title}</title></svelte:head>

{#if page === "home"}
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
</style>
