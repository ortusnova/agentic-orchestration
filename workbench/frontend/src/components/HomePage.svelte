<script lang="ts">
  import type { Snippet } from "svelte";
  import type { EgressUsage } from "../lib/api";
  import { formatBillingUsage, hasBillingTelemetry, matchSubscriptionQuota, normalizeBillingMode } from "../lib/billing";
  import { duration } from "../lib/fleet";
  import { attributionLabel, type HomeDoc } from "../lib/home";
  import { GraphModel } from "../lib/model";
  import { graphHref, workersHref } from "../lib/router";
  import type { MergedGraph } from "../lib/types";
  import { activeJobsOf, workersOf, workerStatus } from "../lib/worker";
  import HomeNeeds from "./HomeNeeds.svelte";
  import TopBar, { type Tab } from "./TopBar.svelte";

  let {
    doc,
    slug,
    projectName = "",
    tabs = [],
    marks = new Set(),
    egress = null,
    onapprove,
    onreject,
    oncancel,
    ongatedecide,
    actions,
  }: {
    doc: MergedGraph;
    slug: string;
    projectName?: string;
    tabs?: Tab[];
    /** Stories whose state just changed. */
    marks?: Set<string>;
    /** Merged egress metering + ACP gateway status. */
    egress?: EgressUsage | null;
    /** Approve a story via POST /api/v1/stories/{id}/approve; resolves to an error message or null. */
    onapprove: (storyId: string, reason?: string) => Promise<string | null>;
    /** Reject a story via POST /api/v1/stories/{id}/reject; resolves to an error message or null. */
    onreject?: (storyId: string, reason?: string) => Promise<string | null>;
    /** Cancel a story via POST /api/v1/stories/{id}/cancel; resolves to an error message or null. */
    oncancel?: (storyId: string, reason?: string) => Promise<string | null>;
    /** Resolve a runtime HITL gate; resolves to an error message or null. */
    ongatedecide?: (gateId: string, decision: "approve" | "reject", reason?: string) => Promise<string | null>;
    actions?: Snippet;
  } = $props();

  const home: HomeDoc | null = $derived(doc.home && !doc.home.error ? doc.home : null);
  const model = $derived(new GraphModel(doc));
  const stories = $derived(doc.nodes.filter((n) => n.kind === "story"));
  const epics = $derived(model.epics);
  const doneStories = $derived(stories.filter((s) => model.isDone(s)).length);
  const inProgressStories = $derived(stories.filter((s) => model.statusClass(s) === "prog").length);
  const readyStories = $derived(stories.filter((s) => model.isReady(s)).length);

  const fleetWorkers = $derived(doc.fleet?.workers ?? []);
  const activeJobs = $derived(activeJobsOf(doc.fleet));
  const activeRuntimeNodes = $derived(workersOf(doc.nodes));
  const activeRunCount = $derived(activeJobs.length || activeRuntimeNodes.length);
  const hatchetDown = $derived(doc.fleet?.hatchet?.reachable === false);
  const live = $derived(
    hatchetDown
      ? "Hatchet unreachable"
      : `Hatchet · ${activeRunCount} running`,
  );

  const subscriptionQuotas = $derived(
    egress?.subscription_quotas?.length ? egress.subscription_quotas : (doc.fleet?.subscription_quotas ?? []),
  );
  const acpBreakerState = $derived(egress?.acp_breaker?.state ?? null);
  const egressSummary = $derived.by(() => {
    if (!egress) return "Not loaded";
    const parts: string[] = [];
    if (egress.configured) parts.push("egress metered");
    if (egress.acp_gateway_configured) {
      parts.push(acpBreakerState ? `ACP ${acpBreakerState}` : "ACP active");
    }
    return parts.length ? parts.join(" · ") : "standby";
  });

  const deliveries = $derived(home?.deliveries ?? []);
  let showAllDeliveries = $state(false);
  const shownDeliveries = $derived(showAllDeliveries ? deliveries : deliveries.slice(0, 8));

  const storyHref = (key: string) => graphHref(slug, { epic: key.split("/")[0], selected: key });
  const plural = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;
  const formatMergedAt = (iso: string | null, fallbackTs: number) => {
    const d = iso ? new Date(iso) : fallbackTs ? new Date(fallbackTs * 1000) : null;
    if (!d || Number.isNaN(d.getTime())) return "";
    return d.toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
  };
</script>

<TopBar crumbs={[{ label: "Projects", href: "#/" }, { label: projectName || slug }]} {tabs}>
  <span class="live" class:down={hatchetDown} title={doc.fleet?.hatchet?.error ?? live}>
    <span class="pulse" aria-hidden="true"></span><span class="live-text">{live}</span>
  </span>
  {#if actions}{@render actions()}{/if}
</TopBar>

<main class="home" aria-label="Project home">
  {#if doc.home?.error}
    <p class="band alert" role="alert">The home could not be computed: {doc.home.error}</p>
  {/if}
  {#if home && !home.plan.valid}
    <p class="band alert" role="status" data-notice="invalid">
      The plan has {plural(home.plan.errors, "problem", "problems")}; this page shows the last valid plan. <a href={graphHref(slug)}>See them in the graph</a>.
    </p>
  {/if}
  {#if hatchetDown}
    <p class="band warn" role="status" data-notice="hatchet">
      Hatchet is unreachable{doc.fleet?.hatchet?.error ? `: ${doc.fleet.hatchet.error}` : ""}. Plan specs and CNPG state remain available.
    </p>
  {/if}
  {#if home?.goals_drift?.has_drift}
    <p class="band warn" role="status" data-notice="goals-drift">
      Goals drift in <code>{home.goals_drift.path ?? "goals.yaml"}</code>:
      {#if home.goals_drift.error}{home.goals_drift.error}{:else}
        {[
          home.goals_drift.missing_linked_changes.length ? `${home.goals_drift.missing_linked_changes.length} missing linked` : "",
          home.goals_drift.done_goal_active_changes.length ? `${home.goals_drift.done_goal_active_changes.length} done goal active` : "",
          home.goals_drift.unlinked_changes.length ? `${home.goals_drift.unlinked_changes.length} unlinked active` : "",
        ].filter(Boolean).join(" · ")}
      {/if}
    </p>
  {/if}

  {#if !home}
    <div class="empty"><b>Nothing to show yet</b>The home appears once the declarative spec store validates. Open the graph to inspect the plan.</div>
  {:else}
    <section class="overview" data-overview aria-label="Project overview">
      <div class="ov-head">
        <h1>{projectName || slug}</h1>
        <p class="ov-sub">
          {plural(epics.length, "epic", "epics")} · {doneStories} / {plural(stories.length, "story", "stories")} delivered · {readyStories} ready · {inProgressStories} in progress
        </p>
      </div>
      <div class="cards">
        <a class="stat-card" href={workersHref(slug)} data-stat="hatchet">
          <span class="stat-label">Hatchet workers &amp; runs</span>
          <b class="stat-val">{activeRunCount} running · {fleetWorkers.length} {fleetWorkers.length === 1 ? "worker" : "workers"}</b>
          <span class="stat-meta">{hatchetDown ? "Orchestrator unreachable" : "View worker capabilities & packs"}</span>
        </a>
        <a class="stat-card" href={workersHref(slug)} data-stat="egress">
          <span class="stat-label">Egress &amp; ACP gateway</span>
          <b class="stat-val">{egressSummary}</b>
          <span class="stat-meta">
            {#if egress?.warnings?.length}
              {egress.warnings[0]}
            {:else if subscriptionQuotas.length}
              {plural(subscriptionQuotas.length, "subscription quota bucket", "subscription quota buckets")}
            {:else}
              LLM metering &amp; quota guard
            {/if}
          </span>
        </a>
        <a class="stat-card" href={graphHref(slug)} data-stat="plan">
          <span class="stat-label">Declarative spec store</span>
          <b class="stat-val">{home.plan.valid ? "Valid" : `${home.plan.errors} errors`}</b>
          <span class="stat-meta">Open dependency graph</span>
        </a>
      </div>
    </section>

    <section class="runs" data-active-runs aria-labelledby="runs-h">
      <div class="runs-head">
        <h2 id="runs-h">Active Hatchet runs<span>{plural(activeRunCount, "active run", "active runs")}</span></h2>
        <a class="all-link" href={workersHref(slug)}>All workers &amp; spend</a>
      </div>
      {#if activeJobs.length}
        <ul class="run-list">
          {#each activeJobs as { worker, job } (`${worker.name}:${job.workflow_run_id ?? job.identifier ?? job.key}`)}
            <li class="run-row" data-active-run={job.identifier ?? job.key ?? job.workflow_run_id}>
              <div class="run-main">
                {#if job.key}
                  <a class="run-story" href={storyHref(job.key)}>{job.label ?? job.key}</a>
                {:else}
                  <span class="run-story">{job.label ?? job.identifier ?? "run"}</span>
                {/if}
                <span class="run-phase">{job.phase_text}{#if job.step} · <code>{job.step}</code>{/if}</span>
              </div>
              <div class="run-meta">
                <span class="pill">{worker.name}</span>
                {#each worker.packs ?? [] as pack (pack)}
                  <span class="pill soft">{pack}</span>
                {/each}
                {#if hasBillingTelemetry(job)}
                  <span class="pill" data-run-billing={normalizeBillingMode(job.billing_mode)}>
                    {formatBillingUsage(job, matchSubscriptionQuota(job, subscriptionQuotas))}
                  </span>
                {/if}
                <span class="when">{duration(job.elapsed)}</span>
              </div>
            </li>
          {/each}
        </ul>
      {:else if activeRuntimeNodes.length}
        <ul class="run-list">
          {#each activeRuntimeNodes as n (n.plan_key)}
            <li class="run-row" data-active-run={n.plan_key}>
              <div class="run-main">
                <a class="run-story" href={storyHref(n.plan_key)}>{n.plan_key}</a>
                <span class="run-phase">{workerStatus(n)}{#if n.runtime?.stage} · {n.runtime.stage}{/if}</span>
              </div>
              <div class="run-meta">
                {#if n.runtime?.worker_id}<span class="pill">{n.runtime.worker_id}</span>{/if}
                {#if n.runtime?.last_message}<span class="when">{n.runtime.last_message}</span>{/if}
              </div>
            </li>
          {/each}
        </ul>
      {:else}
        <p class="cap">No Hatchet runs are active right now.</p>
      {/if}
    </section>

    <HomeNeeds
      items={home.not_ready}
      attentionInbox={home.attention_inbox ?? null}
      goalsDrift={home.goals_drift ?? null}
      {slug}
      {marks}
      {onapprove}
      {onreject}
      {oncancel}
      {ongatedecide}
    />

    {#if deliveries.length}
      <section class="deliveries" data-deliveries aria-labelledby="deliv-h">
        <h2 id="deliv-h">Recent deliveries<span>{plural(deliveries.length, "merged PR", "merged PRs")} recorded in CNPG</span></h2>
        <ul class="deliv-list">
          {#each shownDeliveries as d (`${d.plan_key}:${d.pr_ref}:${d.id ?? 0}`)}
            <li class="deliv-row" class:moved={marks.has(d.plan_key)} data-delivery={d.plan_key} data-delivery-attribution={d.attribution}>
              <div class="deliv-main">
                <a class="deliv-story" href={storyHref(d.plan_key)} title="{d.plan_key}: {d.story_title}">{d.plan_key}</a>
                {#if d.story_title && d.story_title !== d.plan_key}
                  <span class="deliv-title">{d.story_title}</span>
                {/if}
              </div>
              <div class="deliv-attr">
                {#if d.pr_url}
                  <a class="deliv-pr" data-delivery-pr={d.pr_ref} href={d.pr_url} target="_blank" rel="noreferrer" title={d.pr_title || d.pr_ref}>{d.pr_ref}</a>
                {:else}
                  <span class="deliv-pr" data-delivery-pr={d.pr_ref}>{d.pr_ref}</span>
                {/if}
                {#if d.merge_commit_sha}
                  {#if d.commit_url}
                    <a class="deliv-commit" data-delivery-commit={d.merge_commit_sha} href={d.commit_url} target="_blank" rel="noreferrer" title={d.merge_commit_sha}>{d.commit_short ?? d.merge_commit_sha.slice(0, 7)}</a>
                  {:else}
                    <code class="deliv-commit" data-delivery-commit={d.merge_commit_sha} title={d.merge_commit_sha}>{d.commit_short ?? d.merge_commit_sha.slice(0, 7)}</code>
                  {/if}
                {/if}
                <span class="deliv-pill attr">{attributionLabel(d.attribution)}</span>
                <span class="deliv-pill">{d.source} · {d.forge_kind}</span>
                {#if d.head_branch}<code class="deliv-branch">{d.head_branch}</code>{/if}
                {#if formatMergedAt(d.merged_at, d.recorded_at)}<span class="deliv-when">{formatMergedAt(d.merged_at, d.recorded_at)}</span>{/if}
              </div>
            </li>
          {/each}
        </ul>
        {#if deliveries.length > 8}
          <button type="button" class="deliv-more" onclick={() => (showAllDeliveries = !showAllDeliveries)}>
            {showAllDeliveries ? "Show the newest 8" : `Show all ${deliveries.length} deliveries`}
          </button>
        {/if}
      </section>
    {/if}
  {/if}
</main>

<style>
  .home { --home-x: 40px; flex: 1; min-height: 0; overflow-y: auto; scrollbar-color: #b9bab3 var(--hair); padding-bottom: 32px; }
  .live { display: flex; align-items: center; gap: 8px; font-size: 12px; color: #d1d1d6; white-space: nowrap; }
  .live.down { color: var(--ink-mute); }
  .pulse { width: 8px; height: 8px; border-radius: 50%; background: var(--amber); box-shadow: var(--shadow-pulse); }
  .live.down .pulse { background: var(--ink-mute); box-shadow: none; }
  @container (max-width: 600px) { .live-text { display: none; } }

  .band { padding: 9px var(--home-x); border-bottom: 1px solid var(--line); background: var(--panel); font-size: 12.5px; color: var(--ink); }
  .band.alert { border-color: #e9b8b3; background: #fbeceb; color: #8f241d; }
  .band.warn { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .band a { color: inherit; font-weight: 600; }
  code { font: 500 11.5px var(--font-mono); }
  .empty { margin: 80px var(--home-x); max-width: 44ch; color: var(--mute); }
  .empty b { display: block; margin-bottom: 4px; font: italic 400 20px var(--font-serif); color: var(--ink); }

  .overview { padding: 22px var(--home-x) 20px; background: var(--strip); border-bottom: 1px solid var(--line); }
  .ov-head { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: 6px 16px; margin-bottom: 14px; }
  h1 { font-size: 24px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.15; }
  .ov-sub { font-size: 13px; color: var(--mute); }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
  .stat-card { display: flex; flex-direction: column; gap: 3px; padding: 12px 14px; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); color: var(--ink); text-decoration: none; }
  .stat-card:hover { border-color: var(--ink); }
  .stat-label { font-size: 11px; font-weight: 700; letter-spacing: 0.05em; text-transform: uppercase; color: var(--mute); }
  .stat-val { font-size: 15px; font-weight: 700; }
  .stat-meta { font-size: 12px; color: var(--mute); }

  .runs { padding: 20px var(--home-x) 0; }
  .runs-head { display: flex; align-items: baseline; justify-content: space-between; gap: 12px; margin-bottom: 8px; }
  .all-link { font-size: 12px; font-weight: 600; color: var(--mute); text-decoration: underline; text-underline-offset: 3px; }
  .all-link:hover { color: var(--ink); }
  .run-list { list-style: none; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); padding: 4px 14px; }
  .run-row { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 6px 16px; padding: 8px 0; border-bottom: 1px solid var(--hair); }
  .run-row:last-child { border-bottom: 0; }
  .run-main { display: flex; flex-wrap: wrap; align-items: baseline; gap: 4px 10px; }
  .run-story { font: 600 12.5px var(--font-mono); color: var(--ink); text-decoration: none; }
  .run-story:hover { text-decoration: underline; text-underline-offset: 3px; }
  .run-phase { font-size: 12.5px; color: var(--mute); }
  .run-meta { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; font-size: 11.5px; color: var(--mute); }
  .pill { padding: 0 7px; border: 1px solid var(--line); border-radius: var(--r-pill); background: var(--strip); font: 600 11px var(--font-mono); color: var(--ink); }
  .pill.soft { color: var(--mute); font-weight: 500; }
  .when { font-size: 11.5px; color: var(--mute); font-variant-numeric: tabular-nums; }
  .cap { font-size: 12.5px; color: var(--mute); }

  .home :global(.needs) { padding: 22px var(--home-x) 0; }

  h2 { font-size: 15px; font-weight: 700; margin-bottom: 8px; }
  h2 span { margin-left: 8px; font-size: 12px; font-weight: 600; color: var(--mute); }

  .deliveries { padding: 22px var(--home-x) 0; }
  .deliv-list { list-style: none; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); padding: 4px 14px; }
  .deliv-row { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: 6px 16px; padding: 8px 0; border-bottom: 1px solid var(--hair); }
  .deliv-row:last-child { border-bottom: 0; }
  .deliv-row.moved { animation: moved 1.4s ease-out 3; border-radius: 4px; }
  @keyframes moved { from { box-shadow: 0 0 0 0 rgba(201, 138, 26, 0.55); } to { box-shadow: 0 0 0 8px rgba(201, 138, 26, 0); } }
  .deliv-main { display: flex; flex-wrap: wrap; align-items: baseline; gap: 4px 8px; min-width: 0; }
  .deliv-story { font: 600 12.5px var(--font-mono); color: var(--ink); text-decoration: none; }
  .deliv-story:hover { text-decoration: underline; text-underline-offset: 3px; }
  .deliv-title { font-size: 12.5px; color: var(--mute); }
  .deliv-attr { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; font-size: 11.5px; color: var(--mute); }
  .deliv-pr { font: 600 11.5px var(--font-mono); color: var(--done); text-decoration: none; }
  a.deliv-pr:hover { text-decoration: underline; text-underline-offset: 2px; }
  .deliv-commit { font: 500 11px var(--font-mono); padding: 0 5px; border: 1px solid var(--hair); border-radius: var(--r-tag); background: var(--strip); color: var(--ink); text-decoration: none; }
  a.deliv-commit:hover { border-color: var(--line); }
  .deliv-pill { padding: 0 6px; border: 1px solid var(--line); border-radius: var(--r-pill); background: var(--strip); font-size: 10.5px; font-weight: 600; color: var(--mute); }
  .deliv-pill.attr { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .deliv-branch { font: 500 10.5px var(--font-mono); color: var(--mute); }
  .deliv-when { font-size: 11px; color: var(--mute); }
  .deliv-more { margin-top: 6px; font-size: 12px; font-weight: 600; color: var(--mute); text-decoration: underline; text-underline-offset: 3px; }
  .deliv-more:hover { color: var(--ink); }

  @media (max-width: 760px) {
    .home { --home-x: 16px; }
    h1 { font-size: 20px; }
  }
</style>
