<script lang="ts">
  import type { Snippet } from "svelte";
  import {
    api,
    isAuthExpiredError,
    type CatalogProject,
    type CatalogRepository,
    type CatalogWorkClass,
    type MeteringQuotaWindow,
    type MeteringUsageAggregate,
    type MeteringUsageRecord,
    type WorkstreamFlow,
  } from "../lib/api";
  import { session } from "../lib/identity.svelte";
  import TopBar, { type Tab } from "./TopBar.svelte";

  /** Tenant-scoped WorkstreamFlows, WorkClasses, Catalog (projects & repos), and Metering (usage & quotas). */
  let {
    slug,
    projectName = "",
    tabs = [],
    actions,
  }: {
    slug: string;
    projectName?: string;
    tabs?: Tab[];
    actions?: Snippet;
  } = $props();

  let flows: WorkstreamFlow[] = $state([]);
  let workclasses: CatalogWorkClass[] = $state([]);
  let catalogProjects: CatalogProject[] = $state([]);
  let catalogRepos: CatalogRepository[] = $state([]);
  let usageRecords: MeteringUsageRecord[] = $state([]);
  let usageAggregate: MeteringUsageAggregate | null = $state(null);
  let quotas: MeteringQuotaWindow[] = $state([]);
  let loading = $state(true);
  let error = $state("");

  let reqSeq = 0;
  let lastTenant = "";

  const fmtUsd = (n: number | undefined | null) =>
    typeof n === "number" && Number.isFinite(n) ? `$${n.toFixed(2)}` : "$0.00";
  const fmtTokens = (n: number | undefined | null) =>
    typeof n === "number" && Number.isFinite(n) ? n.toLocaleString() : "0";

  function summarizeConfig(raw: string | undefined): string {
    const trimmed = (raw ?? "").trim();
    if (!trimmed) return "";
    try {
      const parsed = JSON.parse(trimmed) as Record<string, unknown>;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        const entries = Object.entries(parsed);
        if (!entries.length) return "";
        return entries
          .slice(0, 4)
          .map(([k, v]) => `${k}: ${typeof v === "string" || typeof v === "number" || typeof v === "boolean" ? String(v) : JSON.stringify(v)}`)
          .join(" · ");
      }
    } catch {
      // Fall back to raw snippet if config_json is non-JSON text.
    }
    return trimmed.slice(0, 120);
  }

  function clearState() {
    flows = [];
    workclasses = [];
    catalogProjects = [];
    catalogRepos = [];
    usageRecords = [];
    usageAggregate = null;
    quotas = [];
  }

  async function refresh() {
    const seq = ++reqSeq;
    const tenant = session.activeTenant;
    if (tenant !== lastTenant) {
      lastTenant = tenant;
      clearState();
    }
    loading = true;
    error = "";

    const [flowRes, wcRes, projRes, repoRes, usageRes, quotaRes] = await Promise.allSettled([
      api.flows(),
      api.catalogWorkclasses(),
      api.catalogProjects(),
      api.catalogRepositories(),
      api.meteringUsage({ limit: 25 }),
      api.meteringQuotas(),
    ]);

    if (seq !== reqSeq) return;

    const failures: string[] = [];
    const recordFailure = (label: string, reason: unknown) => {
      if (isAuthExpiredError(reason)) {
        failures.push("Your session expired. Sign in again to reload catalog data.");
      } else {
        const msg = reason instanceof Error ? reason.message : "request failed";
        failures.push(`${label}: ${msg}`);
      }
    };

    if (flowRes.status === "fulfilled") flows = flowRes.value.flows ?? [];
    else { flows = []; recordFailure("Flows", flowRes.reason); }

    if (wcRes.status === "fulfilled") workclasses = wcRes.value.workclasses ?? [];
    else { workclasses = []; recordFailure("WorkClasses", wcRes.reason); }

    if (projRes.status === "fulfilled") catalogProjects = projRes.value.projects ?? [];
    else { catalogProjects = []; recordFailure("Projects", projRes.reason); }

    if (repoRes.status === "fulfilled") catalogRepos = repoRes.value.repositories ?? [];
    else { catalogRepos = []; recordFailure("Repositories", repoRes.reason); }

    if (usageRes.status === "fulfilled") {
      usageRecords = usageRes.value.records ?? [];
      usageAggregate = usageRes.value.aggregate ?? null;
    } else {
      usageRecords = [];
      usageAggregate = null;
      recordFailure("Metering usage", usageRes.reason);
    }

    if (quotaRes.status === "fulfilled") quotas = quotaRes.value.quotas ?? [];
    else { quotas = []; recordFailure("Quotas", quotaRes.reason); }

    error = [...new Set(failures)].join(" · ");
    loading = false;
  }

  $effect(() => {
    void session.activeTenant;
    refresh();
  });
</script>

<TopBar crumbs={[{ label: "Projects", href: "#/" }, { label: projectName || slug, href: `#/p/${encodeURIComponent(slug)}` }, { label: "Catalog" }]} {tabs}>
  <button type="button" class="top-btn" onclick={refresh} disabled={loading}>
    {loading ? "Refreshing…" : "Refresh"}
  </button>
  {#if actions}{@render actions()}{/if}
</TopBar>

<main class="catalog-page" aria-label="Catalog and metering">
  {#if error}
    <p class="band alert" role="alert">{error}</p>
  {/if}

  <div class="grid">
    <section class="card" data-section="flows">
      <header class="card-head">
        <h2>WorkstreamFlows</h2>
        <span class="count">{flows.length}</span>
      </header>
      {#if loading && !flows.length}
        <p class="empty">Loading flows…</p>
      {:else if !flows.length}
        <p class="empty">No WorkstreamFlows registered for this tenant.</p>
      {:else}
        <ul class="list">
          {#each flows as f (f.id || f.slug)}
            <li data-flow={f.slug || f.id}>
              <div class="row-top">
                <b>{f.name}</b>
                <span class="pill" class:off={!f.enabled}>{f.enabled ? "enabled" : "disabled"}</span>
              </div>
              <p class="meta">
                <code>{f.slug}</code>
                {#if f.workclass} · workclass: <code>{f.workclass}</code>{/if}
                {#if f.default_budget_usd != null} · budget: {fmtUsd(f.default_budget_usd)}{/if}
                {#if f.steps?.length} · {f.steps.length} steps{/if}
                {#if f.gates?.length} · {f.gates.length} gates{/if}
              </p>
              {#if f.description}<p class="desc">{f.description}</p>{/if}
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <section class="card" data-section="workclasses">
      <header class="card-head">
        <h2>WorkClasses</h2>
        <span class="count">{workclasses.length}</span>
      </header>
      {#if loading && !workclasses.length}
        <p class="empty">Loading WorkClasses…</p>
      {:else if !workclasses.length}
        <p class="empty">No custom WorkClasses registered for this tenant.</p>
      {:else}
        <ul class="list">
          {#each workclasses as wc (wc.id)}
            {@const cfgSummary = summarizeConfig(wc.config_json)}
            <li data-workclass={wc.id}>
              <div class="row-top">
                <b>{wc.name || wc.id}</b>
                <span class="pill" class:off={!wc.enabled}>{wc.enabled ? "enabled" : "disabled"}</span>
              </div>
              <p class="meta">
                <code>{wc.id}</code>
                {#if cfgSummary} · {cfgSummary}{/if}
              </p>
              {#if wc.description}<p class="desc">{wc.description}</p>{/if}
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <section class="card" data-section="catalog-projects">
      <header class="card-head">
        <h2>Catalog Projects &amp; Repositories</h2>
        <span class="count">{catalogProjects.length} / {catalogRepos.length}</span>
      </header>
      {#if !catalogProjects.length && !catalogRepos.length}
        <p class="empty">{loading ? "Loading catalog…" : "No catalog projects or repositories registered."}</p>
      {:else}
        {#if catalogProjects.length}
          <h3>Projects</h3>
          <ul class="list">
            {#each catalogProjects as p (p.id || p.slug)}
              <li data-catalog-project={p.slug}>
                <div class="row-top">
                  <b>{p.name}</b>
                  <code>{p.slug}</code>
                </div>
                {#if p.spec_store_path || p.default_branch}
                  <p class="meta">
                    {#if p.default_branch}branch: <code>{p.default_branch}</code>{/if}
                    {#if p.default_branch && p.spec_store_path} · {/if}
                    {#if p.spec_store_path}store: <code>{p.spec_store_path}</code>{/if}
                  </p>
                {/if}
                {#if p.description}<p class="desc">{p.description}</p>{/if}
              </li>
            {/each}
          </ul>
        {/if}
        {#if catalogRepos.length}
          <h3>Repositories</h3>
          <ul class="list">
            {#each catalogRepos as r (r.id || r.slug)}
              <li data-catalog-repo={r.slug}>
                <div class="row-top">
                  <code>{r.slug}</code>
                  <span class="pill">{r.forge_kind}{r.default_branch ? ` · ${r.default_branch}` : ""}</span>
                </div>
              </li>
            {/each}
          </ul>
        {/if}
      {/if}
    </section>

    <section class="card" data-section="metering">
      <header class="card-head">
        <h2>Metering Usage &amp; Quotas</h2>
        <span class="count">{quotas.length} quotas</span>
      </header>
      {#if usageAggregate}
        <dl class="summary" data-metering-aggregate>
          <div><dt>Total spend</dt><dd>{fmtUsd(usageAggregate.total_cost_usd)}</dd></div>
          <div><dt>Input tokens</dt><dd>{fmtTokens(usageAggregate.input_tokens)}</dd></div>
          <div><dt>Output tokens</dt><dd>{fmtTokens(usageAggregate.output_tokens)}</dd></div>
          <div><dt>Records</dt><dd>{usageAggregate.record_count ?? usageRecords.length}</dd></div>
        </dl>
      {/if}

      {#if quotas.length}
        <h3>Quota windows</h3>
        <ul class="list">
          {#each quotas as q (q.id)}
            <li data-quota-id={q.id}>
              <div class="row-top">
                <b>{q.scope}:{q.scope_id}</b>
                <span class="pill">{q.period}</span>
              </div>
              <p class="meta">
                Spend {fmtUsd(q.spent_usd)} / {fmtUsd(q.limit_usd)}
                · Tokens {fmtTokens(q.spent_tokens)} / {fmtTokens(q.limit_tokens)}
              </p>
            </li>
          {/each}
        </ul>
      {:else if !loading}
        <p class="empty">No quota windows configured.</p>
      {/if}

      {#if usageRecords.length}
        <h3>Recent usage</h3>
        <ul class="list">
          {#each usageRecords as u (u.id)}
            <li data-usage-id={u.id}>
              <div class="row-top">
                <code>{u.provider || "provider"}/{u.model || "model"}</code>
                <span>{fmtUsd(u.cost_usd)}</span>
              </div>
              <p class="meta">
                in {fmtTokens(u.input_tokens)} · out {fmtTokens(u.output_tokens)}
                {#if u.billing_mode} · {u.billing_mode}{/if}
              </p>
            </li>
          {/each}
        </ul>
      {/if}
    </section>
  </div>
</main>

<style>
  .top-btn { height: 28px; padding: 0 10px; border-radius: var(--r-button); background: var(--ink-raised); color: #fff; font-size: 12px; font-weight: 600; border: 1px solid rgba(255, 255, 255, 0.2); }
  .catalog-page { flex: 1 1 0; min-height: 0; overflow: auto; padding: var(--s-panel) var(--s-gutter) 48px; background: var(--paper); display: flex; flex-direction: column; gap: 16px; }
  .band { padding: 10px 14px; border-radius: var(--r-card); font-size: 13px; }
  .band.alert { background: #fdf2f2; border: 1px solid #f2c4c4; color: var(--alert); }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; }
  .card { background: var(--panel); border: 1px solid var(--line); border-radius: var(--r-card); padding: 16px; display: flex; flex-direction: column; gap: 12px; }
  .card-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; border-bottom: 1px solid var(--hair); padding-bottom: 8px; }
  .card-head h2 { font-size: 15px; font-weight: 700; }
  h3 { font-size: 11px; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase; color: var(--mute); margin-top: 4px; }
  .count { font: 600 11.5px var(--font-mono); color: var(--mute); }
  .list { list-style: none; display: flex; flex-direction: column; gap: 8px; }
  .list li { padding: 10px; border: 1px solid var(--hair); border-radius: var(--r-card); background: var(--strip); display: flex; flex-direction: column; gap: 4px; }
  .row-top { display: flex; align-items: center; justify-content: space-between; gap: 8px; font-size: 13px; }
  .meta { font: 500 11.5px var(--font-mono); color: var(--mute); word-break: break-word; }
  .desc { font-size: 12.5px; color: var(--ink); }
  .pill { font: 600 10.5px var(--font-mono); padding: 2px 7px; border-radius: var(--r-pill); background: var(--done-tint); color: var(--done); }
  .pill.off { background: var(--hair); color: var(--mute); }
  .summary { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 8px; padding: 10px; border: 1px solid var(--hair); border-radius: var(--r-card); background: var(--strip); }
  .summary dt { font-size: 10px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--mute); }
  .summary dd { font: 700 15px var(--font-mono); margin-top: 2px; }
  .empty { color: var(--mute); font-size: 13px; }
</style>
