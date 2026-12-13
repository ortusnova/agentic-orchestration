<script lang="ts">
  import type { Snippet } from "svelte";
  import type { BillingModeSummary, BudgetOverrideBody, EgressSubjectUsage, EgressUsage, SubscriptionQuota } from "../lib/api";
  import {
    aggregateSubscriptionQuota,
    clampQuotaPct,
    compareSubjectUsage,
    formatBillingUsage,
    formatSubscriptionQuota,
    formatTokens,
    hasBillingTelemetry,
    isQuotaCalibrating,
    matchSubscriptionQuota,
    normalizeBillingMode,
  } from "../lib/billing";
  import { can } from "../lib/identity.svelte";
  import { ACTION_TEXT, capacityText, duration, releaseText, WAIT_TEXT, WORKER_VERDICT_TEXT, type Fleet } from "../lib/fleet";
  import { graphHref } from "../lib/router";
  import TopBar, { type Tab } from "./TopBar.svelte";

  /** Capability-advertising Hatchet workers, active runs, and LLM spend/quotas
   * driven by /api/projects/{slug}/graph + SSE and /api/projects/{slug}/egress/usage. */
  let {
    fleet,
    slug,
    projectName = "",
    tabs = [],
    egress = null,
    onoverride,
    actions,
  }: {
    fleet: Fleet | null | undefined;
    slug: string;
    projectName?: string;
    tabs?: Tab[];
    egress?: EgressUsage | null;
    onoverride?: (body: BudgetOverrideBody) => Promise<string | null>;
    actions?: Snippet;
  } = $props();

  const now = $derived(fleet?.generated_at ?? Date.now() / 1000);
  const storyHref = (key: string) => graphHref(slug, { epic: key.split("/")[0], selected: key });
  const ago = (t: number | null) => (t == null ? "" : `${duration(now - t)} ago`);
  const canAct = $derived(can("approver"));

  const subscriptionQuotas: SubscriptionQuota[] = $derived(
    egress?.subscription_quotas?.length ? egress.subscription_quotas : (fleet?.subscription_quotas ?? []),
  );
  const billingModeEntries: BillingModeSummary[] = $derived(
    Object.values(
      egress?.billing_modes && Object.keys(egress.billing_modes).length
        ? egress.billing_modes
        : (fleet?.billing_modes ?? {}),
    ).sort((a, b) => a.billing_mode.localeCompare(b.billing_mode)),
  );
  const subQuotaAggregate = $derived(aggregateSubscriptionQuota(subscriptionQuotas));
  const jobSpend: EgressSubjectUsage[] = $derived(
    Object.values(egress?.jobs ?? {}).sort(compareSubjectUsage),
  );
  const workstreamSpend: EgressSubjectUsage[] = $derived(
    Object.values(egress?.workstreams ?? {}).sort(compareSubjectUsage),
  );
  const showEgress = $derived(
    Boolean(
      egress?.configured
      || egress?.acp_gateway_configured
      || subscriptionQuotas.length
      || billingModeEntries.length
      || jobSpend.length
      || workstreamSpend.length,
    ),
  );

  let overrideBusy = $state<string | null>(null);
  let overrideErr = $state("");
  let overrideMsg = $state("");

  function subjectUsageDisplay(sub: EgressSubjectUsage): string {
    const mode = normalizeBillingMode(sub.billing_mode);
    const quota = mode === "subscription" ? matchSubscriptionQuota(sub, subscriptionQuotas) : null;
    return formatBillingUsage(sub, quota);
  }

  async function grantOverride(
    sub: EgressSubjectUsage,
    opts: { add_usd?: number; add_tokens?: number; reset_runaway?: boolean },
  ) {
    if (!onoverride || overrideBusy) return;
    const key = `${sub.scope}:${sub.id}`;
    overrideBusy = key;
    overrideErr = "";
    overrideMsg = "";
    const reason = opts.reset_runaway
      ? "operator reset runaway lock from workbench"
      : opts.add_usd
        ? `operator granted +$${opts.add_usd} from workbench`
        : `operator granted +${formatTokens(opts.add_tokens ?? 0)} from workbench`;
    const body: BudgetOverrideBody = {
      ...(sub.scope === "job" ? { job: sub.id } : { workstream_id: sub.id }),
      ...opts,
      reason,
    };
    const err = await onoverride(body);
    overrideBusy = null;
    if (err) {
      overrideErr = err;
    } else {
      overrideMsg = `Updated ${sub.scope} ${sub.id}.`;
    }
  }
</script>

<TopBar crumbs={[{ label: "Projects", href: "#/" }, { label: projectName || slug, href: `#/p/${encodeURIComponent(slug)}` }, { label: "Workers" }]} {tabs}>
  {#if actions}{@render actions()}{/if}
</TopBar>

<main class="workers" aria-label="Workers">
  {#if fleet?.error}<p class="band alert" role="alert">The workers could not be computed: {fleet.error}</p>{/if}
  {#if fleet?.hatchet && !fleet.hatchet.reachable}
    <p class="band warn" role="status" data-hatchet-unreachable>
      Hatchet is unreachable{fleet.hatchet.error ? `: ${fleet.hatchet.error}` : ""}. Active worker registrations cannot be refreshed.
    </p>
  {/if}
  {#if !fleet?.workers.length}
    <div class="empty"><b>No Hatchet workers registered yet</b>Workers appear here as soon as <code>worker-daemon</code> registers capabilities with Hatchet.</div>
  {/if}

  {#each fleet?.workers ?? [] as w (w.id ?? w.name)}
    {@const showJobUsage = w.jobs.some((j) => hasBillingTelemetry(j)) || w.stuck.some((s) => hasBillingTelemetry(s))}
    <section class="row" data-worker-row={w.name} aria-labelledby="w-{w.name}">
      <header>
        <h2 id="w-{w.name}">{w.name}<span class="chip {w.verdict}">{WORKER_VERDICT_TEXT[w.verdict]}</span></h2>
        <p class="cap">Hatchet worker{w.last_seen ? ` · seen ${ago(w.last_seen)}` : ""}</p>
        <ul class="use" data-capacity>{#each capacityText(w) as c (c)}<li>{c}</li>{/each}</ul>

        {#if w.capabilities?.length || w.packs?.length || w.warm_baselines?.length}
          <div class="attrs">
            {#if w.capabilities?.length}
              <div class="attr-group" data-capabilities>
                <span class="attr-label">Capabilities</span>
                {#each w.capabilities as cap (cap)}<span class="chip attr-chip">{cap}</span>{/each}
              </div>
            {/if}
            {#if w.packs?.length}
              <div class="attr-group" data-packs>
                <span class="attr-label">Packs</span>
                {#each w.packs as pack (pack)}<span class="chip attr-chip pack">{pack}</span>{/each}
              </div>
            {/if}
            {#if w.warm_baselines?.length}
              <div class="attr-group" data-warm-baselines>
                <span class="attr-label">Warm baselines</span>
                {#each w.warm_baselines as base (base)}<span class="chip attr-chip baseline">{base}</span>{/each}
              </div>
            {/if}
          </div>
        {/if}

        <ul class="reasons">{#each w.reasons as r, i (i)}<li data-reason={r.code}>{r.text}</li>{/each}</ul>
      </header>

      <h3>Active runs</h3>
      {#if w.jobs.length || w.stuck.length}
        <table>
          <thead>
            <tr>
              <th scope="col">Slot</th>
              <th scope="col">Story</th>
              <th scope="col">Phase</th>
              <th scope="col">Current step</th>
              {#if showJobUsage}<th scope="col" class="n">Usage</th>{/if}
              <th scope="col" class="n">Time</th>
              <th scope="col"></th>
            </tr>
          </thead>
          <tbody>
            {#each w.jobs as j (j.workflow_run_id ?? j.identifier ?? j.key)}
              <tr data-job={j.identifier ?? j.key} class:held={!!j.hold}>
                <td class="mono">{j.slot ?? ""}</td>
                <td>
                  {#if j.key}<a href={storyHref(j.key)}>{j.label ?? j.key}</a>{:else}{j.label ?? j.identifier}{/if}
                  {#if j.identifier || j.workflow_run_id}<small>{j.identifier ?? j.workflow_run_id}</small>{/if}
                </td>
                <td>{j.phase_text}{#if j.hold}<small class="warn">{j.hold.reason}</small>{/if}</td>
                <td class="mono" data-step>{j.step ?? "—"}{#if j.step_at}<small>{ago(j.step_at)}</small>{/if}</td>
                {#if showJobUsage}
                  <td class="n" data-job-billing={hasBillingTelemetry(j) ? normalizeBillingMode(j.billing_mode) : undefined}>
                    {#if hasBillingTelemetry(j)}
                      {formatBillingUsage(j, matchSubscriptionQuota(j, subscriptionQuotas))}
                    {:else}
                      —
                    {/if}
                  </td>
                {/if}
                <td class="n">{duration(j.elapsed)}</td>
                <td>{#if j.key}<a class="btn" data-act="open" href={storyHref(j.key)}>{ACTION_TEXT.story}</a>{/if}</td>
              </tr>
            {/each}
            {#each w.stuck as s (s.workflow_run_id ?? s.identifier ?? s.key)}
              <tr data-job={s.identifier ?? s.key} class="held">
                <td class="mono">{s.slot ?? ""}</td>
                <td>{#if s.key}<a href={storyHref(s.key)}>{s.label ?? s.key}</a>{:else}{s.label ?? s.identifier}{/if}<small>{s.identifier}</small></td>
                <td colspan="2" class="warn">held: {s.reason}</td>
                {#if showJobUsage}
                  <td class="n" data-job-billing={hasBillingTelemetry(s) ? normalizeBillingMode(s.billing_mode) : undefined}>
                    {#if hasBillingTelemetry(s)}
                      {formatBillingUsage(s, matchSubscriptionQuota(s, subscriptionQuotas))}
                    {:else}
                      —
                    {/if}
                  </td>
                {/if}
                <td class="n">{duration(s.since != null ? now - s.since : null)}</td>
                <td>{#if s.key}<a class="btn go" data-act={s.action ?? "story"} href={storyHref(s.key)}>{s.action ? ACTION_TEXT[s.action] : ACTION_TEXT.story}</a>{/if}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      {:else}
        <p class="cap">Nothing runs on {w.name}.</p>
      {/if}

      {#if w.waits.length}
        <h3>Queued for {w.name}</h3>
        <ul class="waits">
          {#each w.waits as x, i (i)}
            <li data-wait={x.kind} data-wait-for={x.identifier ?? x.label}>
              <b>{#if x.key}<a href={storyHref(x.key)}>{x.label}</a>{:else}{x.label}{/if}</b>
              {#if x.pull}<span class="mono">{#if x.pull.url}<a href={x.pull.url} target="_blank" rel="noopener">#{x.pull.number}</a>{:else}#{x.pull.number}{/if}</span>{/if}
              waits for {WAIT_TEXT[x.kind] ?? x.kind}: {x.reason}{#if x.release}<small>{releaseText(x.release, "when")}</small>{/if}
            </li>
          {/each}
        </ul>
      {/if}
    </section>
  {/each}

  {#if fleet?.pulls.length}
    <section class="row" aria-labelledby="pulls-h">
      <h2 id="pulls-h">Open pull requests</h2>
      <table>
        <thead><tr><th scope="col">Story</th><th scope="col">Pull request</th><th scope="col">Waits on</th><th scope="col">Why</th><th scope="col">Worker</th></tr></thead>
        <tbody>
          {#each fleet.pulls as p (`${p.identifier}#${p.number}`)}
            <tr data-pull-row={p.identifier} data-waits-on={p.waits_on} class:held={p.stuck}>
              <td>{#if p.key}<a href={storyHref(p.key)}>{p.label}</a>{:else}{p.label}{/if}</td>
              <td class="mono">{#if p.url}<a href={p.url} target="_blank" rel="noopener">{p.repository ?? ""}#{p.number}</a>{:else}#{p.number}{/if}</td>
              <td data-waits>{p.waits_text}{#if p.stuck}<small class="warn">stuck: nothing merges it</small>{/if}</td>
              <td>{p.reason ?? ""}</td>
              <td>{p.worker}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    </section>
  {/if}

  {#if showEgress}
    <section class="row" data-egress-usage aria-labelledby="egress-h">
      <h2 id="egress-h">
        LLM spend &amp; quotas
        {#if egress?.acp_breaker?.state}
          <span class="chip {egress.acp_breaker.state === 'open' ? 'stuck' : 'moving'}" data-acp-breaker>ACP breaker: {egress.acp_breaker.state}</span>
        {/if}
      </h2>
      {#if egress?.warnings?.length}
        {#each egress.warnings as warn, i (i)}
          <p class="cap warn" role="status">{warn}</p>
        {/each}
      {/if}
      {#if overrideErr}<p class="cap warn" role="alert">{overrideErr}</p>{/if}
      {#if overrideMsg}<p class="cap" role="status">{overrideMsg}</p>{/if}

      {#if billingModeEntries.length}
        <ul class="mode-strip" data-billing-modes>
          {#each billingModeEntries as bm (bm.billing_mode)}
            {@const mode = normalizeBillingMode(bm.billing_mode)}
            {@const pct = mode === "subscription" ? clampQuotaPct(subQuotaAggregate.estimated_quota_used_pct) : null}
            <li class="mode-card" data-billing-mode={mode}>
              <span class="chip mode-{mode}">{mode}</span>
              <b class="mode-val" data-mode-value>{formatBillingUsage(bm, mode === "subscription" ? subQuotaAggregate : null)}</b>
              {#if mode === "subscription" && pct != null}
                <span class="qbar" data-quota-bar role="progressbar" aria-label="Subscription quota used" aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(pct)}>
                  <span class="qfill" style="width: {pct}%"></span>
                </span>
              {/if}
              <small>
                {#if mode === "api"}{formatTokens(bm.total_tokens)} · {/if}{bm.requests} {bm.requests === 1 ? "req" : "reqs"}
              </small>
            </li>
          {/each}
        </ul>
      {/if}

      {#if subscriptionQuotas.length}
        <h3>Subscription quotas</h3>
        <table data-subscription-quotas>
          <thead>
            <tr>
              <th scope="col">Bucket</th>
              <th scope="col">Window usage</th>
              <th scope="col" class="n">Est. capacity</th>
              <th scope="col">Confidence</th>
              <th scope="col" class="n">Samples</th>
            </tr>
          </thead>
          <tbody>
            {#each subscriptionQuotas as q (`${q.source ?? ""}:${q.provider}/${q.account}/${q.model}`)}
              {@const pct = clampQuotaPct(q.estimated_quota_used_pct)}
              {@const calibrating = isQuotaCalibrating(q)}
              <tr
                data-subscription-quota={`${q.provider}/${q.account}/${q.model}`}
                data-quota-calibrating={calibrating ? "true" : undefined}
              >
                <td class="mono">
                  {q.provider}/{q.account}/{q.model}
                  {#if q.source}<small>{q.source}</small>{/if}
                </td>
                <td data-quota-usage>
                  <div class="quota-cell">
                    <span>{formatSubscriptionQuota(q)}</span>
                    {#if pct != null}
                      <span
                        class="qbar"
                        data-quota-bar
                        role="progressbar"
                        aria-label={`Estimated quota for ${q.provider}/${q.account}/${q.model}`}
                        aria-valuemin={0}
                        aria-valuemax={100}
                        aria-valuenow={Math.round(pct)}
                      >
                        <span class="qfill" style="width: {pct}%"></span>
                      </span>
                    {/if}
                  </div>
                </td>
                <td class="n">
                  {q.estimated_window_capacity_tokens != null ? formatTokens(q.estimated_window_capacity_tokens) : "calibrating"}
                </td>
                <td><span class="chip conf-{q.confidence}">{q.confidence}</span></td>
                <td class="n">{q.calibration_samples}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      {/if}

      {#if jobSpend.length || workstreamSpend.length}
        {#if jobSpend.length}
          <h3>By job</h3>
          <table>
            <thead>
              <tr>
                <th scope="col">Job</th>
                <th scope="col">Workstream</th>
                <th scope="col">Mode</th>
                <th scope="col" class="n">Tokens</th>
                <th scope="col" class="n">Usage / limit</th>
                <th scope="col">Status</th>
                {#if canAct && onoverride}<th scope="col">Override</th>{/if}
              </tr>
            </thead>
            <tbody>
              {#each jobSpend as j (j.id)}
                {@const mode = normalizeBillingMode(j.billing_mode)}
                <tr data-egress-job={j.id} data-billing-mode={mode} class:held={j.blocked}>
                  <td class="mono">{j.id}</td>
                  <td class="mono">{j.workstream_id || j.id}</td>
                  <td><span class="chip mode-{mode}">{mode}</span></td>
                  <td class="n" title={`${j.total_tokens.toLocaleString()} tokens`}>{formatTokens(j.total_tokens)}</td>
                  <td class="n" data-usage-display>{subjectUsageDisplay(j)}</td>
                  <td>
                    {#if j.blocked}
                      <span class="chip stuck">{j.stop_reason || "blocked"}</span>
                    {:else}
                      <span class="chip moving">ok</span>
                    {/if}
                  </td>
                  {#if canAct && onoverride}
                    <td>
                      {#if mode === "api"}
                        <button type="button" class="btn" data-act="grant-budget" disabled={overrideBusy === `job:${j.id}`}
                          onclick={() => grantOverride(j, { add_usd: 5, reset_runaway: j.runaway_locked })}>
                          {j.runaway_locked ? "Reset lock +$5" : "+$5 budget"}
                        </button>
                      {:else}
                        <button type="button" class="btn" data-act="grant-budget" disabled={overrideBusy === `job:${j.id}`}
                          onclick={() => grantOverride(j, { add_tokens: 100_000, reset_runaway: j.runaway_locked })}>
                          {j.runaway_locked ? "Reset lock +100k tok" : "+100k tok"}
                        </button>
                      {/if}
                    </td>
                  {/if}
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
        {#if workstreamSpend.length}
          <h3>By workstream</h3>
          <table>
            <thead>
              <tr>
                <th scope="col">Workstream</th>
                <th scope="col">Mode</th>
                <th scope="col" class="n">Tokens</th>
                <th scope="col" class="n">Usage / limit</th>
                <th scope="col">Status</th>
                {#if canAct && onoverride}<th scope="col">Override</th>{/if}
              </tr>
            </thead>
            <tbody>
              {#each workstreamSpend as ws (ws.id)}
                {@const mode = normalizeBillingMode(ws.billing_mode)}
                <tr data-egress-workstream={ws.id} data-billing-mode={mode} class:held={ws.blocked}>
                  <td class="mono">{ws.id}</td>
                  <td><span class="chip mode-{mode}">{mode}</span></td>
                  <td class="n" title={`${ws.total_tokens.toLocaleString()} tokens`}>{formatTokens(ws.total_tokens)}</td>
                  <td class="n" data-usage-display>{subjectUsageDisplay(ws)}</td>
                  <td>
                    {#if ws.blocked}
                      <span class="chip stuck">{ws.stop_reason || "blocked"}</span>
                    {:else}
                      <span class="chip moving">ok</span>
                    {/if}
                  </td>
                  {#if canAct && onoverride}
                    <td>
                      {#if mode === "api"}
                        <button type="button" class="btn" data-act="grant-ws-budget" disabled={overrideBusy === `workstream:${ws.id}`}
                          onclick={() => grantOverride(ws, { add_usd: 10, reset_runaway: ws.runaway_locked })}>
                          {ws.runaway_locked ? "Reset lock +$10" : "+$10 budget"}
                        </button>
                      {:else}
                        <button type="button" class="btn" data-act="grant-ws-budget" disabled={overrideBusy === `workstream:${ws.id}`}
                          onclick={() => grantOverride(ws, { add_tokens: 250_000, reset_runaway: ws.runaway_locked })}>
                          {ws.runaway_locked ? "Reset lock +250k tok" : "+250k tok"}
                        </button>
                      {/if}
                    </td>
                  {/if}
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      {:else if !subscriptionQuotas.length && !billingModeEntries.length}
        <p class="cap">No LLM usage recorded yet.</p>
      {/if}
    </section>
  {/if}
</main>

<style>
  .workers { flex: 1; min-height: 0; overflow-y: auto; padding: 0 40px 32px; }
  .band { margin: 0 -40px; padding: 9px 40px; border-bottom: 1px solid var(--line); font-size: 12.5px; }
  .band.alert { border-color: #e9b8b3; background: #fbeceb; color: #8f241d; }
  .band.warn { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .empty { margin: 80px 0; max-width: 48ch; color: var(--mute); }
  .empty b { display: block; margin-bottom: 4px; font: italic 400 20px var(--font-serif); color: var(--ink); }
  .row { padding: 22px 0 6px; border-bottom: 1px solid var(--line); }
  h2 { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; font-size: 18px; font-weight: 700; }
  h3 { margin: 14px 0 6px; font-size: 11px; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase; color: var(--mute); }
  .chip { padding: 1px 8px; border: 1px solid var(--line); border-radius: var(--r-pill); font-size: 11px; font-weight: 700; color: var(--mute); }
  .chip.stuck { border-color: #e9b8b3; background: #fbeceb; color: #8f241d; }
  .chip.moving { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .chip.draining { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .chip.mode-subscription { border-color: #c5d3ea; background: #eef4fc; color: #1d4b8f; }
  .chip.mode-local { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .chip.conf-high { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .chip.conf-medium { border-color: #c5d3ea; background: #eef4fc; color: #1d4b8f; }
  .chip.conf-low, .chip.conf-uncalibrated { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .attrs { display: flex; flex-wrap: wrap; gap: 8px 18px; margin-top: 8px; }
  .attr-group { display: flex; flex-wrap: wrap; align-items: center; gap: 5px; }
  .attr-label { font-size: 10.5px; font-weight: 700; letter-spacing: 0.05em; text-transform: uppercase; color: var(--mute); }
  .attr-chip { font-family: var(--font-mono); font-weight: 600; color: var(--ink); background: var(--panel); }
  .attr-chip.pack { border-color: #c5d3ea; background: #eef4fc; color: #1d4b8f; }
  .attr-chip.baseline { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .mode-strip { display: flex; flex-wrap: wrap; gap: 10px; list-style: none; margin: 12px 0 6px; }
  .mode-card { display: flex; align-items: center; gap: 8px; padding: 6px 10px; border: 1px solid var(--line); border-radius: var(--r-card); background: var(--panel); font-size: 12.5px; font-variant-numeric: tabular-nums; }
  .mode-val { font-weight: 700; }
  .mode-card small { font-size: 11px; color: var(--mute); }
  .quota-cell { display: flex; align-items: center; gap: 8px; font-variant-numeric: tabular-nums; }
  .qbar { display: inline-block; width: 72px; height: 6px; border-radius: 999px; background: var(--line); overflow: hidden; flex: none; }
  .qfill { display: block; height: 100%; border-radius: 999px; background: #2d66b8; }
  .use { display: flex; flex-wrap: wrap; gap: 6px 16px; margin-top: 6px; list-style: none; font-size: 12.5px; font-variant-numeric: tabular-nums; }
  .reasons { margin-top: 6px; list-style: none; font-size: 13px; color: var(--ink); }
  .reasons li[data-reason]:not([data-reason="moving"]):not([data-reason="idle"]):not([data-reason="cap_full"]) { color: #8f241d; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { padding: 6px 8px; border-bottom: 1px solid var(--hair); text-align: left; vertical-align: baseline; }
  thead th { font-size: 11px; font-weight: 700; letter-spacing: 0.05em; text-transform: uppercase; color: var(--mute); border-bottom-color: var(--line); }
  td small { display: block; font-size: 11px; color: var(--mute); }
  td a { color: var(--ink); }
  tr.held td { background: #fbeceb; }
  .warn { color: #8f241d; }
  .n { text-align: right; white-space: nowrap; font-variant-numeric: tabular-nums; }
  .mono { font: 500 12px var(--font-mono); }
  .waits { list-style: none; display: flex; flex-direction: column; gap: 4px; font-size: 13px; }
  .waits small { margin-left: 8px; font-size: 11.5px; color: var(--mute); }
  .waits a { color: var(--ink); }
  .cap { font-size: 12px; color: var(--mute); }
  .btn { display: inline-flex; align-items: center; height: 24px; padding: 0 10px; border: 1px solid var(--ink); border-radius: var(--r-button); background: #fff; color: var(--ink); font-size: 12px; font-weight: 700; text-decoration: none; }
  .btn.go { background: var(--ink); color: #fff; }
  @media (max-width: 760px) {
    .workers { padding: 0 16px 24px; overflow-x: auto; }
    .band { margin: 0 -16px; padding: 9px 16px; }
  }
</style>
