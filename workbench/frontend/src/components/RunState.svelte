<script lang="ts">
  import { clampQuotaPct, formatBillingUsage, hasBillingTelemetry, isQuotaCalibrating, normalizeBillingMode } from "../lib/billing";
  import { ACTION_TEXT, duration, releaseText, type RunState } from "../lib/fleet";

  /** A story's active Hatchet run state: where it runs, billing usage, PR status, and inspect action. */
  let {
    run,
    story,
    onopen,
  }: {
    run: RunState;
    story: string;
    onopen?: () => void;
  } = $props();

  const heading = $derived(
    run.status === "running"
      ? `Running on ${run.worker ?? "worker"}${run.slot ? `, slot ${run.slot}` : ""}`
      : run.status === "stuck"
        ? `Held${run.worker ? ` on ${run.worker}${run.slot ? `, slot ${run.slot}` : ""}` : ""}`
        : run.status === "waiting"
          ? `Waiting${run.worker ? ` on ${run.worker}` : ""}`
          : "Pull request open",
  );

  const showBilling = $derived(hasBillingTelemetry(run));
  const billingMode = $derived(normalizeBillingMode(run.billing_mode));
  const billingText = $derived(formatBillingUsage(run));
  const quotaPct = $derived(billingMode === "subscription" ? clampQuotaPct(run.estimated_quota_used_pct) : null);
  const calibrating = $derived(billingMode === "subscription" && isQuotaCalibrating(run));
</script>

<div class="run {run.status}" data-run-state={run.status} data-run-for={story}>
  <b>{heading}</b>
  <p data-why>{run.why}{#if run.status === "running" && run.started_at} · for {duration(Date.now() / 1000 - run.started_at)}{/if}</p>
  {#if showBilling}
    <div class="billing" data-run-billing={billingMode} data-run-calibrating={calibrating ? "true" : undefined}>
      <span class="b-pill {billingMode}">{billingMode}</span>
      <span class="b-val" data-run-billing-value>{billingText}</span>
      {#if billingMode === "subscription" && quotaPct != null}
        <span
          class="qbar"
          data-quota-bar
          role="progressbar"
          aria-label="Estimated subscription quota used"
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={Math.round(quotaPct)}
        >
          <span class="qfill" style="width: {quotaPct}%"></span>
        </span>
        {#if run.confidence && run.confidence !== "uncalibrated"}
          <span class="b-conf">{run.confidence}</span>
        {/if}
      {/if}
    </div>
  {/if}
  {#if run.release}<p class="rel" data-release>{releaseText(run.release)}</p>{/if}
  {#if run.pull}
    <p class="pr" data-run-pull={run.pull.number}>
      Pull request {#if run.pull.url}<a href={run.pull.url} target="_blank" rel="noopener">#{run.pull.number}</a>{:else}#{run.pull.number}{/if}
      {run.pull.waits_text}{run.pull.reason ? `: ${run.pull.reason}` : ""}{run.pull.stuck ? "; nothing merges it" : ""}
    </p>
  {/if}
  {#if run.action === "open" && onopen}
    <button type="button" class="btn ink" data-act="open" onclick={onopen}>{ACTION_TEXT.open}</button>
  {:else if run.action === "pull" && run.pull?.url}
    <a class="btn" data-act="pull" href={run.pull.url} target="_blank" rel="noopener">{ACTION_TEXT.pull}</a>
  {/if}
</div>

<style>
  .run { display: flex; flex-direction: column; align-items: flex-start; gap: 4px; margin-top: var(--s-md); padding: 10px 12px; border: 1px solid var(--line); border-radius: var(--r-card); background: var(--panel); font-size: 12.5px; }
  .run.stuck { border-color: #e9b8b3; background: #fbeceb; color: #6f1c16; }
  .run.waiting { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .run p { overflow-wrap: anywhere; }
  .run a { color: inherit; font-weight: 600; }
  .billing { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; font-size: 12px; font-variant-numeric: tabular-nums; }
  .b-pill { padding: 0 6px; border: 1px solid var(--line); border-radius: var(--r-pill); font-size: 10.5px; font-weight: 700; text-transform: lowercase; color: var(--mute); background: #fff; }
  .b-pill.subscription { border-color: #c5d3ea; background: #eef4fc; color: #1d4b8f; }
  .b-pill.local { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .b-val { font-weight: 600; }
  .b-conf { font-size: 10.5px; color: var(--mute); }
  .qbar { display: inline-block; width: 64px; height: 6px; border-radius: 999px; background: var(--line); overflow: hidden; }
  .qfill { display: block; height: 100%; border-radius: 999px; background: #2d66b8; }
  .rel { color: var(--mute); }
  .stuck .rel, .waiting .rel { color: inherit; }
  .btn { display: inline-flex; align-items: center; height: 26px; padding: 0 10px; border: 1px solid var(--line); border-radius: var(--r-button); background: #fff; color: var(--ink); font-size: 12px; font-weight: 700; text-decoration: none; }
  .btn.ink { border-color: var(--ink); }
</style>
