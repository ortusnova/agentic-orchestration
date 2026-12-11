/** Tests for billing-mode formatters, null-safe cost_usd sorting, RunState.svelte,
 * and WorkersPage.svelte across api, subscription (calibrated & calibrating), and local modes. */
import { flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import RunStateView from "../src/components/RunState.svelte";
import WorkersPage from "../src/components/WorkersPage.svelte";
import type { BudgetOverrideBody, EgressUsage, SubscriptionQuota } from "../src/lib/api";
import {
  compareSubjectUsage,
  formatBillingUsage,
  formatQuotaStatus,
  formatSubscriptionQuota,
  formatTokens,
  formatUsd,
  normalizeBillingMode,
} from "../src/lib/billing";
import type { Fleet, RunState, Worker } from "../src/lib/fleet";
import { session as identity } from "../src/lib/identity.svelte";

let app: ReturnType<typeof mount> | undefined;
beforeEach(() => {
  identity.identity = { name: "Ann", email: "", roles: ["planner", "approver"], id: "a" };
});
afterEach(() => {
  if (app) unmount(app);
  app = undefined;
  identity.identity = null;
  document.body.innerHTML = "";
});

const settle = async () => {
  for (let i = 0; i < 6; i++) {
    await tick();
    await Promise.resolve();
  }
  flushSync();
};
const $ = <T extends Element = HTMLElement>(s: string) => document.querySelector<T>(s);
const $$ = (s: string) => [...document.querySelectorAll<HTMLElement>(s)];
const text = (s: string) => $(s)?.textContent?.replace(/\s+/g, " ").trim() ?? "";

const NOW = 1_793_700_000;

function baseWorker(extra: Partial<Worker> = {}): Worker {
  return {
    name: "p1",
    sortie: "p1",
    remote: false,
    last_seen: NOW,
    slots: 4,
    slots_known: true,
    busy: 0,
    capacity: { cpu: 16, mem_gib: 64, disk_gib: 500 },
    used: { cpu: 4, mem_gib: 16, disk_gib: 100 },
    verdict: "moving",
    reasons: [],
    lanes: [],
    jobs: [],
    stuck: [],
    waits: [],
    next: [],
    unmanaged: [],
    draining: null,
    ...extra,
  };
}

function mixedQuotas(): SubscriptionQuota[] {
  return [
    {
      provider: "agy",
      account: "work-pro",
      model: "claude-sonnet-4",
      billing_mode: "subscription",
      source: "acp-gateway",
      tokens_consumed_in_window: 42300,
      window_tokens_used: 42300,
      total_tokens: 42300,
      estimated_window_capacity_tokens: 235000,
      estimated_quota_used_pct: 18.0,
      calibration_samples: 4,
      confidence: "medium",
    },
    {
      provider: "agy",
      account: "fresh-acct",
      model: "gemini-2.5-pro",
      billing_mode: "subscription",
      source: "acp-gateway",
      tokens_consumed_in_window: 42300,
      window_tokens_used: 42300,
      total_tokens: 42300,
      estimated_window_capacity_tokens: null,
      estimated_quota_used_pct: null,
      calibration_samples: 0,
      confidence: "uncalibrated",
    },
  ];
}

function mixedEgress(): EgressUsage {
  return {
    configured: true,
    acp_gateway_configured: true,
    billing_modes: {
      api: {
        billing_mode: "api",
        input_tokens: 10000,
        output_tokens: 2000,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 12000,
        requests: 3,
        job_count: 1,
        cost_usd: 0.42,
      },
      subscription: {
        billing_mode: "subscription",
        input_tokens: 35000,
        output_tokens: 7300,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 42300,
        requests: 5,
        job_count: 1,
        cost_usd: null,
      },
      local: {
        billing_mode: "local",
        input_tokens: 14100,
        output_tokens: 4000,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 18100,
        requests: 2,
        job_count: 1,
        cost_usd: null,
      },
    },
    subscription_quotas: mixedQuotas(),
    jobs: {
      "J-LOCAL": {
        id: "J-LOCAL",
        scope: "job",
        workstream_id: "ws-local",
        billing_mode: "local",
        input_tokens: 14100,
        output_tokens: 4000,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 18100,
        cost_usd: null,
        requests: 2,
        limit_usd: 0,
        limit_tokens: 0,
        override_usd: 0,
        override_tokens: 0,
        soft_warned: false,
        runaway_locked: false,
        blocked: false,
        breaches: 0,
      },
      "J-SUB-CAL": {
        id: "J-SUB-CAL",
        scope: "job",
        workstream_id: "ws-sub",
        billing_mode: "subscription",
        provider: "agy",
        account: "work-pro",
        model: "claude-sonnet-4",
        input_tokens: 35000,
        output_tokens: 7300,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 42300,
        cost_usd: null,
        requests: 5,
        limit_usd: 0,
        limit_tokens: 0,
        override_usd: 0,
        override_tokens: 0,
        soft_warned: false,
        runaway_locked: false,
        blocked: false,
        breaches: 0,
      },
      "J-SUB-UNCAL": {
        id: "J-SUB-UNCAL",
        scope: "job",
        workstream_id: "ws-sub-uncal",
        billing_mode: "subscription",
        provider: "agy",
        account: "fresh-acct",
        model: "gemini-2.5-pro",
        input_tokens: 36000,
        output_tokens: 6300,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 42300,
        cost_usd: null,
        requests: 4,
        limit_usd: 0,
        limit_tokens: 0,
        override_usd: 0,
        override_tokens: 0,
        soft_warned: false,
        runaway_locked: false,
        blocked: false,
        breaches: 0,
      },
      "J-API": {
        id: "J-API",
        scope: "job",
        workstream_id: "ws-api",
        billing_mode: "api",
        input_tokens: 10000,
        output_tokens: 2000,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 12000,
        cost_usd: 0.42,
        requests: 3,
        limit_usd: 5.0,
        limit_tokens: 0,
        override_usd: 0,
        override_tokens: 0,
        soft_warned: false,
        runaway_locked: false,
        blocked: false,
        breaches: 0,
      },
    },
    workstreams: {
      "ws-local": {
        id: "ws-local",
        scope: "workstream",
        billing_mode: "local",
        input_tokens: 14100,
        output_tokens: 4000,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 18100,
        cost_usd: null,
        requests: 2,
        limit_usd: 0,
        limit_tokens: 0,
        override_usd: 0,
        override_tokens: 0,
        soft_warned: false,
        runaway_locked: false,
        blocked: false,
        breaches: 0,
      },
      "ws-api": {
        id: "ws-api",
        scope: "workstream",
        billing_mode: "api",
        input_tokens: 10000,
        output_tokens: 2000,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        total_tokens: 12000,
        cost_usd: 0.42,
        requests: 3,
        limit_usd: 10.0,
        limit_tokens: 0,
        override_usd: 0,
        override_tokens: 0,
        soft_warned: false,
        runaway_locked: false,
        blocked: false,
        breaches: 0,
      },
    },
    overrides: [],
  };
}

describe("Shared billing formatters and null-safe sorting", () => {
  it("formats api USD, calibrated and calibrating subscription, and local tokens without $0.0000", () => {
    expect(normalizeBillingMode("metered")).toBe("api");
    expect(normalizeBillingMode("subscription")).toBe("subscription");
    expect(normalizeBillingMode("local")).toBe("local");

    expect(formatTokens(0)).toBe("0 tok");
    expect(formatTokens(850)).toBe("850 tok");
    expect(formatTokens(18100)).toBe("18.1k tok");
    expect(formatTokens(42300)).toBe("42.3k tok");
    expect(formatTokens(999950)).toBe("1.0M tok");

    expect(formatUsd(0.42)).toBe("$0.42");
    expect(formatUsd(0.0042)).toBe("$0.0042");
    expect(formatUsd(0.00001)).toBe("<$0.0001");
    expect(formatUsd(0)).toBe("$0.00");
    expect(formatUsd(null)).toBeNull();
    expect(formatUsd(undefined)).toBeNull();

    expect(formatQuotaStatus({ estimated_quota_used_pct: 18.2, calibration_samples: 4 })).toBe("~18% est. quota");
    expect(formatQuotaStatus({ estimated_quota_used_pct: null, calibration_samples: 0 })).toBe("calibrating");

    expect(formatBillingUsage({ billing_mode: "api", cost_usd: 0.42, total_tokens: 12000 })).toBe("$0.42");
    expect(formatBillingUsage({ billing_mode: "api", cost_usd: 0.42, limit_usd: 5, total_tokens: 12000 })).toBe("$0.42 / $5.00");
    expect(formatBillingUsage({ billing_mode: "api", cost_usd: null, total_tokens: 12000 })).toBe("12.0k tok");
    expect(
      formatBillingUsage({
        billing_mode: "subscription",
        cost_usd: null,
        total_tokens: 42300,
        estimated_quota_used_pct: 18.2,
        calibration_samples: 4,
      }),
    ).toBe("42.3k tok · ~18% est. quota");
    expect(
      formatBillingUsage({
        billing_mode: "subscription",
        cost_usd: null,
        total_tokens: 42300,
        estimated_quota_used_pct: null,
        calibration_samples: 0,
      }),
    ).toBe("42.3k tok · calibrating");
    expect(formatBillingUsage({ billing_mode: "local", cost_usd: null, total_tokens: 18100 })).toBe("local · 18.1k tok");

    const [cal, uncal] = mixedQuotas();
    expect(formatSubscriptionQuota(cal)).toBe("42.3k tok · ~18% est. quota");
    expect(formatSubscriptionQuota(uncal)).toBe("42.3k tok · calibrating");
  });

  it("sorts mixed api and null cost_usd rows deterministically without NaN", () => {
    const rows = [
      { id: "loc-small", billing_mode: "local", cost_usd: 0, total_tokens: 18100 },
      { id: "api-low", billing_mode: "api", cost_usd: 0.42, total_tokens: 12000 },
      { id: "sub-big", billing_mode: "subscription", cost_usd: null, total_tokens: 90000 },
      { id: "api-high", billing_mode: "api", cost_usd: 2.5, total_tokens: 60000 },
      { id: "sub-b", billing_mode: "subscription", cost_usd: 0, total_tokens: 42300 },
      { id: "sub-a", billing_mode: "subscription", cost_usd: null, total_tokens: 42300 },
    ];
    const sorted = [...rows].sort(compareSubjectUsage).map((r) => r.id);
    expect(sorted).toEqual(["api-high", "api-low", "sub-big", "sub-a", "sub-b", "loc-small"]);
  });
});

describe("RunState.svelte billing-mode rendering", () => {
  const baseRun = (extra: Partial<RunState>): RunState => ({
    status: "running",
    worker: "p1",
    sortie: "p1",
    slot: 1,
    why: "build runs on p1",
    release: null,
    kind: null,
    action: "open",
    phase: "build",
    step: "pytest",
    pull: null,
    ...extra,
  });

  it("renders api USD spend cleanly", async () => {
    app = mount(RunStateView, {
      target: document.body,
      props: {
        run: baseRun({ billing_mode: "api", cost_usd: 0.42, total_tokens: 12000 }),
        story: "core/api",
        canAct: true,
      },
    });
    await settle();
    expect($("[data-run-billing='api']")).not.toBeNull();
    expect(text("[data-run-billing-value]")).toBe("$0.42");
    expect(document.body.textContent).not.toContain("$0.0000");
  });

  it("renders calibrated subscription with token count, ~18% est. quota, and progress bar", async () => {
    app = mount(RunStateView, {
      target: document.body,
      props: {
        run: baseRun({
          billing_mode: "subscription",
          cost_usd: null,
          total_tokens: 42300,
          estimated_quota_used_pct: 18.2,
          calibration_samples: 4,
          confidence: "medium",
          window_tokens_used: 42300,
        }),
        story: "core/sub-cal",
        canAct: true,
      },
    });
    await settle();
    const el = $("[data-run-billing='subscription']")!;
    expect(el.dataset.runCalibrating).toBeUndefined();
    expect(text("[data-run-billing-value]")).toBe("42.3k tok · ~18% est. quota");
    expect($("[data-quota-bar]")!.getAttribute("aria-valuenow")).toBe("18");
    expect(el.textContent).toContain("medium");
    expect(document.body.textContent).not.toContain("$0.0000");
  });

  it("renders uncalibrated unseeded subscription (samples == 0) as calibrating without $0.0000", async () => {
    app = mount(RunStateView, {
      target: document.body,
      props: {
        run: baseRun({
          billing_mode: "subscription",
          cost_usd: null,
          total_tokens: 42300,
          estimated_quota_used_pct: null,
          calibration_samples: 0,
          confidence: "uncalibrated",
          window_tokens_used: 42300,
        }),
        story: "core/sub-uncal",
        canAct: true,
      },
    });
    await settle();
    const el = $("[data-run-billing='subscription']")!;
    expect(el.dataset.runCalibrating).toBe("true");
    expect(text("[data-run-billing-value]")).toBe("42.3k tok · calibrating");
    expect($("[data-quota-bar]")).toBeNull();
    expect(document.body.textContent).not.toContain("$");
  });

  it("renders local run as local · 18.1k tok with zero dollar signs", async () => {
    app = mount(RunStateView, {
      target: document.body,
      props: {
        run: baseRun({ billing_mode: "local", cost_usd: null, total_tokens: 18100 }),
        story: "core/local",
        canAct: true,
      },
    });
    await settle();
    expect($("[data-run-billing='local']")).not.toBeNull();
    expect(text("[data-run-billing-value]")).toBe("local · 18.1k tok");
    expect(document.body.textContent).not.toContain("$");
  });

  it("omits billing strip when run carries no billing telemetry", async () => {
    app = mount(RunStateView, {
      target: document.body,
      props: { run: baseRun({}), story: "core/legacy", canAct: true },
    });
    await settle();
    expect($("[data-run-billing]")).toBeNull();
  });
});

describe("WorkersPage.svelte fleet and quota billing-mode dashboard", () => {
  function fleetWithBilling(): Fleet {
    return {
      generated_at: NOW,
      sorties: [{ name: "p1", reachable: true, error: null }],
      workers: [
        baseWorker({
          busy: 3,
          jobs: [
            {
              identifier: "ONS-1",
              key: "core/api",
              label: "api",
              title: "API",
              sortie: "p1",
              worker: "p1",
              phase: "build",
              phase_text: "build",
              stage: "build",
              step: "tests",
              step_at: NOW - 10,
              started_at: NOW - 300,
              elapsed: 300,
              ends_at: NOW + 600,
              estimated: true,
              session_id: "s1",
              watchable: true,
              hold: null,
              pull: null,
              slot: 1,
              billing_mode: "api",
              cost_usd: 0.42,
              total_tokens: 12000,
            },
            {
              identifier: "ONS-2",
              key: "core/sub",
              label: "sub",
              title: "Sub",
              sortie: "p1",
              worker: "p1",
              phase: "build",
              phase_text: "build",
              stage: "build",
              step: "build",
              step_at: NOW - 10,
              started_at: NOW - 200,
              elapsed: 200,
              ends_at: NOW + 600,
              estimated: true,
              session_id: "s2",
              watchable: true,
              hold: null,
              pull: null,
              slot: 2,
              billing_mode: "subscription",
              cost_usd: null,
              total_tokens: 42300,
              estimated_quota_used_pct: 18.0,
              calibration_samples: 4,
              confidence: "medium",
              window_tokens_used: 42300,
            },
            {
              identifier: "ONS-3",
              key: "core/local",
              label: "local",
              title: "Local",
              sortie: "p1",
              worker: "p1",
              phase: "review",
              phase_text: "review",
              stage: "review",
              step: "diff",
              step_at: NOW - 10,
              started_at: NOW - 100,
              elapsed: 100,
              ends_at: NOW + 600,
              estimated: true,
              session_id: "s3",
              watchable: true,
              hold: null,
              pull: null,
              slot: 3,
              billing_mode: "local",
              cost_usd: null,
              total_tokens: 18100,
            },
          ],
        }),
      ],
      pulls: [],
    };
  }

  it("renders api USD, calibrated and calibrating subscription quotas, local tokens, null-safe sorting, and mode-aware overrides with zero $0.0000", async () => {
    const overrides: BudgetOverrideBody[] = [];
    app = mount(WorkersPage, {
      target: document.body,
      props: {
        fleet: fleetWithBilling(),
        slug: "core",
        egress: mixedEgress(),
        onoverride: async (body: BudgetOverrideBody) => {
          overrides.push(body);
          return null;
        },
      },
    });
    await settle();

    // Worker Jobs table billing cells
    expect(text("[data-job='ONS-1'] [data-job-billing='api']")).toBe("$0.42");
    expect(text("[data-job='ONS-2'] [data-job-billing='subscription']")).toBe("42.3k tok · ~18% est. quota");
    expect(text("[data-job='ONS-3'] [data-job-billing='local']")).toBe("local · 18.1k tok");

    // Billing mode summary strip
    expect(text("[data-billing-modes] [data-billing-mode='api'] [data-mode-value]")).toBe("$0.42");
    expect(text("[data-billing-modes] [data-billing-mode='subscription'] [data-mode-value]")).toBe("42.3k tok · ~18% est. quota");
    expect(text("[data-billing-modes] [data-billing-mode='local'] [data-mode-value]")).toBe("local · 18.1k tok");

    // Subscription quotas table: calibrated vs uncalibrated (samples == 0)
    const calRow = $("[data-subscription-quota='agy/work-pro/claude-sonnet-4']")!;
    expect(calRow.dataset.quotaCalibrating).toBeUndefined();
    expect(calRow.querySelector("[data-quota-usage]")!.textContent).toContain("42.3k tok · ~18% est. quota");
    expect(calRow.querySelector("[data-quota-bar]")!.getAttribute("aria-valuenow")).toBe("18");
    expect(calRow.textContent).toContain("medium");

    const uncalRow = $("[data-subscription-quota='agy/fresh-acct/gemini-2.5-pro']")!;
    expect(uncalRow.dataset.quotaCalibrating).toBe("true");
    expect(uncalRow.querySelector("[data-quota-usage]")!.textContent).toContain("42.3k tok · calibrating");
    expect(uncalRow.querySelector("[data-quota-bar]")).toBeNull();
    expect(uncalRow.textContent).toContain("uncalibrated");

    // By job table: null-safe sorting puts J-API ($0.42) first, then J-SUB-CAL / J-SUB-UNCAL (42.3k tok), then J-LOCAL (18.1k tok).
    const jobIds = $$("[data-egress-job]").map((tr) => tr.dataset.egressJob);
    expect(jobIds).toEqual(["J-API", "J-SUB-CAL", "J-SUB-UNCAL", "J-LOCAL"]);
    expect(text("[data-egress-job='J-API'] [data-usage-display]")).toBe("$0.42 / $5.00");
    expect(text("[data-egress-job='J-SUB-CAL'] [data-usage-display]")).toBe("42.3k tok · ~18% est. quota");
    expect(text("[data-egress-job='J-SUB-UNCAL'] [data-usage-display]")).toBe("42.3k tok · calibrating");
    expect(text("[data-egress-job='J-LOCAL'] [data-usage-display]")).toBe("local · 18.1k tok");

    // Zero fake $0.0000 anywhere on the page
    expect(document.body.textContent).not.toContain("$0.0000");

    // Mode-aware override buttons: USD for api, tokens for subscription/local
    $<HTMLButtonElement>("[data-egress-job='J-API'] [data-act='grant-budget']")!.click();
    await settle();
    $<HTMLButtonElement>("[data-egress-job='J-SUB-CAL'] [data-act='grant-budget']")!.click();
    await settle();
    expect(overrides[0]).toMatchObject({ job: "J-API", add_usd: 5 });
    expect(overrides[1]).toMatchObject({ job: "J-SUB-CAL", add_tokens: 100000 });
    expect(overrides[1].add_usd).toBeUndefined();
  });

  it("renders calibrating in the mode strip when all subscription quotas have samples == 0 and are unseeded", async () => {
    const egress: EgressUsage = {
      configured: false,
      acp_gateway_configured: true,
      billing_modes: {
        subscription: {
          billing_mode: "subscription",
          input_tokens: 35000,
          output_tokens: 7300,
          cache_read_tokens: 0,
          cache_write_tokens: 0,
          total_tokens: 42300,
          requests: 4,
          job_count: 1,
          cost_usd: null,
        },
      },
      subscription_quotas: [mixedQuotas()[1]],
      jobs: {},
      workstreams: {},
      overrides: [],
    };
    app = mount(WorkersPage, {
      target: document.body,
      props: { fleet: { generated_at: NOW, sorties: [], workers: [], pulls: [] }, slug: "core", egress },
    });
    await settle();
    expect(text("[data-billing-modes] [data-billing-mode='subscription'] [data-mode-value]")).toBe("42.3k tok · calibrating");
    expect(document.body.textContent).not.toContain("$");
  });

  it("falls back to fleet subscription_quotas and billing_modes when egress returns empty collections", async () => {
    const emptyEgress: EgressUsage = {
      configured: true,
      billing_modes: {},
      subscription_quotas: [],
      jobs: {},
      workstreams: {},
      overrides: [],
    };
    const fleet: Fleet = {
      generated_at: NOW,
      sorties: [],
      workers: [],
      pulls: [],
      billing_modes: {
        subscription: {
          billing_mode: "subscription",
          input_tokens: 35000,
          output_tokens: 7300,
          cache_read_tokens: 0,
          cache_write_tokens: 0,
          total_tokens: 42300,
          requests: 4,
          job_count: 1,
          cost_usd: null,
        },
      },
      subscription_quotas: [
        {
          provider: "agy",
          account: "seeded-zero",
          model: "claude-sonnet-4",
          billing_mode: "subscription",
          tokens_consumed_in_window: 42300,
          window_tokens_used: 42300,
          total_tokens: 42300,
          estimated_window_capacity_tokens: 235000,
          estimated_quota_used_pct: 18.0,
          calibration_samples: 0,
          confidence: "uncalibrated",
        },
      ],
    };
    app = mount(WorkersPage, {
      target: document.body,
      props: { fleet, slug: "core", egress: emptyEgress },
    });
    await settle();
    expect(text("[data-billing-modes] [data-billing-mode='subscription'] [data-mode-value]")).toBe("42.3k tok · ~18% est. quota");
    const seededRow = $("[data-subscription-quota='agy/seeded-zero/claude-sonnet-4']")!;
    expect(seededRow.dataset.quotaCalibrating).toBeUndefined();
    expect(seededRow.querySelector("[data-quota-usage]")!.textContent).toContain("42.3k tok · ~18% est. quota");
    expect(document.body.textContent).not.toContain("$0.0000");
  });
});
