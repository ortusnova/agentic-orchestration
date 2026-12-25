<script lang="ts">
  import type { Snippet } from "svelte";
  import {
    api,
    ApiError,
    isAuthExpiredError,
    isMfaRequiredError,
    type AOGoal,
    type BoundaryProposal,
    type ProviderConnection,
    type RemoteTask,
    type SpecPRSummary,
  } from "../lib/api";
  import { can, session } from "../lib/identity.svelte";
  import { renderMarkdown } from "../lib/markdown";
  import TopBar, { type Tab } from "./TopBar.svelte";

  /** Goals management, Remote Tasks, Spec PRs, Boundary Proposals, and Provider Auth controls. */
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

  let goals: AOGoal[] = $state([]);
  let remoteTasks: RemoteTask[] = $state([]);
  let specPrs: SpecPRSummary[] = $state([]);
  let proposals: BoundaryProposal[] = $state([]);
  let providers: ProviderConnection[] = $state([]);
  let loading = $state(true);
  let busy = $state(false);
  let error = $state("");
  let note = $state("");

  let reqSeq = 0;
  let lastScopeKey = "";

  // Goal creation & reprioritize form state
  let newGoalTitle = $state("");
  let newGoalDesc = $state("");
  let newGoalPriority = $state("50");
  let priorityDrafts: Record<string, string> = $state({});

  // Remote task dispatch form state
  let taskWorkclass = $state("research-spike");
  let taskTitle = $state("");
  let taskRepo = $state("");

  // Provider auth connect form state
  let connProvider = $state("");
  let connAccount = $state("");
  let connCredential = $state("");
  let connOptInAuto = $state(false);

  const canPlan = $derived(can("planner"));

  function describeError(err: unknown, fallback: string): string {
    if (isAuthExpiredError(err)) return "Your session expired. Sign in again to continue.";
    if (isMfaRequiredError(err)) return "This action requires MFA step-up authentication.";
    if (err instanceof ApiError && err.status === 403) return err.message || "You do not have permission for this action.";
    return err instanceof Error ? err.message : fallback;
  }

  function clearState() {
    goals = [];
    priorityDrafts = {};
    remoteTasks = [];
    specPrs = [];
    proposals = [];
    providers = [];
  }

  async function refresh() {
    const seq = ++reqSeq;
    const scopeKey = `${session.activeTenant}|${slug}`;
    if (scopeKey !== lastScopeKey) {
      lastScopeKey = scopeKey;
      clearState();
    }
    loading = true;
    error = "";

    const [gRes, rtRes, prRes, bpRes, paRes] = await Promise.allSettled([
      api.goals({ project: slug }),
      api.remoteTasks({ project: slug }),
      api.specPrs(slug),
      api.boundaryProposals(slug),
      api.authProviders(),
    ]);

    if (seq !== reqSeq) return;

    const failures: string[] = [];
    const recordFailure = (label: string, reason: unknown) => {
      if (isAuthExpiredError(reason)) {
        failures.push("Your session expired. Sign in again to continue.");
      } else {
        failures.push(`${label}: ${describeError(reason, "request failed")}`);
      }
    };

    if (gRes.status === "fulfilled") {
      goals = gRes.value.goals ?? [];
      const nextDrafts: Record<string, string> = {};
      for (const g of goals) nextDrafts[g.id] = String(g.priority ?? 50);
      priorityDrafts = nextDrafts;
    } else {
      goals = [];
      priorityDrafts = {};
      recordFailure("Goals", gRes.reason);
    }

    if (rtRes.status === "fulfilled") remoteTasks = rtRes.value.tasks ?? [];
    else { remoteTasks = []; recordFailure("Remote tasks", rtRes.reason); }

    if (prRes.status === "fulfilled") specPrs = prRes.value.pulls ?? [];
    else { specPrs = []; recordFailure("Spec PRs", prRes.reason); }

    if (bpRes.status === "fulfilled") proposals = bpRes.value.proposals ?? [];
    else { proposals = []; recordFailure("Boundary proposals", bpRes.reason); }

    if (paRes.status === "fulfilled") providers = paRes.value.providers ?? [];
    else { providers = []; recordFailure("Provider auth", paRes.reason); }

    error = [...new Set(failures)].join(" · ");
    loading = false;
  }

  $effect(() => {
    void slug;
    void session.activeTenant;
    refresh();
  });

  async function handleCreateGoal(e: SubmitEvent) {
    e.preventDefault();
    const title = newGoalTitle.trim();
    if (!title || busy) return;
    busy = true;
    error = "";
    note = "";
    try {
      const priority = Number.parseInt(newGoalPriority, 10);
      const res = await api.createGoal({
        title,
        description: newGoalDesc.trim() || undefined,
        priority: Number.isFinite(priority) ? priority : 50,
        project: slug,
      });
      goals = [res.goal, ...goals.filter((g) => g.id !== res.goal.id)];
      priorityDrafts = { ...priorityDrafts, [res.goal.id]: String(res.goal.priority) };
      newGoalTitle = "";
      newGoalDesc = "";
      note = `Created goal "${res.goal.title}".`;
    } catch (err) {
      error = describeError(err, "Could not create goal.");
    } finally {
      busy = false;
    }
  }

  async function toggleGoal(goal: AOGoal) {
    if (busy) return;
    busy = true;
    error = "";
    note = "";
    try {
      const res = goal.status === "paused"
        ? await api.resumeGoal(goal.id)
        : await api.pauseGoal(goal.id);
      goals = goals.map((g) => (g.id === goal.id ? res.goal : g));
      note = `${goal.status === "paused" ? "Resumed" : "Paused"} goal "${res.goal.title}".`;
    } catch (err) {
      error = describeError(err, "Could not update goal status.");
    } finally {
      busy = false;
    }
  }

  async function saveGoalPriority(goal: AOGoal) {
    if (busy) return;
    const priority = Number.parseInt(priorityDrafts[goal.id] ?? "", 10);
    if (!Number.isFinite(priority)) return;
    busy = true;
    error = "";
    note = "";
    try {
      const res = await api.reprioritizeGoal(goal.id, priority);
      goals = goals.map((g) => (g.id === goal.id ? res.goal : g));
      note = `Updated priority for "${res.goal.title}" to ${res.goal.priority}.`;
    } catch (err) {
      error = describeError(err, "Could not reprioritize goal.");
    } finally {
      busy = false;
    }
  }

  async function handleDispatchTask(e: SubmitEvent) {
    e.preventDefault();
    const title = taskTitle.trim();
    const workclass = taskWorkclass.trim();
    if (!title || !workclass || busy) return;
    busy = true;
    error = "";
    note = "";
    try {
      const created = await api.dispatchRemoteTask({
        workclass,
        title,
        repo: taskRepo.trim() || undefined,
        project: slug,
      });
      remoteTasks = [created, ...remoteTasks];
      taskTitle = "";
      note = `Dispatched remote task "${title}".`;
    } catch (err) {
      error = describeError(err, "Could not dispatch remote task.");
    } finally {
      busy = false;
    }
  }

  async function handleCancelTask(taskId: string) {
    if (!taskId || busy) return;
    busy = true;
    error = "";
    note = "";
    try {
      await api.cancelRemoteTask(taskId);
      remoteTasks = remoteTasks.map((t) =>
        (t.task_id || t.workstream_id || t.id) === taskId ? { ...t, status: "cancelled" } : t,
      );
      note = `Cancelled task ${taskId}.`;
    } catch (err) {
      error = describeError(err, "Could not cancel remote task.");
    } finally {
      busy = false;
    }
  }

  async function handleConnectProvider(e: SubmitEvent) {
    e.preventDefault();
    const provider = connProvider.trim().toLowerCase();
    if (!provider || busy) return;
    busy = true;
    error = "";
    note = "";
    const credential = connCredential;
    connCredential = "";
    try {
      await api.connectProvider({
        provider,
        account: connAccount.trim() || undefined,
        credential: credential || undefined,
        opt_in_autonomous: connOptInAuto,
      });
      connProvider = "";
      connAccount = "";
      connOptInAuto = false;
      note = `Connected provider ${provider}.`;
      const paRes = await api.authProviders();
      providers = paRes.providers ?? [];
    } catch (err) {
      error = describeError(err, "Could not connect provider.");
    } finally {
      busy = false;
    }
  }

  async function handleRevokeProvider(provider: string) {
    if (!provider || busy) return;
    busy = true;
    error = "";
    note = "";
    try {
      await api.revokeProvider(provider);
      note = `Revoked provider ${provider}.`;
      const paRes = await api.authProviders();
      providers = paRes.providers ?? [];
    } catch (err) {
      error = describeError(err, "Could not revoke provider.");
    } finally {
      busy = false;
    }
  }
</script>

<TopBar crumbs={[{ label: "Projects", href: "#/" }, { label: projectName || slug, href: `#/p/${encodeURIComponent(slug)}` }, { label: "Operations" }]} {tabs}>
  <button type="button" class="top-btn" onclick={refresh} disabled={loading}>
    {loading ? "Refreshing…" : "Refresh"}
  </button>
  {#if actions}{@render actions()}{/if}
</TopBar>

<main class="ops-page" aria-label="Goals, workstreams, reviews, and provider auth">
  {#if error}<p class="band alert" role="alert">{error}</p>{/if}
  {#if note}<p class="band ok" role="status">{note}</p>{/if}

  <div class="grid">
    <!-- Goals management -->
    <section class="card" data-section="goals">
      <header class="card-head">
        <h2>Goals</h2>
        <span class="count">{goals.length}</span>
      </header>
      {#if canPlan}
        <form class="inline-form" onsubmit={handleCreateGoal} data-goal-create>
          <input type="text" bind:value={newGoalTitle} placeholder="Goal title" aria-label="Goal title" required />
          <input type="text" bind:value={newGoalDesc} placeholder="Description (optional)" aria-label="Goal description" />
          <input type="number" bind:value={newGoalPriority} aria-label="Goal priority" min="0" max="100" class="num" />
          <button type="submit" class="primary" disabled={busy || !newGoalTitle.trim()}>Create goal</button>
        </form>
      {/if}
      {#if !goals.length}
        <p class="empty">{loading ? "Loading goals…" : "No goals for this project yet."}</p>
      {:else}
        <ul class="list">
          {#each goals as g (g.id)}
            <li data-goal-id={g.id}>
              <div class="row-top">
                <b>{g.title}</b>
                <span class="pill" class:paused={g.status === "paused"}>{g.status}</span>
              </div>
              {#if g.description}<p class="desc">{g.description}</p>{/if}
              <div class="controls">
                <label class="prio-label">
                  Priority
                  <input
                    type="number"
                    class="num"
                    aria-label="Priority for {g.title}"
                    bind:value={priorityDrafts[g.id]}
                    min="0"
                    max="100"
                  />
                </label>
                <button type="button" class="ghost" data-act="reprioritize" disabled={busy} onclick={() => saveGoalPriority(g)}>
                  Reprioritize
                </button>
                <button type="button" class="ghost" data-act={g.status === "paused" ? "resume" : "pause"} disabled={busy} onclick={() => toggleGoal(g)}>
                  {g.status === "paused" ? "Resume" : "Pause"}
                </button>
              </div>
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <!-- Remote Tasks / Workstreams -->
    <section class="card" data-section="remote-tasks">
      <header class="card-head">
        <h2>Workstreams &amp; Remote Tasks</h2>
        <span class="count">{remoteTasks.length}</span>
      </header>
      <form class="inline-form" onsubmit={handleDispatchTask} data-task-dispatch>
        <input type="text" bind:value={taskTitle} placeholder="Task title" aria-label="Remote task title" required />
        <input type="text" bind:value={taskWorkclass} placeholder="WorkClass" aria-label="Remote task workclass" required />
        <input type="text" bind:value={taskRepo} placeholder="Repository (optional)" aria-label="Remote task repository" />
        <button type="submit" class="primary" disabled={busy || !taskTitle.trim() || !taskWorkclass.trim()}>Dispatch</button>
      </form>
      {#if !remoteTasks.length}
        <p class="empty">{loading ? "Loading remote tasks…" : "No remote tasks recorded."}</p>
      {:else}
        <ul class="list">
          {#each remoteTasks as t (t.task_id || t.workstream_id || t.id)}
            {@const tid = t.task_id || t.workstream_id || t.id || ""}
            <li data-remote-task={tid}>
              <div class="row-top">
                <b>{t.title || tid}</b>
                <span class="pill">{t.status}</span>
              </div>
              <p class="meta">
                <code>{tid}</code>
                {#if t.workclass_id} · {t.workclass_id}{/if}
                {#if t.repository} · {t.repository}{/if}
              </p>
              {#if t.status !== "cancelled" && t.status !== "completed" && t.status !== "failed"}
                <div class="controls">
                  <button type="button" class="ghost danger" data-act="cancel-task" disabled={busy} onclick={() => handleCancelTask(tid)}>
                    Cancel
                  </button>
                </div>
              {/if}
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <!-- Spec PRs & Boundary Proposals -->
    <section class="card" data-section="reviews">
      <header class="card-head">
        <h2>Spec PRs &amp; Boundary Proposals</h2>
        <span class="count">{specPrs.length} PRs · {proposals.length} proposals</span>
      </header>

      <h3>Boundary proposals (Stage 1)</h3>
      {#if !proposals.length}
        <p class="empty">No pending Stage 1 boundary proposals.</p>
      {:else}
        <ul class="list">
          {#each proposals as bp (bp.attention_item_id)}
            <li data-boundary-proposal={bp.attention_item_id}>
              <div class="row-top">
                <b>
                  {#if bp.pr_url}
                    <a href={bp.pr_url} target="_blank" rel="noopener noreferrer">
                      PR #{bp.pr_number || bp.attention_item_id}
                    </a>
                  {:else}
                    {bp.attention_item_id}
                  {/if}
                </b>
                {#if bp.breaking_change}<span class="pill warn">breaking</span>{/if}
              </div>
              <p class="meta">
                {#if bp.work_class}<code>{bp.work_class}</code> · {/if}
                {bp.touched_proposal_paths.length} protected paths · {bp.waiting_story_ids.length} waiting Stage 2 stories
                {#if bp.forge_merge_required} · forge CODEOWNERS merge required{/if}
              </p>
              {#if bp.boundary_diff_summary}
                <div class="md">{@html renderMarkdown(bp.boundary_diff_summary)}</div>
              {/if}
            </li>
          {/each}
        </ul>
      {/if}

      <h3>Open spec PRs</h3>
      {#if !specPrs.length}
        <p class="empty">No open specification pull requests.</p>
      {:else}
        <ul class="list">
          {#each specPrs as pr (pr.number)}
            <li data-spec-pr={pr.number}>
              <div class="row-top">
                <a href={pr.url} target="_blank" rel="noopener noreferrer">#{pr.number} {pr.title}</a>
                {#if pr.has_breakdown}<span class="pill">breakdown</span>{/if}
              </div>
              <p class="meta">{pr.author} · {pr.head_branch} → {pr.base_branch}</p>
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <!-- Provider Auth -->
    <section class="card" data-section="provider-auth">
      <header class="card-head">
        <h2>Provider Auth</h2>
        <span class="count">{providers.length}</span>
      </header>
      <form class="inline-form" onsubmit={handleConnectProvider} data-provider-connect>
        <input type="text" bind:value={connProvider} placeholder="Provider (e.g. anthropic)" aria-label="Provider slug" required />
        <input type="text" bind:value={connAccount} placeholder="Account label (optional)" aria-label="Provider account" />
        <input type="password" bind:value={connCredential} placeholder="API key / token" aria-label="Provider credential" autocomplete="off" />
        <label class="chk">
          <input type="checkbox" bind:checked={connOptInAuto} />
          Allow autonomous runs
        </label>
        <button type="submit" class="primary" disabled={busy || !connProvider.trim()}>Connect</button>
      </form>
      {#if !providers.length}
        <p class="empty">{loading ? "Loading providers…" : "No personal provider connections configured."}</p>
      {:else}
        <ul class="list">
          {#each providers as p (p.provider)}
            <li data-provider={p.provider}>
              <div class="row-top">
                <b>{p.provider}{#if p.account} ({p.account}){/if}</b>
                <span class="pill" class:paused={p.status !== "connected"}>{p.status}</span>
              </div>
              <div class="controls">
                {#if p.status === "connected"}
                  <button type="button" class="ghost danger" data-act="revoke-provider" disabled={busy} onclick={() => handleRevokeProvider(p.provider)}>
                    Revoke
                  </button>
                {/if}
              </div>
            </li>
          {/each}
        </ul>
      {/if}
    </section>
  </div>
</main>

<style>
  .top-btn { height: 28px; padding: 0 10px; border-radius: var(--r-button); background: var(--ink-raised); color: #fff; font-size: 12px; font-weight: 600; border: 1px solid rgba(255, 255, 255, 0.2); }
  .ops-page { flex: 1 1 0; min-height: 0; overflow: auto; padding: var(--s-panel) var(--s-gutter) 48px; background: var(--paper); display: flex; flex-direction: column; gap: 16px; }
  .band { padding: 10px 14px; border-radius: var(--r-card); font-size: 13px; }
  .band.alert { background: #fdf2f2; border: 1px solid #f2c4c4; color: var(--alert); }
  .band.ok { background: var(--done-tint); border: 1px solid #bcd6c6; color: var(--done); }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; }
  .card { background: var(--panel); border: 1px solid var(--line); border-radius: var(--r-card); padding: 16px; display: flex; flex-direction: column; gap: 12px; }
  .card-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; border-bottom: 1px solid var(--hair); padding-bottom: 8px; }
  .card-head h2 { font-size: 15px; font-weight: 700; }
  h3 { font-size: 11px; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase; color: var(--mute); }
  .count { font: 600 11.5px var(--font-mono); color: var(--mute); }
  .inline-form { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }
  .inline-form input[type="text"], .inline-form input[type="password"], .inline-form input[type="number"] {
    flex: 1 1 130px; height: 32px; padding: 0 8px; border: 1px solid var(--line); border-radius: var(--r-button); background: #fff; font-size: 12.5px;
  }
  .inline-form input.num, .controls input.num { flex: 0 0 72px; width: 72px; height: 30px; padding: 0 6px; border: 1px solid var(--line); border-radius: var(--r-button); background: #fff; font-size: 12px; }
  .chk { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; color: var(--mute); }
  .list { list-style: none; display: flex; flex-direction: column; gap: 8px; }
  .list li { padding: 10px; border: 1px solid var(--hair); border-radius: var(--r-card); background: var(--strip); display: flex; flex-direction: column; gap: 6px; }
  .row-top { display: flex; align-items: center; justify-content: space-between; gap: 8px; font-size: 13px; }
  .row-top a { color: var(--ink); font-weight: 600; text-decoration: underline; text-underline-offset: 2px; }
  .meta { font: 500 11.5px var(--font-mono); color: var(--mute); }
  .desc, .md { font-size: 12.5px; color: var(--ink); }
  .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; }
  .prio-label { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; color: var(--mute); }
  .pill { font: 600 10.5px var(--font-mono); padding: 2px 7px; border-radius: var(--r-pill); background: var(--done-tint); color: var(--done); }
  .pill.paused { background: var(--amber-tint, #fff8e6); color: var(--amber-ink, #6e4800); }
  .pill.warn { background: #fdf2f2; color: var(--alert); }
  .primary { height: 32px; padding: 0 12px; border-radius: var(--r-button); background: var(--ink); color: #fff; font-size: 12px; font-weight: 700; }
  .primary:disabled { opacity: 0.45; cursor: default; }
  .ghost { height: 30px; padding: 0 10px; border-radius: var(--r-button); background: #fff; border: 1px solid var(--line); font-size: 12px; font-weight: 600; }
  .ghost.danger { color: var(--alert); border-color: #e9b8b3; }
  .empty { color: var(--mute); font-size: 13px; }
</style>
