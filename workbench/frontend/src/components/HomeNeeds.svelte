<script lang="ts">
  import { can } from "../lib/identity.svelte";
  import { graphHref } from "../lib/router";
  import {
    attentionGroupsOf,
    attentionKindLabel,
    plainTask,
    REASON_TEXT,
    slackText,
    slackWidth,
    type AttentionGroup,
    type AttentionInbox,
    type AttentionItem,
    type Column,
    type GoalsDrift,
    type NotReadyItem,
  } from "../lib/home";

  let {
    items,
    attentionInbox = null,
    goalsDrift = null,
    slug,
    marks,
    onapprove,
    onreject,
    oncancel,
    ongatedecide,
  }: {
    items: NotReadyItem[];
    /** Unified ranked Attention Inbox from CNPG attention_items. */
    attentionInbox?: AttentionInbox | null;
    /** goals.yaml <-> changes drift summary. */
    goalsDrift?: GoalsDrift | null;
    slug: string;
    marks: Set<string>;
    /** Approve a story via POST /api/v1/stories/{id}/approve; resolves to an error message, or null. */
    onapprove: (storyId: string, reason?: string) => Promise<string | null>;
    /** Reject a story via POST /api/v1/stories/{id}/reject; resolves to an error message, or null. */
    onreject?: (storyId: string, reason?: string) => Promise<string | null>;
    /** Cancel a story via POST /api/v1/stories/{id}/cancel; resolves to an error message, or null. */
    oncancel?: (storyId: string, reason?: string) => Promise<string | null>;
    /** Resolve a runtime HITL gate; resolves to an error message, or null. */
    ongatedecide?: (gateId: string, decision: "approve" | "reject", reason?: string) => Promise<string | null>;
  } = $props();

  const approver = $derived(can("approver"));
  const inboxGroups: AttentionGroup[] = $derived(attentionGroupsOf(attentionInbox));
  const inboxTotal = $derived(inboxGroups.reduce((acc, g) => acc + g.count, 0));
  const showInbox = $derived(inboxTotal > 0 || !!goalsDrift?.has_drift);

  const SHOWN = 5;
  const COLUMNS: { id: Column; title: string; hint: (n: NotReadyItem[]) => string }[] = [
    { id: "approve", title: "Approve", hint: (l) => `${l.length} · ${l.reduce((a, i) => a + (i.stories?.length ?? 1), 0)} stories` },
    { id: "spec", title: "Write a spec", hint: (l) => `${l.length} · plan in the graph` },
    { id: "operator", title: "Operator tasks", hint: (l) => `${l.length}` },
  ];

  const person = $derived(items.filter((i) => i.column !== null));
  const quiet = $derived(items.filter((i) => i.column === null));
  let expanded: Record<string, boolean> = $state({});
  let busy: string | null = $state(null);
  let errors: Record<string, string> = $state({});
  let gateBusy: string | null = $state(null);
  let gateErrors: Record<string, string> = $state({});
  let reasonFor: { key: string; op: "reject" | "cancel"; storyId: string } | null = $state(null);
  let reasonText = $state("");

  function href(i: NotReadyItem): string {
    const a = i.action;
    if (a.story) return graphHref(slug, { epic: a.story.split("/")[0], selected: a.story });
    if (i.kind === "story") return graphHref(slug, { epic: i.change ?? i.key.split("/")[0], selected: i.key });
    return graphHref(slug, { epic: a.epic ?? i.change ?? i.key, selected: a.epic ?? i.change ?? i.key });
  }

  function note(i: NotReadyItem): string {
    if (i.kind === "task") return [i.task?.change, i.task?.number ? `task ${i.task.number}` : null].filter(Boolean).join(" · ");
    if (i.kind === "change" && i.stories) return `${i.stories.map((k) => k.split("/").pop()).join(", ")} · reviewed together`;
    const parts = [i.change ?? i.key];
    if (i.reason === "waits_on_person" && i.task) parts.push(`waits on ${i.task.change} ${i.task.number ?? ""}`.trim());
    else if (i.after?.length) parts.push(`after ${i.after.map((k) => k.split("/").pop()).join(" and ")}`);
    else parts.push(REASON_TEXT[i.reason]);
    return parts.join(" · ");
  }

  const actionLabel = (i: NotReadyItem) =>
    i.action.kind === "approve"
      ? "Approve"
      : i.action.kind === "review"
        ? (i.stories ? `Review ${i.stories.length}` : "Review")
        : i.action.kind === "task"
          ? "Open task"
          : "Plan in graph";

  async function approveItem(i: NotReadyItem) {
    const ids = i.action.keys?.length ? i.action.keys : [i.story_id ?? i.key];
    busy = i.key;
    errors = { ...errors, [i.key]: "" };
    for (const id of ids) {
      const err = await onapprove(id);
      if (err) {
        errors = { ...errors, [i.key]: err };
        break;
      }
    }
    busy = null;
  }

  async function approveBatch(item: AttentionItem, storyIds: string[]) {
    gateBusy = item.id;
    gateErrors = { ...gateErrors, [item.id]: "" };
    for (const id of storyIds) {
      const err = await onapprove(id);
      if (err) {
        gateErrors = { ...gateErrors, [item.id]: err };
        break;
      }
    }
    gateBusy = null;
  }

  function startReason(key: string, op: "reject" | "cancel", storyId: string) {
    reasonFor = { key, op, storyId };
    reasonText = "";
  }

  async function submitReason(e: SubmitEvent) {
    e.preventDefault();
    if (!reasonFor) return;
    const { key, op, storyId } = reasonFor;
    const fn = op === "reject" ? onreject : oncancel;
    if (!fn) return;
    busy = key;
    errors = { ...errors, [key]: "" };
    const err = await fn(storyId, reasonText.trim() || undefined);
    if (err) errors = { ...errors, [key]: err };
    else reasonFor = null;
    busy = null;
  }

  async function decideGate(item: AttentionItem, decision: "approve" | "reject") {
    if (!ongatedecide || !item.gate_id) return;
    gateBusy = item.id;
    gateErrors = { ...gateErrors, [item.id]: "" };
    const err = await ongatedecide(item.gate_id, decision);
    if (err) gateErrors = { ...gateErrors, [item.id]: err };
    gateBusy = null;
  }

  function metaStrings(item: AttentionItem, key: string): string[] {
    const val = item.metadata?.[key];
    return Array.isArray(val) ? val.filter((v): v is string => typeof v === "string") : [];
  }

  function metaString(item: AttentionItem, key: string): string {
    const val = item.metadata?.[key];
    return typeof val === "string" ? val : "";
  }

  function metaNumber(item: AttentionItem, key: string): number | null {
    const val = item.metadata?.[key];
    return typeof val === "number" ? val : null;
  }

  type DriftLink = { goal: string; status: string; change: string };
  function metaDriftLinks(item: AttentionItem, key: string): DriftLink[] {
    const val = item.metadata?.[key];
    if (!Array.isArray(val)) return [];
    return val.filter((v): v is DriftLink => !!v && typeof v === "object" && typeof (v as DriftLink).change === "string");
  }
</script>

<section class="needs" aria-labelledby="needs-h">
  <div class="head">
    <h2 id="needs-h">Needs a person<span>by what you do · numbers rank all {person.length} by urgency</span></h2>
    <p class="legend">
      <span>Shorter bars are more urgent.</span>
      <span class="key"><i class="u-now"></i>blocking now</span>
      <span class="key"><i class="u-soon"></i>within 4 stories</span>
      <span class="key"><i class="u-later"></i>room to spare</span>
    </p>
  </div>

  <div class="cols">
    {#each COLUMNS as col (col.id)}
      {@const list = person.filter((i) => i.column === col.id)}
      {@const shown = expanded[col.id] ? list : list.slice(0, SHOWN)}
      <div class="col" data-column={col.id}>
        <div class="ch"><h3>{col.title}</h3><span>{col.hint(list)}</span></div>
        {#if !list.length}
          <p class="none">Nothing to {col.id === "approve" ? "approve" : col.id === "spec" ? "plan" : "do"}.</p>
        {/if}
        <ol>
          {#each shown as i (i.key)}
            <li class="item" class:hot={(i.rank ?? 99) <= 3} class:moved={marks.has(i.key) || (i.stories ?? []).some((k) => marks.has(k))} data-rank={i.rank} data-key={i.key}>
              <span class="rk" aria-label="Rank {i.rank}">{i.rank}</span>
              <div class="body">
                <a class="name" href={href(i)} title={i.kind === "story" ? `${i.key}: ${i.title}` : plainTask(i.title)}>{i.kind === "task" ? plainTask(i.title) : i.label}</a>
                <span class="note">{note(i)}</span>
                <span class="slack">
                  <span class="sbar" aria-hidden="true"><i class="u-{i.urgency}" style:width="{slackWidth(i.slack)}%"></i></span>
                  <span class="sl u-{i.urgency}-text">{slackText(i)}</span>
                  {#if i.reason === "metal_task"}<span class="kind-pill metal" data-task-kind="metal">[metal]</span>{/if}
                  {#if i.critical}<span class="crit">critical</span>{/if}
                  {#if marks.has(i.key)}<span class="upd">updated</span>{/if}
                </span>
                {#if reasonFor?.key === i.key}
                  <form class="reason-form" data-reason-form={reasonFor.op} onsubmit={submitReason}>
                    <input
                      type="text"
                      bind:value={reasonText}
                      placeholder={reasonFor.op === "reject" ? "Reason for rejecting (optional)" : "Reason for cancelling (optional)"}
                      aria-label="Decision reason"
                    />
                    <button type="submit" class="btn danger" disabled={busy === i.key}>
                      {reasonFor.op === "reject" ? "Confirm reject" : "Confirm cancel"}
                    </button>
                    <button type="button" class="btn" onclick={() => (reasonFor = null)}>Keep</button>
                  </form>
                {/if}
                {#if errors[i.key]}<span class="err" role="alert">{errors[i.key]}</span>{/if}
              </div>
              <div class="item-acts">
                {#if i.action.kind === "approve" && approver}
                  <button type="button" class="btn go" data-act="approve-story" disabled={busy === i.key} onclick={() => approveItem(i)}>
                    {busy === i.key ? "Approving…" : "Approve"}
                  </button>
                  {#if i.kind === "story" && onreject}
                    <button type="button" class="btn danger" data-act="reject-story" disabled={busy === i.key} onclick={() => startReason(i.key, "reject", i.story_id ?? i.key)}>
                      Reject
                    </button>
                  {/if}
                  {#if i.kind === "story" && oncancel}
                    <button type="button" class="btn" data-act="cancel-story" disabled={busy === i.key} onclick={() => startReason(i.key, "cancel", i.story_id ?? i.key)}>
                      Cancel
                    </button>
                  {/if}
                {:else}
                  <a class="btn" class:ink={i.action.kind === "task"} href={href(i)}>{actionLabel(i)}</a>
                {/if}
              </div>
            </li>
          {/each}
        </ol>
        {#if list.length > SHOWN}
          <button type="button" class="more" aria-expanded={!!expanded[col.id]} onclick={() => (expanded = { ...expanded, [col.id]: !expanded[col.id] })}>
            {expanded[col.id] ? "Show the top 5" : `Show all ${list.length}`}
          </button>
        {/if}
      </div>
    {/each}
  </div>

  {#if showInbox}
    <div class="att-inbox" data-attention-inbox role="region" aria-labelledby="att-inbox-h">
      <div class="ch">
        <h3 id="att-inbox-h">Attention Inbox</h3>
        <span>{inboxTotal} {inboxTotal === 1 ? "item" : "items"} across ranked groups</span>
      </div>
      <div class="att-groups">
        {#each inboxGroups as grp (grp.id)}
          <div class="att-group" data-inbox-group={grp.id} class:empty-group={grp.count === 0}>
            <div class="gh">
              <h4>{grp.title}</h4>
              <span class="gcount">{grp.count}</span>
            </div>
            {#if !grp.items.length}
              <p class="none">None pending.</p>
            {:else}
              <ol class="att-list">
                {#each grp.items as item (item.id)}
                  {@const change = metaString(item, "change")}
                  {@const stories = metaStrings(item, "stories")}
                  {@const uncheckedTasks = metaNumber(item, "unchecked_tasks")}
                  {@const taskLine = metaNumber(item, "line")}
                  {@const missingLinked = metaDriftLinks(item, "missing_linked_changes")}
                  {@const doneActive = metaDriftLinks(item, "done_goal_active_changes")}
                  {@const unlinkedChanges = metaStrings(item, "unlinked_changes")}
                  {@const driftError = metaString(item, "error")}
                  <li class="att-item" data-inbox-item={item.id} data-inbox-kind={item.kind} data-inbox-rank={item.rank ?? ""} data-severity={item.severity}>
                    <span class="rk" aria-label="Inbox rank {item.rank}">{item.rank ?? "·"}</span>
                    <div class="body">
                      <div class="att-head">
                        <span class="sev sev-{item.severity}" data-severity-badge={item.severity}>{item.severity}</span>
                        <span class="kind-pill {item.kind === 'metal_task' ? 'metal' : item.kind === 'operator_task' ? 'operator' : ''}" data-task-kind={item.kind === "metal_task" ? "metal" : item.kind === "operator_task" ? "operator" : undefined}>{attentionKindLabel(item.kind)}</span>
                        {#if change}
                          <a class="name" href={graphHref(slug, { epic: change, selected: change })}>{plainTask(item.title)}</a>
                        {:else if item.url}
                          <a class="name" href={item.url} target="_blank" rel="noreferrer">{plainTask(item.title)}</a>
                        {:else}
                          <span class="name">{plainTask(item.title)}</span>
                        {/if}
                      </div>
                      {#if item.summary}
                        <span class="att-summary">{plainTask(item.summary)}</span>
                      {/if}
                      <div class="att-meta">
                        {#if item.source}<span>source: {item.source}</span>{/if}
                        {#if item.workstream_id}<span>workstream: <code>{item.workstream_id}</code></span>{/if}
                        {#if item.environment}<span>env: {item.environment}</span>{/if}
                        {#if uncheckedTasks !== null}<span>{uncheckedTasks} unchecked {uncheckedTasks === 1 ? "task" : "tasks"}</span>{/if}
                        {#if taskLine !== null}<span>tasks.md:{taskLine}</span>{/if}
                        {#if item.url}<a class="ext" href={item.url} target="_blank" rel="noreferrer">Open link</a>{/if}
                      </div>

                      {#if item.kind === "draft_approval_batch"}
                        {#if stories.length}
                          <div class="story-chips">
                            {#each stories as sKey (sKey)}
                              <a class="story-chip" href={graphHref(slug, { epic: sKey.split("/")[0], selected: sKey })}>{sKey}</a>
                            {/each}
                          </div>
                          {#if approver}
                            <div class="gate-actions" data-batch-actions={item.id}>
                              <button type="button" class="btn go" data-act="approve-batch" disabled={gateBusy === item.id} onclick={() => approveBatch(item, stories)}>
                                {gateBusy === item.id ? "Approving…" : `Approve ${stories.length} ${stories.length === 1 ? "story" : "stories"}`}
                              </button>
                            </div>
                          {/if}
                        {/if}
                      {/if}

                      {#if item.kind === "goals_drift"}
                        <ul class="drift-list" data-goals-drift-details>
                          {#if driftError}<li>Parse error: {driftError}</li>{/if}
                          {#each missingLinked as d (`missing:${d.goal}:${d.change}`)}
                            <li>Missing linked change: goal <code>{d.goal}</code> ({d.status}) → <code>{d.change}</code></li>
                          {/each}
                          {#each doneActive as d (`done:${d.goal}:${d.change}`)}
                            <li>Done goal still active: goal <code>{d.goal}</code> → <a href={graphHref(slug, { epic: d.change, selected: d.change })}><code>{d.change}</code></a></li>
                          {/each}
                          {#each unlinkedChanges as c (`unlinked:${c}`)}
                            <li>Unlinked active change: <a href={graphHref(slug, { epic: c, selected: c })}><code>{c}</code></a></li>
                          {/each}
                        </ul>
                      {/if}

                      {#if item.decision_mode === "runtime_hitl" && item.gate_id && ongatedecide && approver}
                        <div class="gate-actions" data-gate-actions={item.gate_id}>
                          <button type="button" class="btn go" disabled={gateBusy === item.id} onclick={() => decideGate(item, "approve")}>
                            {gateBusy === item.id ? "Saving…" : "Approve gate"}
                          </button>
                          <button type="button" class="btn danger" disabled={gateBusy === item.id} onclick={() => decideGate(item, "reject")}>
                            Reject gate
                          </button>
                        </div>
                      {/if}
                      {#if gateErrors[item.id]}<span class="err" role="alert">{gateErrors[item.id]}</span>{/if}
                    </div>
                  </li>
                {/each}
              </ol>
            {/if}
          </div>
        {/each}
      </div>
    </div>
  {/if}

  {#if quiet.length}
    <p class="quiet" data-waits-on-work>{quiet.length} more {quiet.length === 1 ? "story waits" : "stories wait"} on work only: approved, with an unfinished blocker.</p>
  {/if}
</section>

<style>
  .head { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: 6px 24px; margin-bottom: 10px; }
  h2 { font-size: 15px; font-weight: 700; }
  h2 span { margin-left: 8px; font-size: 12px; font-weight: 600; color: var(--mute); }
  .legend { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 16px; font-size: 11.5px; color: var(--mute); }
  .key i { display: inline-block; width: 18px; height: 6px; margin-right: 6px; border-radius: 3px; vertical-align: 1px; }

  .cols { display: grid; grid-template-columns: 1.3fr 1fr 0.9fr; gap: 14px; align-items: start; }
  .col { min-width: 0; padding: 10px 14px 6px; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); }
  .ch { display: flex; justify-content: space-between; align-items: baseline; gap: 8px; padding-bottom: 8px; border-bottom: 1px solid var(--line); }
  .ch h3 { font-size: 14px; font-weight: 700; }
  .ch span { font-size: 11.5px; font-weight: 600; color: var(--mute); white-space: nowrap; }
  .none { padding: 12px 0; color: var(--mute); font-size: 12.5px; }
  ol { list-style: none; }
  .item { display: grid; grid-template-columns: 26px minmax(0, 1fr) auto; gap: 10px; align-items: center; padding: 8px 0; border-bottom: 1px solid var(--hair); }
  .item:last-child { border-bottom: 0; }
  .rk { width: 26px; height: 26px; display: grid; place-items: center; border: 1.5px solid var(--line); border-radius: 50%; color: var(--mute); font-size: 12px; font-weight: 700; font-variant-numeric: tabular-nums; }
  .item.hot .rk { border-color: var(--ink); background: var(--ink); color: #fff; }
  .body { min-width: 0; display: flex; flex-direction: column; gap: 1px; }
  .item-acts { display: flex; flex-wrap: wrap; gap: 4px; justify-content: flex-end; }
  .name {
    font-size: 12.5px; font-weight: 700; color: var(--ink); text-decoration: none; overflow-wrap: anywhere;
    display: -webkit-box; -webkit-line-clamp: 2; line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden;
  }
  .name:hover { text-decoration: underline; text-underline-offset: 3px; }
  .note { font-size: 11.5px; color: var(--mute); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .slack { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; margin-top: 4px; }
  .sbar { position: relative; flex: none; width: 96px; height: 8px; border-radius: 4px; background: var(--strip); overflow: hidden; }
  .sbar i { position: absolute; left: 0; top: 0; bottom: 0; border-radius: 4px; }
  .u-now { background: var(--alert); }
  .u-soon { background: var(--amber); }
  .u-later { background: var(--done); }
  .sl { font-size: 11px; font-weight: 700; white-space: nowrap; }
  .u-now-text { color: #8f241d; }
  .u-soon-text { color: var(--amber-ink); }
  .u-later-text { color: var(--done); }
  .crit, .upd { flex: none; width: max-content; padding: 0 5px; border-radius: var(--r-tag); font-size: 10.5px; font-weight: 700; line-height: 16px; }
  .crit { border: 1px solid #e9b8b3; background: #fbeceb; color: #8f241d; }
  .upd { border: 1px solid var(--amber); background: var(--amber-tint); color: var(--amber-ink); }
  .err { font-size: 11.5px; color: #8f241d; }
  .reason-form { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 6px; }
  .reason-form input { flex: 1 1 160px; height: 28px; padding: 0 8px; border: 1px solid var(--line); border-radius: var(--r-tag); font-size: 12px; background: #fff; }
  .btn { flex: none; height: 28px; padding: 0 10px; display: inline-flex; align-items: center; justify-content: center; border: 1px solid var(--line); border-radius: 7px; background: #fff; color: var(--ink); font-size: 12px; font-weight: 700; white-space: nowrap; text-decoration: none; }
  .btn:hover { background: var(--strip); }
  .btn.go { border-color: var(--done); background: var(--done); color: #fff; }
  .btn.go:hover { background: #255a3f; }
  .btn.ink { border-color: var(--ink); background: var(--ink); color: #fff; }
  .btn.ink:hover { background: #000; }
  .btn.danger { border-color: #e9b8b3; background: #fbeceb; color: #8f241d; }
  .btn.danger:hover { background: #f5dad7; }
  .btn:disabled { opacity: 0.6; cursor: progress; }
  .more { margin: 6px 0 4px; padding: 4px 0; font-size: 12px; font-weight: 600; color: var(--mute); text-decoration: underline; text-underline-offset: 3px; }
  .more:hover { color: var(--ink); }
  .quiet { margin-top: 10px; font-size: 12px; color: var(--mute); }
  .item.moved { animation: moved 1.4s ease-out 3; border-radius: 4px; }
  @keyframes moved { from { box-shadow: 0 0 0 0 rgba(201, 138, 26, 0.5); } to { box-shadow: 0 0 0 8px rgba(201, 138, 26, 0); } }

  .att-inbox { margin-top: 16px; padding: 12px 14px; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); }
  .att-groups { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 12px; margin-top: 10px; align-items: start; }
  .att-group { min-width: 0; padding: 10px 12px; border: 1px solid var(--hair); border-radius: var(--r-card); background: var(--paper); }
  .att-group.empty-group { opacity: 0.72; }
  .gh { display: flex; justify-content: space-between; align-items: baseline; gap: 8px; padding-bottom: 6px; border-bottom: 1px solid var(--hair); }
  .gh h4 { font-size: 12.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; color: var(--ink); }
  .gcount { font: 600 11px var(--font-mono); padding: 0 6px; border-radius: var(--r-pill); background: var(--strip); color: var(--mute); }
  .att-list { list-style: none; }
  .att-item { display: grid; grid-template-columns: 26px minmax(0, 1fr); gap: 10px; align-items: start; padding: 8px 0; border-bottom: 1px solid var(--hair); }
  .att-item:last-child { border-bottom: 0; }
  .att-head { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 6px; }
  .att-summary { font-size: 12px; color: var(--mute); margin-top: 2px; overflow-wrap: anywhere; }
  .att-meta { display: flex; flex-wrap: wrap; gap: 4px 10px; margin-top: 4px; font-size: 11px; color: var(--mute); }
  .att-meta code { font: 500 10.5px var(--font-mono); color: var(--ink); }
  .ext { color: var(--ink); font-weight: 600; text-decoration: underline; text-underline-offset: 2px; }
  .sev { padding: 0 6px; border-radius: var(--r-tag); font-size: 10px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; line-height: 16px; border: 1px solid var(--line); background: var(--strip); color: var(--mute); }
  .sev-critical { border-color: #e9b8b3; background: #fbeceb; color: #8f241d; }
  .sev-high { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .kind-pill { padding: 0 5px; border-radius: var(--r-tag); font: 600 10.5px/16px var(--font-mono); border: 1px solid var(--line); background: var(--strip); color: var(--ink); }
  .kind-pill.metal { border-color: #c7d3e3; background: #eef3fa; color: #24476e; }
  .kind-pill.operator { border-color: #ecd9a8; background: var(--amber-tint); color: var(--amber-ink); }
  .story-chips { display: flex; flex-wrap: wrap; gap: 4px; margin-top: 5px; }
  .story-chip { padding: 1px 6px; border: 1px solid var(--line); border-radius: var(--r-tag); background: #fff; font: 500 10.5px var(--font-mono); text-decoration: none; color: var(--ink); }
  .story-chip:hover { background: var(--strip); }
  .drift-list { margin: 6px 0 0 16px; font-size: 11.5px; color: var(--ink); display: flex; flex-direction: column; gap: 2px; }
  .drift-list code { font: 500 11px var(--font-mono); }
  .gate-actions { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 6px; }

  @media (max-width: 1100px) { .cols { grid-template-columns: 1fr 1fr; } }
  @media (max-width: 760px) { .cols { grid-template-columns: 1fr; } }
</style>
