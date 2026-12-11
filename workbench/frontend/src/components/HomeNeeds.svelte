<script lang="ts">
  import { can } from "../lib/identity.svelte";
  import { graphHref } from "../lib/router";
  import {
    attentionGroupsOf, attentionKindLabel, eventText, plainTask, REASON_TEXT, slackText, slackWidth,
    type AttentionGroup, type AttentionInbox, type AttentionItem, type Column, type ExpiredHold,
    type GoalsDrift, type HomeFault, type HomeNotification, type HomeQuestion, type NotReadyItem,
  } from "../lib/home";
  import FaultBox from "./FaultBox.svelte";
  import QuestionBox from "./QuestionBox.svelte";

  let {
    items, questions = [], faults = [], expiredHolds = [], notifications = [],
    attentionInbox = null, goalsDrift = null,
    slug, marks, onapprove, onanswer, onreplace, onfaultdone, onseen, ongatedecide,
  }: {
    items: NotReadyItem[];
    /** The open questions of parked stories, ranked first. */
    questions?: HomeQuestion[];
    /** The platform faults only a person can clear, ranked with the questions. */
    faults?: HomeFault[];
    /** The stories whose supervisor lease ran out, ranked after the questions. */
    expiredHolds?: ExpiredHold[];
    /** What the Sorties' notifications sent: unread ones first. */
    notifications?: HomeNotification[];
    /** Unified ranked Attention Inbox from CNPG ``attention_items`` and ``planlib next``. */
    attentionInbox?: AttentionInbox | null;
    /** ``goals.yaml`` <-> ``changes`` drift summary. */
    goalsDrift?: GoalsDrift | null;
    /** A person saw these notifications; resolves to an error message, or null. */
    onseen?: (ids: number[]) => Promise<string | null>;
    slug: string;
    marks: Set<string>;
    /** Approve stories; resolves to an error message, or null. */
    onapprove: (keys: string[]) => Promise<string | null>;
    /** Answer a parked story's question; resolves to an error message, or null. */
    onanswer: (key: string, text: string) => Promise<string | null>;
    /** Confirm a replacement's supersede; resolves to an error message, or null. */
    onreplace?: (replacement: string) => Promise<string | null>;
    /** Mark a platform fault's action done, so Sortie checks it again at once; resolves to an error message, or null. */
    onfaultdone?: (id: string) => Promise<string | null>;
    /** Resolve a runtime HITL gate; resolves to an error message, or null. */
    ongatedecide?: (gateId: string, decision: "approve" | "reject", reason?: string) => Promise<string | null>;
  } = $props();

  // The questions and the platform faults, in one ranked list.
  const asks = $derived(
    [...questions.map((q) => ({ kind: "question" as const, rank: q.rank, id: q.key, q })),
      ...faults.map((f) => ({ kind: "fault" as const, rank: f.rank, id: f.id, f }))].sort((a, b) => a.rank - b.rank),
  );

  const inboxGroups: AttentionGroup[] = $derived(attentionGroupsOf(attentionInbox));
  const inboxTotal = $derived(inboxGroups.reduce((acc, g) => acc + g.count, 0));
  const showInbox = $derived(inboxTotal > 0 || !!goalsDrift?.has_drift);

  // A column shows this many items until a person asks for all of them.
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
  let copiedKey: string | null = $state(null);

  function href(i: NotReadyItem): string {
    const a = i.action;
    if (a.story) return graphHref(slug, { epic: a.story.split("/")[0], selected: a.story });
    if (i.kind === "story") return graphHref(slug, { epic: i.change ?? i.key.split("/")[0], selected: i.key });
    return graphHref(slug, { epic: a.epic ?? i.change ?? i.key, selected: a.epic ?? i.change ?? i.key });
  }

  function note(i: NotReadyItem): string {
    if (i.kind === "task") return [i.task?.change, i.task?.number ? `task ${i.task.number}` : null].filter(Boolean).join(" · ");
    // A grouped row names its stories, so each one can be found in the list.
    if (i.kind === "change" && i.stories) return `${i.stories.map((k) => k.split("/").pop()).join(", ")} · reviewed together`;
    const parts = [i.change ?? i.key];
    if (i.reason === "waits_on_person" && i.task) parts.push(`waits on ${i.task.change} ${i.task.number ?? ""}`.trim());
    else if (i.after?.length) parts.push(`after ${i.after.map((k) => k.split("/").pop()).join(" and ")}`);
    else parts.push(REASON_TEXT[i.reason]);
    return parts.join(" · ");
  }

  const actionLabel = (i: NotReadyItem) =>
    i.action.kind === "approve" ? "Approve"
      : i.action.kind === "review" ? (i.stories ? `Review ${i.stories.length}` : "Review")
      : i.action.kind === "task" ? "Open task" : "Plan in graph";

  const unread = $derived(notifications.filter((n) => n.unread));
  let seeing = $state(false);
  let seenError = $state("");
  async function see(ids: number[]) {
    if (!onseen || !ids.length) return;
    seeing = true;
    seenError = (await onseen(ids)) ?? "";
    seeing = false;
  }
  const when = (t: number) => new Date(t * 1000).toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
  /** What the notification says: the agent's words first, such as its question. */
  const said = (n: HomeNotification) => (n.agent_text || n.body || n.title).trim();

  async function approve(i: NotReadyItem) {
    busy = i.key;
    errors = { ...errors, [i.key]: "" };
    const err = await onapprove(i.action.keys ?? [i.key]);
    if (err) errors = { ...errors, [i.key]: err };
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

  async function copyCommand(id: string, text: string) {
    try {
      await navigator.clipboard?.writeText(text);
    } catch {
      // Clipboard may be unavailable in non-HTTPS or headless test contexts.
    }
    copiedKey = id;
    setTimeout(() => { if (copiedKey === id) copiedKey = null; }, 1600);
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
    <h2 id="needs-h">Needs a person<span>by what you do · numbers rank all {questions.length + faults.length + expiredHolds.length + person.length} by urgency</span></h2>
    <p class="legend">
      <span>The bar is the time before an item holds agents up, in stories until estimates exist. Shorter is more urgent.</span>
      <span class="key"><i class="u-now"></i>blocking now</span>
      <span class="key"><i class="u-soon"></i>within 4 stories</span>
      <span class="key"><i class="u-later"></i>room to spare</span>
    </p>
  </div>
  {#if notifications.length}
    <div class="inbox" data-notifications role="region" aria-labelledby="inbox-h">
      <div class="ch">
        <h3 id="inbox-h">From Sortie</h3>
        <span>{unread.length} unread · {notifications.length} shown</span>
        {#if onseen && unread.length > 1}
          <button type="button" class="more" disabled={seeing} onclick={() => see(unread.map((n) => n.id))}>Mark all seen</button>
        {/if}
      </div>
      {#if seenError}<p class="err" role="alert">{seenError}</p>{/if}
      <ol>
        {#each notifications as n (n.id)}
          <li class="note-item" class:unread={n.unread} data-notification={n.id} data-event={n.event_type} data-unread={n.unread}>
            <span class="dot" aria-label={n.unread ? "Unread" : "Seen"}></span>
            <div class="body">
              <span class="line">
                <a class="name" href={graphHref(slug, { epic: n.story.change, selected: n.story.key })} title="{n.story.key}: {n.story.title}">{n.story.label}</a>
                <span class="what">{n.identifier} {eventText(n)}{n.host ? ` on ${n.host}'s Sortie` : ""}</span>
                {#if n.again}<span class="upd">still open after 4 hours</span>{:else if n.unread}<span class="upd">unread</span>{/if}
              </span>
              <span class="said">{said(n)}</span>
              <span class="note">
                {when(n.sent_at)}{#if n.question} · answer it under Answer{/if}{#if n.escalation?.url} · <a href={n.escalation.url} target="_blank" rel="noreferrer">open the session</a>{/if}{#if !n.unread && n.seen_by} · seen by {n.seen_by}{/if}
              </span>
            </div>
            {#if n.unread && onseen}
              <button type="button" class="btn" disabled={seeing} onclick={() => see([n.id])}>Seen</button>
            {/if}
          </li>
        {/each}
      </ol>
    </div>
  {/if}
  <div class="cols">
    <div class="col" data-column="answer">
      <div class="ch"><h3>Answer</h3><span>{asks.length} · {asks.length === 1 ? "an agent waits" : "agents wait"}</span></div>
      {#if !asks.length && !expiredHolds.length}
        <p class="none">No agent waits on an answer.</p>
      {/if}
      <ol>
        {#each asks as a (a.kind + a.id)}
          {#if a.kind === "question"}
            {@const q = a.q}
            <li class="item q hot" class:moved={marks.has(q.key)} data-rank={q.rank} data-key={q.key}>
              <span class="rk" aria-label="Rank {q.rank}">{q.rank}</span>
              <div class="body">
                <a class="name" href={graphHref(slug, { epic: q.change, selected: q.key })} title="{q.key}: {q.title}">{q.label}</a>
                <span class="note">{[q.identifier, q.title].join(" · ")}</span>
                <QuestionBox question={q} story={q.key} canAnswer={can("approver")} onanswer={(text) => onanswer(q.key, text)}
                  replacedBy={q.replaced_by ?? null} onreplace={onreplace && q.replaced_by ? () => onreplace(q.replaced_by!.key) : undefined} />
              </div>
            </li>
          {:else}
            {@const f = a.f}
            <li class="item q hot" class:moved={f.keys.some((k) => marks.has(k))} data-rank={f.rank} data-key={f.key} data-platform-fault={f.id}>
              <span class="rk" aria-label="Rank {f.rank}">{f.rank}</span>
              <div class="body">
                <span class="name">Platform fault</span>
                <span class="note">{f.stories.length} {f.stories.length === 1 ? "story" : "stories"} held · {f.sortie}</span>
                <FaultBox fault={f} {slug} canAct={can("approver")} ondone={() => (onfaultdone ? onfaultdone(f.id) : Promise.resolve("This page cannot mark a fault done."))} />
              </div>
            </li>
          {/if}
        {/each}
        {#each expiredHolds as h (h.key)}
          <li class="item q hot" class:moved={marks.has(h.key)} data-rank={h.rank} data-key={h.key} data-expired-hold={h.identifier}>
            <span class="rk" aria-label="Rank {h.rank}">{h.rank}</span>
            <div class="body">
              <a class="name" href={graphHref(slug, { epic: h.change, selected: h.key })} title="{h.key}: {h.title}">{h.label}</a>
              <span class="note">{[h.identifier, h.title].join(" · ")}</span>
              <p class="expired" data-expired-text>{h.text.charAt(0).toUpperCase() + h.text.slice(1)}. Release the hold in Sortie, or ask the supervisor to renew it.</p>
            </div>
          </li>
        {/each}
      </ol>
    </div>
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
                {#if i.action.kind === "handoff" && (i.decision_command || i.action.command)}
                  {@const cmd = i.decision_command ?? i.action.command ?? ""}
                  {@const approveStoriesCmd = i.approve_stories_command ?? i.action.approve_stories_command ?? ""}
                  <div class="handoff" data-handoff="signed_git">
                    <span class="handoff-note">Signed Git decision (YubiKey)</span>
                    <div class="cmd-row">
                      <code data-decide-command>{cmd}</code>
                      <button type="button" class="copy-btn" onclick={() => copyCommand(`nr:${i.key}:decide`, cmd)}>{copiedKey === `nr:${i.key}:decide` ? "Copied" : "Copy"}</button>
                    </div>
                    {#if approveStoriesCmd}
                      <div class="cmd-row">
                        <code data-approve-stories-command>{approveStoriesCmd}</code>
                        <button type="button" class="copy-btn" onclick={() => copyCommand(`nr:${i.key}:as`, approveStoriesCmd)}>{copiedKey === `nr:${i.key}:as` ? "Copied" : "Copy"}</button>
                      </div>
                    {/if}
                  </div>
                {/if}
                {#if errors[i.key]}<span class="err" role="alert">{errors[i.key]}</span>{/if}
              </div>
              {#if i.action.kind === "approve"}
                <button type="button" class="btn go" disabled={busy === i.key} onclick={() => approve(i)}>{busy === i.key ? "Approving…" : "Approve"}</button>
              {:else if i.action.kind === "handoff"}
                <a class="btn" href={href(i)}>Inspect</a>
              {:else}
                <a class="btn" class:ink={i.action.kind === "task"} href={href(i)}>{actionLabel(i)}</a>
              {/if}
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
                  {@const milestones = metaStrings(item, "milestones")}
                  {@const approveStoriesCmd = metaString(item, "approve_stories_command")}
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
                        {#if milestones.length}<span>milestones: {milestones.join(", ")}</span>{/if}
                        {#if item.url}<a class="ext" href={item.url} target="_blank" rel="noreferrer">Open link</a>{/if}
                      </div>

                      {#if item.kind === "draft_approval_batch"}
                        {#if stories.length}
                          <div class="story-chips">
                            {#each stories as sKey (sKey)}
                              <a class="story-chip" href={graphHref(slug, { epic: sKey.split("/")[0], selected: sKey })}>{sKey}</a>
                            {/each}
                          </div>
                        {/if}
                        <div class="handoff" data-handoff="signed_git">
                          <span class="handoff-note">YubiKey signed Git handoff (read-only)</span>
                          {#if item.decision_command}
                            <div class="cmd-row">
                              <code data-decide-command>{item.decision_command}</code>
                              <button type="button" class="copy-btn" onclick={() => copyCommand(`${item.id}:decide`, item.decision_command)}>{copiedKey === `${item.id}:decide` ? "Copied" : "Copy"}</button>
                            </div>
                          {/if}
                          {#if approveStoriesCmd}
                            <div class="cmd-row">
                              <code data-approve-stories-command>{approveStoriesCmd}</code>
                              <button type="button" class="copy-btn" onclick={() => copyCommand(`${item.id}:as`, approveStoriesCmd)}>{copiedKey === `${item.id}:as` ? "Copied" : "Copy"}</button>
                            </div>
                          {/if}
                        </div>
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

                      {#if item.decision_mode === "runtime_hitl" && item.gate_id && ongatedecide && can("approver")}
                        <div class="gate-actions" data-gate-actions={item.gate_id}>
                          <button type="button" class="btn go" disabled={gateBusy === item.id} onclick={() => decideGate(item, "approve")}>
                            {gateBusy === item.id ? "Saving…" : "Approve gate"}
                          </button>
                          <button type="button" class="btn danger" disabled={gateBusy === item.id} onclick={() => decideGate(item, "reject")}>
                            Reject gate
                          </button>
                        </div>
                        {#if gateErrors[item.id]}<span class="err" role="alert">{gateErrors[item.id]}</span>{/if}
                      {/if}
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
  .legend > span:first-child { max-width: 62ch; }
  .key i { display: inline-block; width: 18px; height: 6px; margin-right: 6px; border-radius: 3px; vertical-align: 1px; }

  .cols { display: grid; grid-template-columns: 1.4fr 1.1fr 1fr 0.9fr; gap: 14px; align-items: start; }
  .col { min-width: 0; padding: 10px 14px 6px; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); }
  .ch { display: flex; justify-content: space-between; align-items: baseline; gap: 8px; padding-bottom: 8px; border-bottom: 1px solid var(--line); }
  .ch h3 { font-size: 14px; font-weight: 700; }
  .ch span { font-size: 11.5px; font-weight: 600; color: var(--mute); white-space: nowrap; }
  .none { padding: 12px 0; color: var(--mute); font-size: 12.5px; }
  ol { list-style: none; }
  .item { display: grid; grid-template-columns: 26px minmax(0, 1fr) auto; gap: 10px; align-items: center; padding: 8px 0; border-bottom: 1px solid var(--hair); }
  .item:last-child { border-bottom: 0; }
  .item.q { grid-template-columns: 26px minmax(0, 1fr); align-items: start; }
  .item.q .body { gap: 4px; }
  .rk { width: 26px; height: 26px; display: grid; place-items: center; border: 1.5px solid var(--line); border-radius: 50%; color: var(--mute); font-size: 12px; font-weight: 700; font-variant-numeric: tabular-nums; }
  .item.hot .rk { border-color: var(--ink); background: var(--ink); color: #fff; }
  .body { min-width: 0; display: flex; flex-direction: column; gap: 1px; }
  /* Change names are long and hyphenated: break at the hyphens, at most two lines. */
  .name {
    font-size: 12.5px; font-weight: 700; color: var(--ink); text-decoration: none; overflow-wrap: anywhere;
    display: -webkit-box; -webkit-line-clamp: 2; line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden;
  }
  .name:hover { text-decoration: underline; text-underline-offset: 3px; }
  .note { font-size: 11.5px; color: var(--mute); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .expired { margin-top: 4px; font-size: 12.5px; color: #6f1c16; overflow-wrap: anywhere; }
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
  .btn { flex: none; height: 28px; padding: 0 12px; display: inline-flex; align-items: center; justify-content: center; border: 1px solid var(--line); border-radius: 7px; background: #fff; color: var(--ink); font-size: 12px; font-weight: 700; white-space: nowrap; text-decoration: none; }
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
  .inbox { margin-bottom: 14px; padding: 10px 14px 6px; border: 1px solid var(--line); border-radius: var(--r-well); background: var(--panel); }
  .inbox .ch { justify-content: flex-start; }
  .inbox .ch .more { margin: 0 0 0 auto; padding: 0; }
  .note-item { display: grid; grid-template-columns: 12px minmax(0, 1fr) auto; gap: 10px; align-items: start; padding: 8px 0; border-bottom: 1px solid var(--hair); }
  .note-item:last-child { border-bottom: 0; }
  .dot { width: 8px; height: 8px; margin-top: 5px; border-radius: 50%; border: 1.5px solid var(--line); }
  .note-item.unread .dot { border-color: var(--alert); background: var(--alert); }
  .line { display: flex; flex-wrap: wrap; align-items: baseline; gap: 2px 8px; }
  .what { font-size: 12px; color: var(--ink); }
  .note-item:not(.unread) .what, .note-item:not(.unread) .said { color: var(--mute); }
  .said { font-size: 12.5px; color: var(--ink); white-space: pre-line; overflow-wrap: anywhere; display: -webkit-box; -webkit-line-clamp: 3; line-clamp: 3; -webkit-box-orient: vertical; overflow: hidden; }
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
  .handoff { margin-top: 6px; padding: 6px 8px; border: 1px dashed var(--line); border-radius: var(--r-card); background: var(--strip); display: flex; flex-direction: column; gap: 4px; }
  .handoff-note { font-size: 10.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; color: var(--mute); }
  .cmd-row { display: flex; align-items: center; gap: 6px; min-width: 0; }
  .cmd-row code { flex: 1; min-width: 0; padding: 3px 6px; border: 1px solid var(--hair); border-radius: var(--r-tag); background: #fff; font: 500 11px var(--font-mono); color: var(--ink); overflow-x: auto; white-space: nowrap; }
  .copy-btn { flex: none; padding: 2px 7px; border: 1px solid var(--line); border-radius: var(--r-tag); background: #fff; font-size: 11px; font-weight: 600; color: var(--ink); }
  .copy-btn:hover { background: var(--strip); }
  .drift-list { margin: 6px 0 0 16px; font-size: 11.5px; color: var(--ink); display: flex; flex-direction: column; gap: 2px; }
  .drift-list code { font: 500 11px var(--font-mono); }
  .gate-actions { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 6px; }

  @media (max-width: 1100px) { .cols { grid-template-columns: 1fr 1fr; } }
  @media (max-width: 760px) { .cols { grid-template-columns: 1fr; } }
</style>
