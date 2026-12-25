<script lang="ts">
  import { api, attachSSEAuthGuard, type BrokerCommandBody } from "../lib/api";
  import { applyEvent, emptyTranscript, groupTurns, type BrokerEvent, type ChatBlock, type Transcript as TranscriptState } from "../lib/chat";
  import { duration, type Fleet } from "../lib/fleet";
  import { can, session } from "../lib/identity.svelte";
  import type { StoryActions } from "../lib/sync";
  import type { GraphNode } from "../lib/types";
  import { workerForStory, workerStatus } from "../lib/worker";
  import RunState from "./RunState.svelte";
  import Transcript from "./Transcript.svelte";

  /** Inspects, watches (SSE), and steers a story's Hatchet workstream run. */
  let {
    node,
    fleet = null,
    items = [],
    actions,
    onclose,
  }: {
    node: GraphNode;
    fleet?: Fleet | null;
    items?: ChatBlock[];
    actions?: StoryActions;
    onclose: () => void;
  } = $props();

  const approver = $derived(can("approver"));
  const canSteer = $derived(can("operator") || can("planner") || can("approver"));
  const storyId = $derived(node.story_id ?? node.plan_key);
  const identifier = $derived(node.tracker?.identifier ?? node.plan_key);
  const assigned = $derived(workerForStory(fleet, node));
  const stage = $derived(assigned?.job?.stage ?? node.runtime?.stage ?? null);
  const active = $derived(Boolean(assigned?.job || node.runtime));
  const workstreamId = $derived(
    node.run_state?.workstream_id
      ?? assigned?.job?.workstream_id
      ?? node.runtime?.session_id
      ?? null,
  );

  let liveTr: TranscriptState = $state(emptyTranscript());
  let streamConnected = $state(false);
  let steerText = $state("");
  let steerBusy = $state(false);
  let steerNote = $state("");

  let asking = $state(false);
  let cancelReason = $state("");
  let busy = $state(false);
  let error = $state("");

  const renderedItems = $derived(items.length ? items : groupTurns(liveTr.items, liveTr.busy));

  function ingestSSE(raw: string, eventType: string) {
    try {
      const parsed = JSON.parse(raw) as Partial<BrokerEvent> & { text?: string; content?: string };
      const seq = typeof parsed.seq === "number" ? parsed.seq : liveTr.lastSeq + 1;
      const time = typeof parsed.time === "string" ? parsed.time : new Date().toISOString();
      if (parsed.type === "state" || parsed.type === "update" || parsed.type === "permission" || parsed.type === "permission_resolved" || parsed.type === "result" || parsed.type === "error") {
        liveTr = applyEvent(liveTr, { ...parsed, seq, time, type: parsed.type } as BrokerEvent);
        return;
      }
      const txt = parsed.text ?? parsed.content ?? parsed.message;
      if (typeof txt === "string" && txt.trim()) {
        liveTr = applyEvent(liveTr, {
          seq,
          time,
          type: "update",
          update: { update: { sessionUpdate: eventType === "thought" ? "agent_thought_chunk" : "agent_message_chunk", content: { text: txt } } },
        });
      }
    } catch {
      if (raw.trim()) {
        liveTr = applyEvent(liveTr, { seq: liveTr.lastSeq + 1, time: new Date().toISOString(), type: "error", message: raw.trim() });
      }
    }
  }

  $effect(() => {
    const wsId = workstreamId;
    void session.activeTenant;
    liveTr = emptyTranscript();
    streamConnected = false;
    if (!wsId || typeof EventSource === "undefined" || session.authExpired) return;

    const es = new EventSource(api.workstreamEventsUrl(wsId), { withCredentials: true });
    es.onopen = () => {
      streamConnected = true;
    };
    es.onmessage = (ev) => {
      streamConnected = true;
      ingestSSE(ev.data, "message");
    };
    for (const kind of ["update", "state", "permission", "permission_resolved", "result", "error", "broker"]) {
      es.addEventListener(kind, (ev) => {
        streamConnected = true;
        ingestSSE((ev as MessageEvent).data, kind);
      });
    }
    attachSSEAuthGuard(es, () => {
      streamConnected = false;
    });
    return () => {
      streamConnected = false;
      es.close();
    };
  });

  async function sendCommand(body: BrokerCommandBody) {
    if (!workstreamId || steerBusy) return;
    steerBusy = true;
    error = "";
    steerNote = "";
    try {
      await api.workstreamCommand(workstreamId, body);
      if (body.op === "steer" || body.op === "prompt") {
        const msg = body.text?.trim() ?? "";
        if (msg) {
          liveTr = {
            ...liveTr,
            items: [...liveTr.items, { kind: "user", key: `u-${Date.now()}`, text: msg, time: Date.now() }],
          };
        }
        steerText = "";
        steerNote = "Steer sent to session.";
      } else {
        steerNote = `Sent ${body.op}.`;
      }
    } catch (err) {
      error = err instanceof Error ? err.message : "The command did not go through.";
    } finally {
      steerBusy = false;
    }
  }

  async function submitSteer(e: Event) {
    e.preventDefault();
    const text = steerText.trim();
    if (!text) return;
    await sendCommand({ op: "steer", text });
  }

  async function permit(id: string, optionId: string) {
    await sendCommand({ op: "permit", id, option_id: optionId });
  }

  async function cancelStory() {
    if (!actions) return;
    busy = true;
    error = "";
    try {
      await actions.cancel(storyId, cancelReason.trim() || undefined);
      asking = false;
      cancelReason = "";
    } catch (err) {
      error = err instanceof Error ? err.message : "The cancellation did not go through.";
    } finally {
      busy = false;
    }
  }
</script>

<div class="worker-pane" data-worker-pane={identifier}>
  <div class="session-bar">
    <div class="who">
      <span class="state" class:on={active || streamConnected}>
        <i></i>Hatchet run · {identifier}{#if streamConnected} · live{/if}
      </span>
      <span class="sub">
        {[
          node.plan_key,
          assigned?.worker.name ? `worker: ${assigned.worker.name}` : null,
          stage,
          workerStatus(node),
        ].filter(Boolean).join(" · ")}
      </span>
    </div>
    <button type="button" class="ghost" data-act="close-worker" onclick={onclose}>Close</button>
  </div>

  {#if assigned}
    <div class="meta-bar" data-worker-meta={assigned.worker.name}>
      {#if assigned.job?.workflow_run_id}
        <span class="tag">run: {assigned.job.workflow_run_id}</span>
      {/if}
      {#if assigned.job?.elapsed != null}
        <span class="tag">elapsed: {duration(assigned.job.elapsed)}</span>
      {/if}
      {#each assigned.worker.capabilities ?? [] as cap (cap)}
        <span class="tag cap">{cap}</span>
      {/each}
      {#each assigned.worker.packs ?? [] as pack (pack)}
        <span class="tag pack">{pack}</span>
      {/each}
      {#each assigned.worker.warm_baselines ?? [] as base (base)}
        <span class="tag base">{base}</span>
      {/each}
    </div>
  {/if}

  {#if node.run_state}
    <div class="run-wrap">
      <RunState run={node.run_state} story={node.plan_key} />
    </div>
  {/if}

  <Transcript
    items={renderedItems}
    onpermit={canSteer && workstreamId ? permit : undefined}
    empty={session.authExpired
      ? "Session expired — sign in again to reconnect."
      : node.runtime?.last_message
        ? node.runtime.last_message
        : active
          ? "Watching live session stream…"
          : "No active Hatchet run for this story."}
  />

  {#if error}<p class="error" role="alert">{error}</p>{/if}
  {#if steerNote}<p class="note" role="status">{steerNote}</p>{/if}

  {#if workstreamId && canSteer && node.plan_status !== "cancelled" && node.plan_status !== "delivered"}
    <form class="steer-bar" onsubmit={submitSteer} data-steer-form={workstreamId}>
      <input
        type="text"
        bind:value={steerText}
        placeholder="Steer this running session…"
        aria-label="Steer session"
        disabled={steerBusy}
      />
      <button type="submit" class="primary" data-act="steer-session" disabled={steerBusy || !steerText.trim()}>
        {steerBusy ? "Sending…" : "Steer"}
      </button>
      <button type="button" class="ghost" data-act="interrupt-session" disabled={steerBusy} onclick={() => sendCommand({ op: "interrupt" })}>
        Interrupt
      </button>
      <button type="button" class="ghost" data-act="handback-session" disabled={steerBusy} onclick={() => sendCommand({ op: "handback" })}>
        Hand back
      </button>
    </form>
  {/if}

  {#if approver && actions && node.plan_status !== "cancelled" && node.plan_status !== "delivered"}
    <div class="footer">
      {#if asking}
        <div class="confirm" role="group" aria-label="Cancel story" data-confirm="cancel">
          <p>Cancel {node.plan_key}? Its active Hatchet run will be cancelled and recorded in the approval audit log.</p>
          <input
            type="text"
            bind:value={cancelReason}
            placeholder="Reason for cancellation (optional)"
            aria-label="Cancellation reason"
          />
          <div class="confirm-acts">
            <button type="button" class="ghost danger" data-act="confirm" disabled={busy} onclick={cancelStory}>
              {busy ? "Cancelling…" : "Cancel story"}
            </button>
            <button type="button" class="ghost" data-act="keep" disabled={busy} onclick={() => (asking = false)}>Keep it</button>
          </div>
        </div>
      {:else}
        <button type="button" class="ghost danger" data-act="cancel-worker" disabled={busy} onclick={() => (asking = true)}>
          Cancel story
        </button>
      {/if}
    </div>
  {:else if !approver}
    <p class="readonly" data-note="watch-only">Read-only view. Cancelling a story requires the approver role.</p>
  {/if}
</div>

<style>
  .worker-pane { flex: 1 1 0; min-height: 0; display: flex; flex-direction: column; }
  .session-bar { flex: none; display: flex; align-items: center; justify-content: space-between; gap: var(--s-md); padding: 10px var(--s-panel); border-bottom: 1px solid var(--hair); }
  .who { display: flex; flex-direction: column; gap: 2px; min-width: 0; }
  .state { display: flex; align-items: center; gap: 8px; font-size: 12px; font-weight: 700; color: var(--mute); }
  .state i { width: 8px; height: 8px; border-radius: 50%; background: var(--slate); }
  .state.on { color: var(--ink); }
  .state.on i { background: var(--amber); box-shadow: var(--shadow-pulse); }
  .sub { font: 500 11.5px var(--font-mono); color: var(--mute); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .meta-bar { flex: none; display: flex; flex-wrap: wrap; gap: 5px; padding: 8px var(--s-panel); border-bottom: 1px solid var(--hair); background: var(--strip); }
  .tag { padding: 1px 7px; border: 1px solid var(--line); border-radius: var(--r-pill); background: #fff; font: 600 11px var(--font-mono); color: var(--ink); }
  .tag.pack { border-color: #c5d3ea; background: #eef4fc; color: #1d4b8f; }
  .tag.base { border-color: #bcd6c6; background: var(--done-tint); color: var(--done); }
  .run-wrap { flex: none; padding: 0 var(--s-panel) var(--s-sm); }
  .primary { height: 34px; padding: 0 12px; border-radius: var(--r-button); font-weight: 700; font-size: 12.5px; background: var(--ink); color: #fff; border: 1px solid var(--ink); }
  .primary:disabled { opacity: 0.45; cursor: default; }
  .ghost { height: 34px; padding: 0 12px; border-radius: var(--r-button); font-weight: 700; font-size: 12.5px; background: #fff; border: 1px solid var(--line); }
  .ghost:hover:not(:disabled) { border-color: var(--ink); }
  .ghost:disabled { opacity: 0.45; cursor: default; }
  .danger { color: var(--alert); border-color: #e9b8b3; }
  .error { flex: none; padding: 6px var(--s-panel); color: var(--alert); font-size: 12px; }
  .note { flex: none; padding: 4px var(--s-panel); color: var(--done); font-size: 12px; }
  .steer-bar { flex: none; display: flex; gap: 6px; padding: 8px var(--s-panel); border-top: 1px solid var(--hair); background: var(--strip); }
  .steer-bar input { flex: 1 1 0; min-width: 0; height: 34px; padding: 0 10px; border: 1px solid var(--line); border-radius: var(--r-button); background: #fff; font-size: 12.5px; }
  .footer { flex: none; display: flex; flex-direction: column; align-items: flex-end; gap: 8px; padding: var(--s-md) var(--s-panel) var(--s-panel); border-top: 1px solid var(--line); }
  .confirm { width: 100%; display: flex; flex-direction: column; gap: 8px; padding: 10px 12px; border: 1px solid var(--line); border-radius: var(--r-card); background: var(--panel); font-size: 12.5px; }
  .confirm input { height: 32px; padding: 0 10px; border: 1px solid var(--line); border-radius: var(--r-tag); background: #fff; font-size: 12.5px; }
  .confirm-acts { display: flex; gap: 6px; justify-content: flex-end; }
  .readonly { flex: none; padding: var(--s-md) var(--s-panel) var(--s-panel); border-top: 1px solid var(--line); font-size: 12.5px; color: var(--mute); }
</style>
