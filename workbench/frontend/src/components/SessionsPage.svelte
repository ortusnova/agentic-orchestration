<script lang="ts">
  import type { Snippet } from "svelte";
  import { api, attachSSEAuthGuard, type BrokerCommandBody, type CreateSessionBody, type InteractiveSession, type ModelCatalogEntry } from "../lib/api";
  import { applyEvent, emptyTranscript, groupTurns, type BrokerEvent, type Transcript as TranscriptState } from "../lib/chat";
  import { session } from "../lib/identity.svelte";
  import TopBar, { type Tab } from "./TopBar.svelte";
  import Transcript from "./Transcript.svelte";

  /** Interactive sandbox sessions: start, watch live SSE transcripts, steer, checkpoint, and stop. */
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

  let sessions: InteractiveSession[] = $state([]);
  let models: ModelCatalogEntry[] = $state([]);
  let selectedId: string | null = $state(null);
  let selectedModel = $state("");
  let sessionProfile = $state("");
  let sessionWorkclass = $state("");
  let sessionWorkspace = $state("");
  let loading = $state(true);
  let creating = $state(false);
  let busy = $state(false);
  let error = $state("");
  let note = $state("");
  let promptText = $state("");
  let tr: TranscriptState = $state(emptyTranscript());
  let streamLive = $state(false);

  const activeSession = $derived(sessions.find((s) => s.id === selectedId) ?? null);
  const renderedBlocks = $derived(groupTurns(tr.items, tr.busy));

  async function refresh() {
    loading = true;
    error = "";
    try {
      const [sRes, mRes] = await Promise.all([
        api.sessions(true),
        api.models().catch(() => ({ models: [] as ModelCatalogEntry[] })),
      ]);
      sessions = sRes.sessions ?? [];
      models = mRes.models ?? [];
      if (!selectedModel) {
        selectedModel = models[0]?.id || models[0]?.model || "";
      }
      if (!selectedId && sessions.length) {
        selectedId = sessions[0].id;
      }
    } catch (err) {
      error = err instanceof Error ? err.message : "Failed to load sessions.";
    } finally {
      loading = false;
    }
  }

  function ingestEvent(raw: string, eventType: string) {
    try {
      const parsed = JSON.parse(raw) as Partial<BrokerEvent> & { text?: string; content?: string };
      const seq = typeof parsed.seq === "number" ? parsed.seq : tr.lastSeq + 1;
      const time = typeof parsed.time === "string" ? parsed.time : new Date().toISOString();
      if (parsed.type === "state" || parsed.type === "update" || parsed.type === "permission" || parsed.type === "permission_resolved" || parsed.type === "result" || parsed.type === "error") {
        tr = applyEvent(tr, { ...parsed, seq, time, type: parsed.type } as BrokerEvent);
        return;
      }
      const txt = parsed.text ?? parsed.content ?? parsed.message;
      if (typeof txt === "string" && txt.trim()) {
        tr = applyEvent(tr, {
          seq,
          time,
          type: "update",
          update: { update: { sessionUpdate: eventType === "thought" ? "agent_thought_chunk" : "agent_message_chunk", content: { text: txt } } },
        });
      }
    } catch {
      if (raw.trim()) {
        tr = applyEvent(tr, { seq: tr.lastSeq + 1, time: new Date().toISOString(), type: "error", message: raw.trim() });
      }
    }
  }

  $effect(() => {
    refresh();
  });

  $effect(() => {
    const sid = selectedId;
    void session.activeTenant;
    tr = emptyTranscript();
    streamLive = false;
    if (!sid || typeof EventSource === "undefined" || session.authExpired) return;
    const es = new EventSource(api.sessionEventsUrl(sid), { withCredentials: true });
    es.onopen = () => {
      streamLive = true;
    };
    es.onmessage = (ev) => {
      streamLive = true;
      ingestEvent(ev.data, "message");
    };
    for (const kind of ["update", "state", "permission", "permission_resolved", "result", "error", "broker"]) {
      es.addEventListener(kind, (ev) => {
        streamLive = true;
        ingestEvent((ev as MessageEvent).data, kind);
      });
    }
    attachSSEAuthGuard(es, () => {
      streamLive = false;
    });
    return () => {
      streamLive = false;
      es.close();
    };
  });

  async function startSession() {
    creating = true;
    error = "";
    note = "";
    try {
      const profile = sessionProfile.trim() || undefined;
      const workclass = sessionWorkclass.trim() || undefined;
      const workspace = sessionWorkspace.trim() || undefined;
      const body: CreateSessionBody = {
        model: selectedModel || undefined,
        profile,
        workclass,
        workspace,
        workspace_uri: workspace,
        metadata: workclass ? { workclass } : undefined,
      };
      const res = await api.createSession(body);
      const created = res.session;
      sessions = [created, ...sessions.filter((s) => s.id !== created.id)];
      selectedId = created.id;
      note = `Started session ${created.id}.`;
    } catch (err) {
      error = err instanceof Error ? err.message : "Could not start interactive session.";
    } finally {
      creating = false;
    }
  }

  async function sendCmd(body: BrokerCommandBody) {
    if (!selectedId || busy) return;
    busy = true;
    error = "";
    note = "";
    try {
      await api.sessionCommand(selectedId, body);
      if ((body.op === "steer" || body.op === "prompt") && body.text?.trim()) {
        tr = {
          ...tr,
          items: [...tr.items, { kind: "user", key: `u-${Date.now()}`, text: body.text.trim(), time: Date.now() }],
        };
        promptText = "";
      }
      note = `Sent ${body.op}.`;
    } catch (err) {
      error = err instanceof Error ? err.message : "Command failed.";
    } finally {
      busy = false;
    }
  }

  async function submitPrompt(e: Event) {
    e.preventDefault();
    const text = promptText.trim();
    if (!text) return;
    await sendCmd({ op: "steer", text });
  }

  async function checkpoint() {
    if (!selectedId || busy) return;
    busy = true;
    error = "";
    try {
      await api.checkpointSession(selectedId);
      note = "Checkpoint requested.";
    } catch (err) {
      error = err instanceof Error ? err.message : "Checkpoint failed.";
    } finally {
      busy = false;
    }
  }

  async function stop() {
    if (!selectedId || busy) return;
    busy = true;
    error = "";
    try {
      await api.stopSession(selectedId);
      note = "Session stopped.";
      await refresh();
    } catch (err) {
      error = err instanceof Error ? err.message : "Stop failed.";
    } finally {
      busy = false;
    }
  }
</script>

<TopBar crumbs={[{ label: "Projects", href: "#/" }, { label: projectName || slug, href: `#/p/${encodeURIComponent(slug)}` }, { label: "Sessions" }]} {tabs}>
  {#if actions}{@render actions()}{/if}
</TopBar>

<main class="sessions-page" aria-label="Interactive sessions">
  <aside class="sidebar">
    <div class="new-bar">
      {#if models.length}
        <select bind:value={selectedModel} aria-label="Model">
          {#each models as m (m.id)}
            <option value={m.id}>{m.id}{m.billing_mode ? ` (${m.billing_mode})` : ""}</option>
          {/each}
        </select>
      {/if}
      <input
        type="text"
        bind:value={sessionProfile}
        placeholder="Profile (e.g. standard)"
        aria-label="Session profile"
        data-session-profile
      />
      <input
        type="text"
        bind:value={sessionWorkclass}
        placeholder="WorkClass (e.g. feature-dev)"
        aria-label="Session workclass"
        data-session-workclass
      />
      <input
        type="text"
        bind:value={sessionWorkspace}
        placeholder="Workspace URI (e.g. scratch://default)"
        aria-label="Workspace URI"
        data-session-workspace
      />
      <button type="button" class="primary" data-act="new-session" disabled={creating} onclick={startSession}>
        {creating ? "Starting…" : "New session"}
      </button>
      <button type="button" class="ghost" onclick={refresh} disabled={loading}>Refresh</button>
    </div>

    {#if loading && !sessions.length}
      <p class="empty">Loading sessions…</p>
    {:else if !sessions.length}
      <p class="empty">No interactive sessions yet. Start one above or via <code>ao session create</code>.</p>
    {:else}
      <ul class="session-list">
        {#each sessions as s (s.id)}
          <li>
            <button
              type="button"
              class="session-item"
              class:selected={s.id === selectedId}
              data-session-id={s.id}
              onclick={() => (selectedId = s.id)}
            >
              <span class="sid">{s.id}</span>
              <span class="smeta">{s.status}{s.model ? ` · ${s.model}` : ""}{s.worker_id ? ` · ${s.worker_id}` : ""}</span>
            </button>
          </li>
        {/each}
      </ul>
    {/if}
  </aside>

  <section class="viewer">
    {#if activeSession}
      <div class="viewer-bar">
        <div>
          <b>{activeSession.id}</b>
          <span class="smeta">
            {activeSession.status}{streamLive ? " · live SSE" : ""}{activeSession.worker_id ? ` · ${activeSession.worker_id}` : ""}
          </span>
        </div>
        <div class="viewer-acts">
          <button type="button" class="ghost" disabled={busy} onclick={checkpoint}>Checkpoint</button>
          <button type="button" class="ghost" disabled={busy} onclick={() => sendCmd({ op: "interrupt" })}>Interrupt</button>
          <button type="button" class="ghost danger" disabled={busy} onclick={stop}>Stop</button>
        </div>
      </div>

      <Transcript
        items={renderedBlocks}
        onpermit={(id, optionId) => sendCmd({ op: "permit", id, option_id: optionId })}
        empty={streamLive ? "Connected to session stream. Send a message below to steer." : "Waiting for session events…"}
      />

      {#if error}<p class="error" role="alert">{error}</p>{/if}
      {#if note}<p class="note" role="status">{note}</p>{/if}

      <form class="composer" onsubmit={submitPrompt} data-session-steer={activeSession.id}>
        <input
          type="text"
          bind:value={promptText}
          placeholder="Message or steer this sandbox session…"
          aria-label="Session prompt"
          disabled={busy}
        />
        <button type="submit" class="primary" disabled={busy || !promptText.trim()}>
          {busy ? "Sending…" : "Send"}
        </button>
      </form>
    {:else}
      <div class="viewer-empty">
        {#if error}<p class="error" role="alert">{error}</p>{/if}
        <p class="empty">Select an interactive session to watch its live transcript and steer it.</p>
      </div>
    {/if}
  </section>
</main>

<style>
  .sessions-page { flex: 1 1 0; min-height: 0; display: grid; grid-template-columns: 300px 1fr; }
  .sidebar { border-right: 1px solid var(--hair); display: flex; flex-direction: column; min-height: 0; background: var(--strip); }
  .new-bar { display: flex; flex-wrap: wrap; gap: 6px; padding: 12px; border-bottom: 1px solid var(--hair); }
  .new-bar select, .new-bar input { flex: 1 1 120px; height: 32px; border: 1px solid var(--line); border-radius: var(--r-button); background: #fff; padding: 0 8px; font-size: 12px; }
  .session-list { list-style: none; margin: 0; padding: 8px; overflow-y: auto; display: flex; flex-direction: column; gap: 4px; }
  .session-item { width: 100%; text-align: left; padding: 8px 10px; border: 1px solid transparent; border-radius: var(--r-card); background: transparent; display: flex; flex-direction: column; gap: 2px; }
  .session-item:hover { background: #fff; border-color: var(--hair); }
  .session-item.selected { background: #fff; border-color: var(--ink); }
  .sid { font: 600 12.5px var(--font-mono); color: var(--ink); overflow: hidden; text-overflow: ellipsis; }
  .smeta { font: 500 11.5px var(--font-mono); color: var(--mute); }
  .viewer { display: flex; flex-direction: column; min-height: 0; }
  .viewer-bar { flex: none; display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 10px var(--s-panel); border-bottom: 1px solid var(--hair); }
  .viewer-bar div { display: flex; flex-direction: column; gap: 2px; }
  .viewer-acts { flex-direction: row !important; gap: 6px !important; }
  .composer { flex: none; display: flex; gap: 8px; padding: 10px var(--s-panel); border-top: 1px solid var(--hair); background: var(--strip); }
  .composer input { flex: 1 1 0; height: 36px; padding: 0 12px; border: 1px solid var(--line); border-radius: var(--r-button); background: #fff; font-size: 13px; }
  .primary { height: 34px; padding: 0 14px; border-radius: var(--r-button); font-weight: 700; font-size: 12.5px; background: var(--ink); color: #fff; border: 1px solid var(--ink); }
  .primary:disabled { opacity: 0.45; cursor: default; }
  .ghost { height: 34px; padding: 0 12px; border-radius: var(--r-button); font-weight: 700; font-size: 12.5px; background: #fff; border: 1px solid var(--line); }
  .danger { color: var(--alert); border-color: #e9b8b3; }
  .empty { padding: 16px; color: var(--mute); font-size: 13px; }
  .viewer-empty { flex: 1 1 0; display: flex; flex-direction: column; align-items: center; justify-content: center; }
  .error { padding: 6px var(--s-panel); color: var(--alert); font-size: 12px; }
  .note { padding: 4px var(--s-panel); color: var(--done); font-size: 12px; }
  @media (max-width: 760px) {
    .sessions-page { grid-template-columns: 1fr; grid-template-rows: auto 1fr; }
    .sidebar { border-right: none; border-bottom: 1px solid var(--hair); max-height: 220px; }
  }
</style>
