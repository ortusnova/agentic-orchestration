<script lang="ts">
  import { api, ApiError, isAuthExpiredError } from "../lib/api";
  import { session, setActiveTenant, syncIdentityFromMe } from "../lib/identity.svelte";

  let switching = $state(false);
  let switchError = $state("");

  const activeTenantLabel = $derived(
    session.tenants.find((t) => t.id === session.activeTenant)?.name
      || session.activeTenant
      || session.identity?.tenant_id
      || "",
  );

  async function switchTenant(event: Event) {
    const select = event.currentTarget as HTMLSelectElement;
    const next = select.value;
    const previous = session.activeTenant;
    if (!next || next === previous || switching) return;
    switchError = "";
    switching = true;
    setActiveTenant(next);
    try {
      const me = await api.me();
      syncIdentityFromMe(me);
    } catch (err) {
      setActiveTenant(previous);
      select.value = previous;
      if (isAuthExpiredError(err)) {
        switchError = "Session expired; sign in again to switch tenants.";
      } else if (err instanceof ApiError && err.status === 403) {
        switchError = err.message || `Access denied for tenant "${next}".`;
      } else {
        switchError = err instanceof Error ? err.message : `Could not switch to tenant "${next}".`;
      }
    } finally {
      switching = false;
    }
  }

  async function signOut() {
    const r = await api.logout().catch(() => null);
    if (r?.end_session_url) location.assign(r.end_session_url);
    else location.reload();
  }
</script>

{#if session.identity}
  <span class="user" title={session.identity.email || session.identity.id}>
    {#if session.tenants.length > 1}
      <label class="tenant-switch" aria-label="Tenant">
        <select
          class="tenant-select"
          aria-label="Active tenant"
          data-tenant-switcher
          value={session.activeTenant}
          disabled={switching}
          onchange={switchTenant}
        >
          {#each session.tenants as t (t.id)}
            <option value={t.id}>{t.name || t.id}</option>
          {/each}
        </select>
      </label>
    {:else if activeTenantLabel}
      <span class="tenant-pill" data-tenant-id={session.activeTenant || session.identity.tenant_id} title="Active tenant">
        {activeTenantLabel}
      </span>
    {/if}
    {#if switchError}
      <span class="tenant-err" role="alert" data-tenant-error>{switchError}</span>
    {/if}
    {#if session.identity.has_mfa}
      <span class="mfa-pill" data-mfa-verified title="MFA verified">MFA</span>
    {/if}
    <span class="name">{session.identity.name}</span>
    {#if session.about}
      <a class="out" href={session.about.source_url} rel="noopener" title="Free software under the {session.about.license}">Source</a>
    {/if}
    <button type="button" class="out" onclick={signOut}>Sign out</button>
  </span>
{/if}

<style>
  .user { display: inline-flex; align-items: center; gap: 10px; white-space: nowrap; }
  .tenant-pill {
    font: 600 11px var(--font-mono);
    color: #d7d9df;
    background: var(--ink-raised, #242730);
    border: 1px solid rgba(255, 255, 255, 0.14);
    border-radius: var(--r-pill, 999px);
    padding: 2px 8px;
    max-width: 16ch;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .tenant-select {
    height: 26px;
    padding: 0 8px;
    border-radius: var(--r-tag, 4px);
    border: 1px solid rgba(255, 255, 255, 0.22);
    background: var(--ink-raised, #242730);
    color: #fff;
    font: 600 11.5px var(--font-mono);
  }
  .tenant-err {
    font-size: 11px;
    font-weight: 600;
    color: #fecaca;
    max-width: 24ch;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .mfa-pill {
    font: 700 10px var(--font-mono);
    letter-spacing: 0.04em;
    color: #b9f3ce;
    background: rgba(34, 197, 94, 0.16);
    border: 1px solid rgba(185, 243, 206, 0.35);
    border-radius: var(--r-pill, 999px);
    padding: 1px 6px;
  }
  .name { font-size: 13px; font-weight: 600; color: #fff; max-width: 18ch; overflow: hidden; text-overflow: ellipsis; }
  .out { font-size: 12px; font-weight: 600; color: #b8b8bd; padding: 4px 6px; border-radius: var(--r-tag); text-decoration: none; }
  .out:hover { color: #fff; text-decoration: underline; text-underline-offset: 3px; }
  @container (max-width: 760px) { .name, .mfa-pill { display: none; } }
</style>
