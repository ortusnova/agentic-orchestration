<script lang="ts">
  import Login from "./components/Login.svelte";
  import ProjectsPage from "./components/ProjectsPage.svelte";
  import ProjectView from "./components/ProjectView.svelte";
  import { api } from "./lib/api";
  import { session, setAvailableTenants, syncIdentityFromMe } from "./lib/identity.svelte";
  import { formatRoute, parseRoute, type Route } from "./lib/router";

  let signedIn: boolean | null = $state(null);
  // A sign-in the provider sent back with an error lands on #/signin?error=…
  let signInError = $state(new URLSearchParams(location.hash.split("?")[1] ?? "").get("error") ?? "");
  if (location.hash.startsWith("#/signin")) history.replaceState(null, "", "#/");
  let route: Route = $state(parseRoute(location.hash));

  function onhashchange() {
    route = parseRoute(location.hash);
  }

  // Keep the URL on the project's current level and selection without
  // adding a history entry for every click in the graph.
  $effect(() => {
    if (route.name !== "project") return;
    const next = formatRoute(route);
    if (location.hash !== next) history.replaceState(null, "", next);
  });

  async function start() {
    try {
      const me = await api.me();
      syncIdentityFromMe(me);
      signedIn = true;
      api.tenants()
        .then((res) => {
          if (Array.isArray(res?.tenants) && res.tenants.length > 0) {
            setAvailableTenants(res.tenants);
          }
        })
        .catch(() => {});
    } catch {
      session.identity = null;
      try {
        session.mode = (await api.authMode()).mode;
      } catch {
        session.mode = "local";
      }
      signedIn = false;
    }
  }
  start();
  api.about().then((a) => { session.about = a; }).catch(() => {});
</script>

<svelte:window {onhashchange} />

{#if session.authExpired}
  <div class="auth-expired" role="alert" data-auth-expired>
    <span>Your session expired. Background updates are paused.</span>
    <button type="button" onclick={() => location.reload()}>Sign in again</button>
  </div>
{/if}

{#if signedIn === false}
  <Login mode={session.mode} error={signInError} onsignedin={start} />
{:else if signedIn}
  {#key session.activeTenant}
    {#if route.name === "projects"}
      <ProjectsPage />
    {:else}
      {#key route.slug}
        <ProjectView slug={route.slug} page={route.page} bind:view={route.view} onmissing={() => (location.hash = "#/")} />
      {/key}
    {/if}
  {/key}
{/if}

<style>
  .auth-expired {
    position: fixed;
    top: 0;
    left: 0;
    right: 0;
    z-index: 100;
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 12px;
    padding: 8px 16px;
    background: var(--amber-tint, #fff8e6);
    border-bottom: 1px solid #ecc77f;
    color: var(--amber-ink, #6e4800);
    font-size: 13px;
    font-weight: 600;
  }
  .auth-expired button {
    height: 28px;
    padding: 0 12px;
    border-radius: var(--r-button, 6px);
    background: var(--ink, #14161a);
    color: #fff;
    font-size: 12px;
    font-weight: 700;
  }
</style>
