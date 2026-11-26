<script lang="ts">
  import { onMount } from "svelte";
  import ConnectionStatus from "./components/ConnectionStatus.svelte";
  import { app, start } from "./lib/app.svelte";
  import { exeName, tokenFragment } from "./lib/gateway.gen";
  import { route } from "./lib/route.svelte";
  import Editor from "./routes/Editor.svelte";
  import Instruments from "./routes/Instruments.svelte";
  import Panel from "./routes/Panel.svelte";
  import Recipes from "./routes/Recipes.svelte";
  import RunDetail from "./routes/RunDetail.svelte";
  import Repl from "./routes/Repl.svelte";
  import RunList from "./routes/RunList.svelte";

  const program = $derived(app.info?.exe_name ?? exeName);

  onMount(() => {
    void start();
  });
</script>

<header>
  <a class="brand" href="#/">{program}</a>
  <nav>
    <a href="#/" class:active={route.current.name === "runs" || route.current.name === "run"}>Runs</a>
    <a href="#/recipes" class:active={route.current.name === "recipes" || route.current.name === "recipe"}>Recipes</a>
    <a href="#/instruments" class:active={route.current.name === "instruments" || route.current.name === "panel"}>Instruments</a>
    <a href="#/repl" class:active={route.current.name === "repl"}>REPL</a>
  </nav>
  <ConnectionStatus />
</header>

<main class:full={route.current.name === "recipe"}>
  {#if app.problem === "no-token" || app.problem === "wrong-token"}
    <section class="panel problem">
      <h2>{app.problem === "no-token" ? "This page needs its token" : "The token is not valid any more"}</h2>
      <p>
        Open the address that <code>{program} web</code> printed in its terminal; it ends with <code>{tokenFragment}…</code>.
        Every start of <code>{program} web</code> makes a new token.
      </p>
    </section>
  {:else if app.problem === "no-gateway"}
    <section class="panel problem">
      <h2>{program} web is not running</h2>
      <p>Start it with <code>{program} web</code> and open the address it prints.</p>
    </section>
  {:else if app.info === null}
    <p class="muted">Connecting…</p>
  {:else if route.current.name === "run"}
    {#key route.current.id}
      <RunDetail id={route.current.id} />
    {/key}
  {:else if route.current.name === "recipes"}
    <Recipes dir={route.current.dir} />
  {:else if route.current.name === "recipe"}
    {#key route.current.path}
      <Editor path={route.current.path} adapters={route.current.adapters} />
    {/key}
  {:else if route.current.name === "instruments"}
    <Instruments adapters={route.current.adapters} />
  {:else if route.current.name === "panel"}
    {#key `${route.current.adapters}\n${route.current.adapter}\n${route.current.resource}`}
      <Panel adapters={route.current.adapters} adapter={route.current.adapter} resource={route.current.resource} />
    {/key}
  {:else if route.current.name === "repl"}
    <Repl />
  {:else}
    <RunList />
  {/if}
</main>

<style>
  header {
    display: flex;
    align-items: center;
    gap: 24px;
    padding: 10px 24px;
    border-bottom: 1px solid var(--border);
  }

  .brand {
    font-weight: 700;
    font-size: 16px;
    color: var(--fg);
  }

  nav {
    display: flex;
    gap: 16px;
    flex: 1;
  }

  nav a {
    color: var(--muted);
  }

  nav a.active {
    color: var(--fg);
    font-weight: 600;
  }

  main {
    padding: 20px 24px;
    max-width: 1400px;
    margin: 0 auto;
  }

  main.full {
    padding: 0;
    max-width: none;
  }

  .problem {
    max-width: 640px;
    margin: 48px auto;
  }

  .problem h2 {
    margin-top: 0;
  }
</style>
