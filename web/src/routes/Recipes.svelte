<!-- Choosing a recipe: the directories and recipes in a directory, as `operor
     web` lists them, starting where it runs; and making a new recipe. -->
<script lang="ts">
  import { app, token } from "../lib/app.svelte";
  import { joinPath } from "../lib/format";
  import { listFiles, writeFile, type Listing } from "../lib/gateway";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  let { dir }: { dir: string | null } = $props();
  const current = $derived(dir ?? app.info?.cwd ?? "/");
  let listing = $state<Listing | null>(null);
  let problem = $state<string | null>(null);
  let name = $state("");
  let createProblem = $state<string | null>(null);

  const newRecipe = "instruments: {}\npipeline:\n  record: all\ntasks: []\n";

  $effect(() => {
    const target = current;
    listing = null;
    problem = null;
    listFiles(token(), target).then(
      (result) => {
        if (target === current) listing = result;
      },
      (error: unknown) => {
        if (target === current) problem = errorText(error);
      },
    );
  });

  async function create(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    createProblem = null;
    const file = name.trim().endsWith(".yaml") ? name.trim() : `${name.trim()}.yaml`;
    if (file === ".yaml" || /[\\/]/.test(file)) {
      createProblem = "Give a file name without a directory.";
      return;
    }
    if (listing?.entries.some((entry) => entry.name === file)) {
      createProblem = `${file} already exists.`;
      return;
    }
    const path = joinPath(current, file);
    try {
      await writeFile(token(), path, newRecipe);
      location.hash = href({ name: "recipe", path, adapters: null });
    } catch (error) {
      createProblem = errorText(error);
    }
  }
</script>

<section class="recipes">
  <h2><code>{current}</code></h2>
  {#if problem}
    <p class="error">{problem}</p>
  {:else if listing === null}
    <p class="muted">Loading…</p>
  {:else}
    <ul>
      {#if listing.parent !== null}
        <li><a href={href({ name: "recipes", dir: listing.parent })}>..</a></li>
      {/if}
      {#each listing.entries as entry (entry.name)}
        {#if entry.directory}
          <li><a href={href({ name: "recipes", dir: joinPath(listing.dir, entry.name) })}>{entry.name}/</a></li>
        {:else if entry.name.endsWith(".yaml")}
          <li><a class="recipe" href={href({ name: "recipe", path: joinPath(listing.dir, entry.name), adapters: null })}>{entry.name}</a></li>
        {/if}
      {/each}
    </ul>
  {/if}

  <form class="new" onsubmit={(event) => void create(event)}>
    <input bind:value={name} placeholder="new-recipe.yaml" />
    <button type="submit" disabled={name.trim() === "" || listing === null}>New recipe here</button>
  </form>
  {#if createProblem}<p class="error">{createProblem}</p>{/if}
</section>

<style>
  .recipes {
    max-width: 720px;
  }

  h2 {
    font-size: 15px;
    word-break: break-all;
  }

  ul {
    list-style: none;
    padding: 0;
  }

  li {
    padding: 4px 0;
    border-bottom: 1px solid var(--border);
  }

  .recipe {
    font-family: var(--mono);
  }

  .new {
    display: flex;
    gap: 8px;
    margin-top: 16px;
  }

  .new input {
    flex: 1;
    font: 13px var(--mono);
    padding: 4px 8px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--bg);
    color: var(--fg);
  }

  .error {
    color: var(--err);
  }
</style>
