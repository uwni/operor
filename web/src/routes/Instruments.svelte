<!-- Choosing an instrument for a panel: an adapter from a directory that
     operord describes, and an address, from those VISA finds or typed. -->
<script lang="ts">
  import { app, info, rpc } from "../lib/app.svelte";
  import { joinPath } from "../lib/format";
  import type { AdapterInfo, Resource } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  let { adapters }: { adapters: string | null } = $props();

  /** The adapter directory used last for a panel. */
  const storageKey = "operor-panel-adapters";
  const dir = $derived(adapters ?? remembered() ?? app.info?.adapter_dir ?? (app.info ? joinPath(app.info.cwd, "adapters") : ""));
  let dirInput = $state("");
  let described = $state.raw<AdapterInfo[] | null>(null);
  let describeProblem = $state<string | null>(null);
  let chosen = $state("");
  let resources = $state.raw<Resource[] | null>(null);
  let resourcesProblem = $state<string | null>(null);
  let finding = $state(false);
  let resource = $state("");

  function remembered(): string | null {
    try {
      return localStorage.getItem(storageKey);
    } catch {
      return null;
    }
  }

  $effect(() => {
    dirInput = dir;
  });

  $effect(() => {
    const target = dir;
    if (target === "") return;
    return rpc().onOpen(() => void describe(target));
  });

  $effect(() => rpc().onOpen(() => void find()));

  async function describe(target: string): Promise<void> {
    described = null;
    describeProblem = null;
    try {
      const result = await rpc().call("adapters.describe", { adapter_dir: target });
      if (target !== dir) return;
      described = result.adapters;
      if (!described.some((found) => found.name === chosen)) chosen = described[0]?.name ?? "";
      if (described.length === 0) describeProblem = `There are no adapters ${info().daemon_exe_name} can use in this directory.`;
    } catch (error) {
      if (target === dir) describeProblem = errorText(error);
    }
  }

  async function find(): Promise<void> {
    finding = true;
    resourcesProblem = null;
    try {
      resources = (await rpc().call("resources.list", {})).resources;
      if (resource === "" && resources[0]) resource = resources[0].address;
    } catch (error) {
      resourcesProblem = errorText(error);
    } finally {
      finding = false;
    }
  }

  function useDir(event: SubmitEvent): void {
    event.preventDefault();
    const target = dirInput.trim();
    if (target !== "") location.hash = href({ name: "instruments", adapters: target });
  }

  function open(event: SubmitEvent): void {
    event.preventDefault();
    if (chosen === "" || resource.trim() === "") return;
    try {
      localStorage.setItem(storageKey, dir);
    } catch {
      // Storage may be off; the address keeps the directory.
    }
    location.hash = href({ name: "panel", adapters: dir, adapter: chosen, resource: resource.trim() });
  }
</script>

<section class="instruments">
  <h2>Instruments</h2>
  <p class="muted">A panel controls one instrument through its adapter. While the panel is open, runs cannot use the instrument.</p>

  <form class="dir" onsubmit={useDir}>
    <label for="adapter-dir">Adapter directory</label>
    <input id="adapter-dir" type="text" bind:value={dirInput} />
    <button type="submit">Use</button>
  </form>

  <form onsubmit={open}>
    <fieldset>
      <legend>Adapter</legend>
      {#if describeProblem}
        <p class="error">{describeProblem}</p>
      {:else if described === null}
        <p class="muted">Loading…</p>
      {:else}
        <div class="choices">
          {#each described as found (found.name)}
            <label class="choice" class:chosen={chosen === found.name}>
              <input type="radio" name="adapter" value={found.name} bind:group={chosen} />
              <span>
                <strong>{found.name}</strong>
                {#if found.description}<span>{found.description}</span>{/if}
                <span class="muted">{[found.manufacturer, ...found.models].filter(Boolean).join(" · ")}{found.manufacturer || found.models.length > 0 ? " · " : ""}{found.commands.length} commands</span>
              </span>
            </label>
          {/each}
        </div>
      {/if}
    </fieldset>

    <fieldset>
      <legend>Address</legend>
      <div class="address">
        <input type="text" aria-label="VISA address" placeholder="TCPIP0::192.168.0.10::INSTR" bind:value={resource} />
        <button type="button" disabled={finding} onclick={() => void find()}>{finding ? "Finding…" : "Find instruments"}</button>
      </div>
      {#if resourcesProblem}
        <p class="error">{resourcesProblem}</p>
      {:else if resources !== null}
        {#if resources.length === 0}
          <p class="muted">VISA found no instruments; type the address.</p>
        {:else}
          <ul class="found">
            {#each resources as found (found.address)}
              <li>
                <button type="button" class:chosen={resource === found.address} onclick={() => (resource = found.address)}>
                  <code>{found.address}</code>
                  {#if found.owner}<span class="owner muted">in use by {found.owner}</span>{/if}
                </button>
              </li>
            {/each}
          </ul>
        {/if}
      {/if}
    </fieldset>

    <button type="submit" class="primary" disabled={chosen === "" || resource.trim() === ""}>Open the panel</button>
  </form>
</section>

<style>
  .instruments {
    max-width: 860px;
  }

  h2 {
    margin-top: 0;
  }

  form {
    display: grid;
    gap: 16px;
    margin-bottom: 16px;
  }

  form.dir {
    grid-template-columns: auto 1fr auto;
    align-items: center;
    gap: 8px;
  }

  input[type="text"] {
    font: inherit;
    min-width: 0;
    padding: 4px 8px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--bg);
    color: var(--fg);
  }

  fieldset {
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 8px 12px 12px;
    min-width: 0;
  }

  legend {
    color: var(--muted);
    padding: 0 4px;
  }

  .choices {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(240px, 1fr));
    gap: 8px;
  }

  .choice {
    display: flex;
    gap: 8px;
    align-items: flex-start;
    padding: 8px 10px;
    border: 1px solid var(--border);
    border-radius: 8px;
    cursor: pointer;
  }

  .choice > span {
    display: grid;
    gap: 2px;
    min-width: 0;
  }

  .choice.chosen,
  .found button.chosen {
    border-color: var(--accent);
  }

  .address {
    display: flex;
    gap: 8px;
  }

  .address input {
    flex: 1;
    font-family: var(--mono);
  }

  .found {
    list-style: none;
    padding: 0;
    margin: 8px 0 0;
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .primary {
    justify-self: start;
    border-color: var(--accent);
    color: var(--accent);
  }

  .error {
    color: var(--err);
  }

  .owner {
    margin-left: 6px;
    font-size: 12px;
  }

  @media (max-width: 560px) {
    form.dir {
      grid-template-columns: 1fr;
    }
  }
</style>
