<!-- The parts of the recipe that are not steps (8.3.5): the adapter
     directory, instruments, variables and constants, the pipeline and how
     long a run goes; and what operord found when it checked the recipe. -->
<script lang="ts">
  import { app, rpc } from "../../lib/app.svelte";
  import { logLines } from "../../lib/events";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import { formatInput } from "../../lib/recipe/edit";
  import { errorText } from "../../lib/rpc";

  const editor = getEditor();
  const recipe = $derived(editor.recipe);
  const lines = $derived(app.info ? [...editor.adapterEvents, ...editor.events].flatMap((event) => logLines(event, app.info!)) : []);
  let resources = $state<string[]>([]);
  let resourcesProblem = $state<string | null>(null);

  const record = $derived.by(() => {
    const value = recipe?.pipeline.record;
    return Array.isArray(value) ? value.join(", ") : value === undefined ? "" : String(value);
  });

  function setRecord(input: string): void {
    const text = input.trim();
    editor.set(["pipeline", "record"], text === "" || text === "all" ? text : text.split(",").map((name) => name.trim()).filter((name) => name !== ""));
  }

  async function findResources(): Promise<void> {
    resourcesProblem = null;
    try {
      resources = (await rpc().call("resources.list", {})).resources.map((found) => found.address);
      if (resources.length === 0) resourcesProblem = "VISA found no instruments.";
    } catch (error) {
      resourcesProblem = errorText(error);
    }
  }
</script>

<aside class="sidebar">
  <section>
    <h3>Adapters</h3>
    <input
      class="wide"
      value={editor.adapterDir}
      placeholder="absolute path of the adapter directory"
      onchange={(event) => void editor.useAdapters(event.currentTarget.value.trim())}
    />
    {#if editor.adapterProblem}<p class="error">{editor.adapterProblem}</p>{/if}
  </section>

  {#if recipe}
    <section>
      <h3>Instruments <button class="mini" onclick={() => editor.addInstrument()}>Add</button></h3>
      {#each recipe.instruments as instrument (instrument.name)}
        <div class="card">
          <div class="line"><code>{instrument.name}</code><button class="mini danger" onclick={() => editor.set(["instruments", instrument.name], null)}>Remove</button></div>
          <select value={instrument.adapter} onchange={(event) => editor.set(["instruments", instrument.name, "adapter"], event.currentTarget.value)}>
            {#each editor.adapters as adapter (adapter.name)}
              <option value={adapter.name}>{adapter.name}{adapter.description ? ` — ${adapter.description}` : ""}</option>
            {/each}
            {#if !editor.adapters.some((adapter) => adapter.name === instrument.adapter)}
              <option value={instrument.adapter}>{instrument.adapter || "(none)"}</option>
            {/if}
          </select>
          <input class="wide" value={instrument.resource} list="visa-resources" placeholder="VISA address" onchange={(event) => editor.set(["instruments", instrument.name, "resource"], event.currentTarget.value.trim())} />
        </div>
      {/each}
      <button class="mini" onclick={() => void findResources()}>List VISA instruments</button>
      {#if resourcesProblem}<p class="muted">{resourcesProblem}</p>{/if}
      <datalist id="visa-resources">
        {#each resources as resource (resource)}<option value={resource}></option>{/each}
      </datalist>
    </section>

    {#each [{ section: "vars", title: "Variables", items: recipe.vars }, { section: "consts", title: "Constants", items: recipe.consts }] as const as group (group.section)}
      <section>
        <h3>{group.title} <button class="mini" onclick={() => editor.addNamed(group.section)}>Add</button></h3>
        {#each group.items as item (item.name)}
          <div class="line">
            <code class="name" title={item.name}>{item.name}</code>
            <input value={formatInput(item.value)} onchange={(event) => editor.setNamed(group.section, item.name, event.currentTarget.value, Array.isArray(item.value))} />
            <button class="mini danger" title="Remove" onclick={() => editor.set([group.section, item.name], null)}>×</button>
          </div>
        {/each}
      </section>
    {/each}

    <section>
      <h3>Pipeline</h3>
      <label>Record <input value={record} placeholder="all, or names" onchange={(event) => setRecord(event.currentTarget.value)} /></label>
      <label>CSV file <input value={String(recipe.pipeline.file_path ?? "")} placeholder="relative to the recipe" onchange={(event) => editor.set(["pipeline", "file_path"], event.currentTarget.value.trim())} /></label>
      <label>
        Mode
        <select value={String(recipe.pipeline.mode ?? "")} onchange={(event) => editor.set(["pipeline", "mode"], event.currentTarget.value)}>
          <option value="">default (safe)</option>
          <option value="safe">safe</option>
          <option value="realtime">realtime</option>
        </select>
      </label>
      <label>Buffer size <input value={String(recipe.pipeline.buffer_size ?? "")} inputmode="numeric" placeholder="default" onchange={(event) => editor.setNumber(["pipeline", "buffer_size"], event.currentTarget.value)} /></label>
      <label>API port <input value={String(recipe.pipeline.api_port ?? "")} inputmode="numeric" placeholder="none" onchange={(event) => editor.setNumber(["pipeline", "api_port"], event.currentTarget.value)} /></label>
    </section>

    <section>
      <h3>Run</h3>
      <label>Stop when <input value={recipe.stopWhen ?? ""} list={variablesList} placeholder="e.g. $ITER >= 100" onchange={(event) => editor.setCondition(["stop_when"], event.currentTarget.value)} /></label>
      <label>Expected iterations <input value={String(recipe.expectedIterations ?? "")} inputmode="numeric" onchange={(event) => editor.setNumber(["expected_iterations"], event.currentTarget.value)} /></label>
      <label>Float precision <input value={String(recipe.floatPrecision ?? "")} inputmode="numeric" placeholder="adapter's" onchange={(event) => editor.setNumber(["float_precision"], event.currentTarget.value)} /></label>
    </section>
  {/if}

  <section>
    <h3>Problems</h3>
    {#if editor.checkProblem}
      <p class="error">Not checked: {editor.checkProblem}</p>
    {:else if lines.length === 0}
      <p class="muted">{editor.checking ? "Checking…" : "None."}</p>
    {/if}
    {#each lines as line, index (index)}
      <p class={line.level === "error" ? "error" : line.level === "warning" ? "warning" : "muted"}>{line.text}</p>
    {/each}
  </section>
</aside>

<style>
  .sidebar {
    overflow-y: auto;
    padding: 8px 12px;
    border-left: 1px solid var(--border);
    font-size: 13px;
  }

  section {
    margin-bottom: 14px;
  }

  h3 {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin: 6px 0;
    font-size: 12px;
    color: var(--muted);
    font-weight: 600;
  }

  input,
  select {
    font: 12px var(--mono);
    padding: 3px 6px;
    border: 1px solid var(--border);
    border-radius: 4px;
    background: var(--bg);
    color: var(--fg);
    min-width: 0;
  }

  .wide,
  select {
    width: 100%;
    margin-bottom: 4px;
  }

  label {
    display: grid;
    grid-template-columns: 110px 1fr;
    align-items: center;
    gap: 6px;
    margin-bottom: 4px;
    color: var(--muted);
  }

  .line {
    display: flex;
    align-items: center;
    gap: 6px;
    margin-bottom: 4px;
  }

  .line input {
    flex: 1;
  }

  .name {
    width: 90px;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .card {
    padding: 6px;
    margin-bottom: 6px;
    border: 1px solid var(--border);
    border-radius: 6px;
  }

  .card .line {
    justify-content: space-between;
  }

  .mini {
    padding: 0 8px;
    font-size: 11px;
  }

  p {
    margin: 4px 0;
    word-break: break-word;
  }

  .error {
    color: var(--err);
  }

  .warning {
    color: var(--warn);
  }
</style>
