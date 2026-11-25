<!-- An instrument's panel (docs/daemon/web-ui-pages.md, 8.3.6): its
     controls, readings and raw commands, laid out as the panel file next to
     the adapter says. While the panel is open it holds the instrument. -->
<script lang="ts">
  import { onMount } from "svelte";
  import ControlView from "../components/panel/ControlView.svelte";
  import RawConsole from "../components/panel/RawConsole.svelte";
  import ReadingView from "../components/panel/ReadingView.svelte";
  import WidgetSettings from "../components/panel/WidgetSettings.svelte";
  import { InstrumentPanel } from "../lib/panel/panel.svelte";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  let { adapters, adapter, resource }: { adapters: string; adapter: string; resource: string } = $props();

  // The page is recreated for another instrument (App keys it by its route).
  // svelte-ignore state_referenced_locally
  const panel = new InstrumentPanel(adapters, adapter, resource);
  let dragging = $state<number | null>(null);
  let saveProblem = $state<string | null>(null);

  onMount(() => {
    panel.start();
    const warn = (event: BeforeUnloadEvent) => {
      if (panel.dirty) event.preventDefault();
    };
    addEventListener("beforeunload", warn);
    return () => {
      removeEventListener("beforeunload", warn);
      panel.stop();
    };
  });

  const status = $derived.by(() => {
    if (panel.connection.status !== "open") return { text: "Not connected", tone: "muted" };
    switch (panel.sessionState) {
      case "open":
        return { text: "In use by this panel", tone: "ok" };
      case "opening":
        return { text: "Opening…", tone: "muted" };
      case "released":
        return { text: "Released", tone: "muted" };
      case "closed":
        return { text: "Not in use", tone: "warn" };
    }
  });

  async function save(): Promise<void> {
    saveProblem = null;
    try {
      await panel.save();
    } catch (error) {
      saveProblem = errorText(error);
    }
  }

  function drop(target: number): void {
    if (dragging === null || dragging === target) return;
    panel.move(dragging, panel.placed.findIndex((entry) => entry.id === target));
    dragging = null;
  }
</script>

<section class="page">
  <header class="bar">
    <div class="title">
      <h2>{panel.adapter?.description ?? adapter}</h2>
      <span class="muted"><code>{resource}</code> · {adapter} · <a href={href({ name: "instruments", adapters })}>other instrument</a></span>
    </div>
    <span class="status {status.tone}">{status.text}</span>
    {#if panel.sessionState === "open"}
      <button type="button" title="Close the session, so that runs can use the instrument" onclick={() => void panel.release()}>Release</button>
    {:else if panel.sessionState !== "opening" && panel.connection.status === "open" && panel.adapter}
      <button type="button" onclick={() => void panel.use()}>Use</button>
    {/if}
    <span class="spacer"></span>
    {#if panel.waiting > 1}<span class="muted">{panel.waiting} requests waiting</span>{/if}
    <button type="button" disabled={panel.sessionState !== "open"} onclick={() => panel.readAll()}>Read all</button>
    <button type="button" aria-pressed={panel.editing} class:on={panel.editing} onclick={() => (panel.editing = !panel.editing)}>{panel.editing ? "Done" : "Edit layout"}</button>
    {#if panel.dirty || (panel.editing && !panel.hasFile)}
      <button type="button" class="primary" onclick={() => void save()}>Save layout</button>
    {/if}
  </header>

  {#if panel.problem}<p class="error">{panel.problem}</p>{/if}
  {#if panel.sessionProblem}<p class="error">{panel.sessionProblem}</p>{/if}
  {#if panel.layoutProblem}<p class="warning">{panel.layoutProblem}</p>{/if}
  {#if saveProblem}<p class="error">The layout could not be saved: {saveProblem}</p>{/if}
  {#if panel.editing}
    <p class="muted note">
      {panel.hasFile ? "The layout is kept in" : "There is no panel file yet, so this is the adapter's layout; saving keeps it in"}
      <code>{panel.layoutPath}</code>, for all instruments with this adapter. Drag widgets to move them.
    </p>
  {/if}

  <div class="grid">
    {#each panel.placed as entry, index (entry.id)}
      {@const widget = entry.widget}
      {@const command = widget.kind === "raw" ? null : panel.command(widget.command)}
      <article
        class="widget panel"
        class:wide={widget.kind === "raw" || (widget.kind === "reading" && (widget.style === "gauge" || widget.style === "trend"))}
        class:dragging={dragging === entry.id}
        draggable={panel.editing}
        ondragstart={(event) => {
          dragging = entry.id;
          event.dataTransfer?.setData("text/plain", String(entry.id));
        }}
        ondragend={() => (dragging = null)}
        ondragover={(event) => {
          if (dragging !== null) event.preventDefault();
        }}
        ondrop={(event) => {
          event.preventDefault();
          drop(entry.id);
        }}
      >
        {#if widget.kind === "control"}
          <ControlView {panel} id={entry.id} control={widget} />
        {:else if widget.kind === "reading"}
          <ReadingView {panel} id={entry.id} reading={widget} />
        {:else}
          <RawConsole {panel} />
        {/if}
        {#if panel.editing}
          {#if widget.kind !== "raw" && command}
            <WidgetSettings {widget} {command} />
          {/if}
          <div class="edit">
            <button type="button" aria-label="Move earlier" disabled={index === 0} onclick={() => panel.move(entry.id, index - 1)}>←</button>
            <button type="button" aria-label="Move later" disabled={index === panel.placed.length - 1} onclick={() => panel.move(entry.id, index + 1)}>→</button>
            <span class="spacer"></span>
            <button type="button" class="danger" onclick={() => panel.remove(entry.id)}>Remove</button>
          </div>
        {/if}
      </article>
    {/each}
  </div>

  {#if panel.editing && panel.adapter}
    <section class="unplaced">
      <h3>Not on the panel</h3>
      {#if panel.unplaced.length === 0 && panel.placed.some((entry) => entry.widget.kind === "raw")}
        <p class="muted">Every command of the adapter is on the panel.</p>
      {:else}
        <ul>
          {#each panel.unplaced as command (command.name)}
            <li>
              <button type="button" onclick={() => panel.add(command)}>Add</button>
              <code>{command.name}</code>
              <span class="muted">{command.read === null ? "control" : "reading"}{command.description ? ` · ${command.description}` : ""}</span>
            </li>
          {/each}
          {#if !panel.placed.some((entry) => entry.widget.kind === "raw")}
            <li><button type="button" onclick={() => panel.addRaw()}>Add</button> raw commands</li>
          {/if}
        </ul>
      {/if}
    </section>
  {/if}
</section>

<style>
  .bar {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
    margin-bottom: 12px;
  }

  .title {
    display: grid;
  }

  h2 {
    margin: 0;
    font-size: 18px;
  }

  .status {
    padding: 2px 10px;
    border-radius: 999px;
    border: 1px solid currentColor;
    font-size: 12px;
  }

  .ok {
    color: var(--ok);
  }

  .warn {
    color: var(--warn);
  }

  .spacer {
    flex: 1;
  }

  button.on,
  button.primary {
    border-color: var(--accent);
    color: var(--accent);
  }

  .error {
    color: var(--err);
  }

  .warning {
    color: var(--warn);
  }

  .note {
    font-size: 12px;
  }

  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(240px, 1fr));
    gap: 12px;
    align-items: start;
  }

  .widget {
    display: grid;
    gap: 8px;
    min-width: 0;
  }

  .widget.wide {
    grid-column: span 2;
  }

  .widget.dragging {
    opacity: 0.4;
  }

  .widget[draggable="true"] {
    cursor: grab;
  }

  .edit {
    display: flex;
    gap: 6px;
  }

  .edit button {
    padding: 2px 8px;
  }

  .unplaced {
    margin-top: 20px;
  }

  .unplaced h3 {
    font-size: 14px;
  }

  .unplaced ul {
    list-style: none;
    padding: 0;
    display: grid;
    gap: 4px;
  }

  .unplaced li {
    display: flex;
    align-items: baseline;
    gap: 8px;
  }

  .unplaced button {
    padding: 0 8px;
  }

  @media (max-width: 560px) {
    .widget.wide {
      grid-column: auto;
    }
  }
</style>
