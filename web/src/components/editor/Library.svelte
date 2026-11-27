<!-- The node library: the commands of each instrument's adapter, and the
     other kinds of steps. Drag one onto a task, or double-click it to add it
     at the end of the last task. -->
<script lang="ts">
  import { getEditor, stepDragType } from "../../lib/recipe/context";
  import type { NewStep } from "../../lib/recipe/edit";

  const editor = getEditor();
  const others: { step: NewStep; label: string; title: string }[] = [
    { step: { kind: "compute" }, label: "compute", title: "Computes an expression into a variable" },
    { step: { kind: "sleep" }, label: "wait", title: "Waits a number of milliseconds" },
    { step: { kind: "parallel" }, label: "parallel", title: "Steps on different instruments that run side by side" },
  ];

  function ondragstart(event: DragEvent, step: NewStep): void {
    event.dataTransfer?.setData(stepDragType, JSON.stringify(step));
    if (event.dataTransfer) event.dataTransfer.effectAllowed = "copy";
  }
</script>

<aside class="library">
  <h3>Steps</h3>
  {#each others as item (item.label)}
    <div class="item" role="listitem" draggable="true" title={item.title} ondragstart={(event) => ondragstart(event, item.step)} ondblclick={() => editor.appendStep(item.step)}>
      {item.label}
    </div>
  {/each}
  <button class="add" onclick={() => editor.addTask()}>Add a task</button>

  {#each editor.recipe?.instruments ?? [] as instrument (instrument.name)}
    <h3 title={instrument.adapter}>{instrument.name} <span class="muted">{instrument.adapter}</span></h3>
    {#each editor.commands(instrument.name) as command (command.name)}
      {@const call = editor.callName(instrument.name, command.name)}
      {@const step: NewStep | null = call === null ? null : { kind: "call", call }}
      <div
        class="item command"
        role="listitem"
        draggable={step !== null}
        title={command.description ?? ""}
        ondragstart={(event) => step && ondragstart(event, step)}
        ondblclick={() => step && editor.appendStep(step)}
      >
        <span class="cmd-name">{command.name}</span>{#if command.read}{" "}<span class="muted cmd-read">→ value</span>{/if}
      </div>
    {:else}
      <p class="muted">{editor.adapterDir === "" ? "No adapters yet." : `${instrument.adapter} has no commands here.`}</p>
    {/each}
  {:else}
    <p class="muted">Add instruments on the right to see their commands.</p>
  {/each}
</aside>

<style>
  .library {
    overflow-y: auto;
    padding: 8px 10px;
    border-right: 1px solid var(--border);
  }

  h3 {
    margin: 14px 0 6px;
    font-size: 12px;
    color: var(--muted);
    font-weight: 600;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .item {
    padding: 4px 8px;
    margin-bottom: 4px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--panel);
    cursor: grab;
    user-select: none;
    font-size: 13px;
  }

  .item.command {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
    font-family: var(--mono);
    font-size: 12px;
  }

  .cmd-name {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .cmd-read {
    flex: none;
    white-space: nowrap;
  }

  .item:hover {
    border-color: var(--accent);
  }

  .add {
    width: 100%;
    margin-top: 4px;
  }
</style>
