<!-- A task, or the teardown: a frame around its steps, with the task's name,
     its loop, its cross join or guard conditions and whether it counts as an
     iteration. Folded, it shows only that. -->
<script lang="ts">
  import { Handle, Position, type Node, type NodeProps } from "@xyflow/svelte";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import type { GroupData } from "../../lib/recipe/layout";
  import FoldedSteps from "./FoldedSteps.svelte";

  let { data }: NodeProps<Node<GroupData>> = $props();
  const editor = getEditor();
  const task = $derived(data.task);
  /** The middle of the header's first line. */
  const headerMiddle = 17;
  /** E.g. "voltage (3) × channel (2): 6 runs", and each variable's values for its title. */
  const crossJoin = $derived.by(() => {
    const axes = task?.crossJoin;
    if (!axes) return null;
    const runs = axes.reduce((count, axis) => count * axis.values.length, 1);
    return {
      summary: `${axes.map((axis) => `${axis.name} (${axis.values.length})`).join(" × ")}: ${runs} run${runs === 1 ? "" : "s"}`,
      values: axes.map((axis) => `${axis.name}: ${axis.values.join(", ")}`).join("\n"),
    };
  });
</script>

{#snippet fold()}
  <button type="button" class="nodrag flow-fold" aria-label={data.folded ? "Show the steps" : "Fold the steps"} aria-expanded={data.folded === null} onclick={() => editor.toggleFold(data.path)}>
    {data.folded ? "▸" : "▾"}
  </button>
{/snippet}

<div
  class="flow-node flow-group"
  class:flow-task={task !== null}
  class:flow-has-problem={data.problems.length > 0 || (data.folded?.problems ?? 0) > 0}
  title={data.problems.join("\n")}
>
  <!-- Tasks go from left to right; the arrows between them meet their headers. -->
  <Handle type="target" position={Position.Left} id="in" class="flow-order" style="top: {headerMiddle}px" isConnectable={false} />
  {#if task}
    <div class="flow-group-header">
      <div class="flow-line">
        {@render fold()}
        <span class="flow-kind">task</span>
        <input class="nodrag flow-input" value={task.name} onchange={(event) => editor.set([...task.path, "name"], event.currentTarget.value.trim())} />
        <label class="nodrag flow-kind" title="Counts as an iteration: increments $ITER and writes a frame">
          <input type="checkbox" checked={task.iter} onchange={(event) => editor.set([...task.path, "iter"], event.currentTarget.checked ? null : false)} />
          iteration
        </label>
      </div>
      <div class="flow-line">
        {#if crossJoin}
          <!-- Edited in the YAML for now; a task with one has no while. -->
          <span class="flow-kind" title="Runs the steps once for every combination of these values">cross join</span>
          <span class="flow-title flow-cross-join" title={crossJoin.values}>{crossJoin.summary}</span>
        {:else}
          <span class="flow-kind">while</span>
          <input
            class="nodrag flow-input"
            value={task.while ?? ""}
            list={variablesList}
            placeholder="once"
            onchange={(event) => editor.setCondition([...task.path, "while"], event.currentTarget.value)}
          />
        {/if}
        <span class="flow-kind">if</span>
        <input
          class="nodrag flow-input"
          value={task.if ?? ""}
          list={variablesList}
          placeholder="always"
          onchange={(event) => editor.setCondition([...task.path, "if"], event.currentTarget.value)}
        />
      </div>
    </div>
  {:else}
    <div class="flow-group-header">
      <div class="flow-line">{@render fold()}<span class="flow-kind">teardown</span></div>
      <div class="flow-line flow-note">runs after the tasks, however they ended</div>
    </div>
  {/if}
  {#if data.folded}<FoldedSteps path={data.path} folded={data.folded} />{/if}
  <Handle type="source" position={Position.Right} id="out" class="flow-order" style="top: {headerMiddle}px" isConnectable={false} />
</div>
