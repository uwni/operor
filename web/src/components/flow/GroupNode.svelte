<!-- A task, or the teardown: a frame around its steps, with the task's name,
     its loop, its cross join or guard conditions and whether it counts as an
     iteration. Folded, it shows only that. -->
<script lang="ts">
  import ChevronDownIcon from "@lucide/svelte/icons/chevron-down";
  import ChevronRightIcon from "@lucide/svelte/icons/chevron-right";
  import { Handle, Position, type Node, type NodeProps } from "@xyflow/svelte";
  import { argText } from "../../lib/args";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import { sizes, type GroupData } from "../../lib/recipe/layout";
  import CrossJoinAxisRow from "./CrossJoinAxisRow.svelte";
  import FoldedSteps from "./FoldedSteps.svelte";

  let { data }: NodeProps<Node<GroupData>> = $props();
  const editor = getEditor();
  const task = $derived(data.task);
  /** The middle of the header's first line. */
  const headerMiddle = 17;
  const iter = $derived(task === null ? null : (task.iter ?? data.defaultIter ?? data.outline?.iter ?? null));
  const runs = $derived(
    data.outline?.cross_join ? `${data.outline.cross_join.combinations} run${data.outline.cross_join.combinations === 1 ? "" : "s"}` : null,
  );
  const hasBlankAxis = $derived((task?.crossJoin ?? []).some((axis) => axis.name === ""));
  const axisTop = (index: number) => headerMiddle + (index + 2) * sizes.row;
  /** E.g. "voltage (3) × channel (2): 6 runs", and each variable's values for its title when folded. */
  const crossJoin = $derived.by(() => {
    const axes = task?.crossJoin;
    if (!axes) return null;
    const outline = data.outline?.cross_join ?? null;
    const summaryAxes = outline
      ? outline.axes.map((axis) => `${axis.name} (${axis.count})`).join(" × ")
      : axes.map((axis) => `${axis.name} (${axis.values.length})`).join(" × ");
    const suffix = runs ? `: ${runs}` : "";
    const lines = axes.map((axis) => `${axis.name}: ${argText({ list: axis.values })}`);
    if (task?.if) lines.push(`if: ${task.if}`);
    return {
      summary: summaryAxes ? `${summaryAxes}${suffix}` : "no axes",
      values: lines.join("\n"),
    };
  });
</script>

{#snippet fold()}
  <button type="button" class="nodrag flow-fold" aria-label={data.folded ? "Show the steps" : "Fold the steps"} aria-expanded={data.folded === null} onclick={() => editor.toggleFold(data.path)}>
    {#if data.folded}
      <ChevronRightIcon class="size-3.5" />
    {:else}
      <ChevronDownIcon class="size-3.5" />
    {/if}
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
    <div class="flow-group-header" class:flow-group-cross-join={task.crossJoin !== null && data.folded === null}>
      <div class="flow-line">
        {@render fold()}
        <span class="flow-kind">task</span>
        <input class="nodrag flow-input" value={task.name} onchange={(event) => editor.set([...task.path, "name"], event.currentTarget.value.trim())} />
        <label class="nodrag flow-kind" title="Counts as an iteration: increments $ITER and writes a frame">
          <input
            type="checkbox"
            checked={iter ?? false}
            disabled={iter === null}
            onchange={(event) => editor.set([...task.path, "iter"], event.currentTarget.checked === data.defaultIter ? null : event.currentTarget.checked)}
          />
          iteration
        </label>
      </div>
      {#if crossJoin !== null && data.folded !== null}
        <div class="flow-line">
          <span class="flow-kind" title="Runs the steps once for every combination of these values">cross join</span>
          <span class="flow-title flow-cross-join" title={crossJoin.values}>{crossJoin.summary}</span>
        </div>
      {:else}
        <div class="flow-line">
          <select
            class="nodrag flow-input flow-mode"
            aria-label="Task loop mode"
            value={task.crossJoin !== null ? "cross_join" : "while"}
            onchange={(event) => editor.setTaskMode(task.path, event.currentTarget.value === "cross_join" ? "cross_join" : "while")}
          >
            <option value="while">while</option>
            <option value="cross_join">cross join</option>
          </select>
          {#if task.crossJoin === null}
            <input
              class="nodrag flow-input"
              value={task.while ?? ""}
              list={variablesList}
              placeholder="once"
              onchange={(event) => editor.setCondition([...task.path, "while"], event.currentTarget.value)}
            />
          {:else if runs !== null}
            <span class="flow-badge" title="Total combinations">{runs}</span>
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
        {#if task.crossJoin !== null}
          {#each task.crossJoin as axis, index (index)}
            <CrossJoinAxisRow taskPath={task.path} {index} {axis} top={axisTop(index)} />
          {/each}
          <div class="flow-line">
            <button
              type="button"
              class="nodrag flow-mini"
              disabled={hasBlankAxis}
              title={hasBlankAxis ? "Name the blank axis first" : "Add a variable axis to the cross join"}
              onclick={() => editor.addCrossJoinAxis(task.path)}
            >+ axis</button>
            {#if task.crossJoin.length === 0}
              <span class="text-muted-foreground">add a variable to sweep</span>
            {/if}
          </div>
        {/if}
      {/if}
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
