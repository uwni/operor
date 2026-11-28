<!-- One axis of a task's `cross_join`: its variable name, its comma-separated
     constant values (typed by the variable's declaration in `vars`, or YAML
     scalars otherwise), a remove button, and a right-side handle to wire the
     variable to step arguments. -->
<script lang="ts">
  import { Handle, Position } from "@xyflow/svelte";
  import { argText, parseList, scalarType } from "../../lib/args";
  import { getEditor, scalarVarsList } from "../../lib/recipe/context";
  import type { CrossJoinAxis, Path } from "../../lib/recipe/model";
  import { errorText } from "../../lib/rpc";

  let { taskPath, index, axis, top }: { taskPath: Path; index: number; axis: CrossJoinAxis; top: number } = $props();
  const editor = getEditor();

  const declared = $derived(editor.recipe?.vars.find((entry) => entry.name === axis.name) ?? null);
  const type = $derived(declared ? scalarType(declared.value) : null);
  const valuesText = $derived(argText({ list: axis.values }));
  const valuesHint = $derived(type === "bool" ? "true, false" : type === "int" ? "1, 2, 3" : type === "float" ? "1.0, 2.0" : "values, comma-separated");

  let nameProblem = $state<string | null>(null);
  let valuesProblem = $state<string | null>(null);

  $effect(() => {
    void axis.name;
    nameProblem = null;
  });

  $effect(() => {
    void valuesText;
    void type;
    valuesProblem = null;
  });

  function commitName(event: Event & { currentTarget: HTMLInputElement }): void {
    const next = event.currentTarget.value.trim();
    if (next === axis.name) {
      nameProblem = null;
      return;
    }
    if (!editor.renameCrossJoinAxis(taskPath, index, next)) {
      nameProblem = `"${next}" is already an axis of this cross join`;
      event.currentTarget.value = axis.name;
      return;
    }
    nameProblem = null;
  }

  function commitValues(event: Event & { currentTarget: HTMLInputElement }): void {
    try {
      const item = type !== null && axis.name !== "" ? { name: axis.name, type } : undefined;
      editor.setCrossJoinValues(taskPath, index, parseList(event.currentTarget.value, item));
      valuesProblem = null;
    } catch (error) {
      valuesProblem = errorText(error);
    }
  }
</script>

<div class="flow-line">
  <input
    class="nodrag flow-input flow-axis-name"
    class:flow-missing={axis.name === "" || nameProblem !== null}
    value={axis.name}
    list={scalarVarsList}
    placeholder="variable"
    title={nameProblem ?? (type ? `${axis.name} (${type})` : axis.name === "" ? "variable name from vars" : "variable")}
    onchange={commitName}
  />
  <input
    class="nodrag flow-input"
    class:flow-missing={axis.values.length === 0 || valuesProblem !== null}
    value={valuesText}
    placeholder={valuesHint}
    title={valuesProblem ?? "values separated by commas; text in double quotes may hold commas"}
    onchange={commitValues}
  />
  <button
    type="button"
    class="nodrag flow-mini flow-axis-remove"
    aria-label={`Remove ${axis.name || "axis"}`}
    title="Remove axis"
    onclick={() => editor.removeCrossJoinAxis(taskPath, index)}
  >×</button>
  {#if axis.name !== ""}
    <Handle type="source" position={Position.Right} id={`axis:${axis.name}`} class="flow-result" style={`top: ${top}px`} />
  {/if}
</div>
