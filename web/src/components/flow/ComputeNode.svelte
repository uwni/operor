<!-- A `compute` step: an expression and the variable its value goes to. -->
<script lang="ts">
  import { Handle, Position, type Node, type NodeProps } from "@xyflow/svelte";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import { sizes, type StepData } from "../../lib/recipe/layout";
  import type { Step } from "../../lib/recipe/model";
  import GuardRow from "./GuardRow.svelte";
  import StepHandles from "./StepHandles.svelte";
  import StepHeader from "./StepHeader.svelte";

  let { data }: NodeProps<Node<StepData>> = $props();
  const editor = getEditor();
  const step = $derived(data.step as Extract<Step, { kind: "compute" }>);
</script>

<div class="flow-node" class:flow-has-problem={data.problems.length > 0}>
  <StepHandles />
  <StepHeader kind="compute" title={step.assign ? `→ ${step.assign}` : ""} path={step.path} guard={step.if} problems={data.problems} />
  <div class="flow-row">
    <span class="flow-label">value</span>
    <input
      class="nodrag flow-input"
      value={step.compute}
      list={variablesList}
      placeholder={"e.g. ${a} * 2"}
      onchange={(event) => editor.set([...step.path, "compute"], event.currentTarget.value)}
    />
  </div>
  <div class="flow-row">
    <span class="flow-label">result</span>
    <input
      class="nodrag flow-input"
      class:flow-missing={step.assign === ""}
      value={step.assign}
      placeholder="variable"
      onchange={(event) => editor.set([...step.path, "assign"], event.currentTarget.value.trim())}
    />
    <Handle type="source" position={Position.Right} id="result" class="flow-result" style={`top: ${sizes.header + sizes.row * 1.5}px`} />
  </div>
  {#if step.if !== null}
    <GuardRow path={step.path} guard={step.if} />
  {/if}
</div>
