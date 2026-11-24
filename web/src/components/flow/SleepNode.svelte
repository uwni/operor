<!-- A `sleep_ms` step. -->
<script lang="ts">
  import type { Node, NodeProps } from "@xyflow/svelte";
  import { getEditor } from "../../lib/recipe/context";
  import type { StepData } from "../../lib/recipe/layout";
  import type { Step } from "../../lib/recipe/model";
  import GuardRow from "./GuardRow.svelte";
  import StepHandles from "./StepHandles.svelte";
  import StepHeader from "./StepHeader.svelte";

  let { data }: NodeProps<Node<StepData>> = $props();
  const editor = getEditor();
  const step = $derived(data.step as Extract<Step, { kind: "sleep" }>);
</script>

<div class="flow-node" class:flow-has-problem={data.problems.length > 0}>
  <StepHandles />
  <StepHeader kind="wait" title="" path={step.path} guard={step.if} problems={data.problems} />
  <div class="flow-row">
    <span class="flow-label">ms</span>
    <input
      class="nodrag flow-input"
      value={String(step.ms)}
      inputmode="numeric"
      onchange={(event) => editor.setNumber([...step.path, "sleep_ms"], event.currentTarget.value)}
    />
  </div>
  {#if step.if !== null}
    <GuardRow path={step.path} guard={step.if} />
  {/if}
</div>
