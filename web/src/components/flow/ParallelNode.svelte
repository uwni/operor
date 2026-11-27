<!-- A `parallel` group: its steps run side by side. Folded, it shows only
     its header. -->
<script lang="ts">
  import ChevronDownIcon from "@lucide/svelte/icons/chevron-down";
  import ChevronRightIcon from "@lucide/svelte/icons/chevron-right";
  import type { Node, NodeProps } from "@xyflow/svelte";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import type { StepData } from "../../lib/recipe/layout";
  import type { Step } from "../../lib/recipe/model";
  import FoldedSteps from "./FoldedSteps.svelte";
  import StepHandles from "./StepHandles.svelte";

  let { data }: NodeProps<Node<StepData>> = $props();
  const editor = getEditor();
  const step = $derived(data.step as Extract<Step, { kind: "parallel" }>);
</script>

<div class="flow-node flow-group" class:flow-has-problem={data.problems.length > 0 || (data.folded?.problems ?? 0) > 0} title={data.problems.join("\n")}>
  <StepHandles />
  <div class="flow-group-header">
    <div class="flow-line">
      <button type="button" class="nodrag flow-fold" aria-label={data.folded ? "Show the steps" : "Fold the steps"} aria-expanded={data.folded === null} onclick={() => editor.toggleFold(step.path)}>
        {#if data.folded}
          <ChevronRightIcon class="size-3.5" />
        {:else}
          <ChevronDownIcon class="size-3.5" />
        {/if}
      </button>
      <span class="flow-kind">parallel</span>
      <span class="flow-title text-muted-foreground">{step.steps.length === 0 ? "drop steps here" : "steps run side by side"}</span>
    </div>
    <div class="flow-line">
      <span class="flow-kind">if</span>
      <input
        class="nodrag flow-input"
        value={step.if ?? ""}
        list={variablesList}
        placeholder="always"
        onchange={(event) => editor.setCondition([...step.path, "if"], event.currentTarget.value)}
      />
    </div>
  </div>
  {#if data.folded}<FoldedSteps path={step.path} folded={data.folded} />{/if}
</div>
