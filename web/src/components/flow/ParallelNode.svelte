<!-- A `parallel` group: its steps run side by side. -->
<script lang="ts">
  import type { Node, NodeProps } from "@xyflow/svelte";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import type { StepData } from "../../lib/recipe/layout";
  import type { Step } from "../../lib/recipe/model";
  import StepHandles from "./StepHandles.svelte";

  let { data }: NodeProps<Node<StepData>> = $props();
  const editor = getEditor();
  const step = $derived(data.step as Extract<Step, { kind: "parallel" }>);
</script>

<div class="flow-node flow-group" class:flow-has-problem={data.problems.length > 0} title={data.problems.join("\n")}>
  <StepHandles />
  <div class="flow-group-header">
    <div class="flow-line">
      <span class="flow-kind">parallel</span>
      <span class="flow-title muted">{step.steps.length === 0 ? "drop steps here" : "steps run side by side"}</span>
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
</div>
