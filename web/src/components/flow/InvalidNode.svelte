<!-- A step that is none of the kinds a recipe has; the problems say what is wrong. -->
<script lang="ts">
  import type { Node, NodeProps } from "@xyflow/svelte";
  import type { StepData } from "../../lib/recipe/layout";
  import StepHandles from "./StepHandles.svelte";

  let { data }: NodeProps<Node<StepData>> = $props();
</script>

<div class="flow-node flow-has-problem" title={data.problems.join("\n")}>
  <StepHandles />
  <header class="flow-header"><span class="flow-kind">step</span></header>
  <div class="flow-row flow-note">not a call, compute, sleep_ms or parallel step</div>
</div>
