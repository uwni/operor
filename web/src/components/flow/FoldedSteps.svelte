<!-- What a folded task or parallel group hides: its steps and their problems.
     Clicking it shows them again. -->
<script lang="ts">
  import { getEditor } from "../../lib/recipe/context";
  import type { Folded } from "../../lib/recipe/layout";
  import type { Path } from "../../lib/recipe/model";

  let { path, folded }: { path: Path; folded: Folded } = $props();
  const editor = getEditor();
  const plural = (count: number, noun: string) => `${count} ${noun}${count === 1 ? "" : "s"}`;
</script>

<button type="button" class="nodrag flow-folded" onclick={() => editor.toggleFold(path)}>
  {plural(folded.steps, "step")} folded{#if folded.problems > 0}<span class="flow-problem-mark">, {plural(folded.problems, "problem")}</span>{/if}
</button>
