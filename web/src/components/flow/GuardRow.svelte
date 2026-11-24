<!-- A step's guard: the step is skipped when the expression is false. Empty removes it. -->
<script lang="ts">
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import type { Path } from "../../lib/recipe/model";

  let { path, guard }: { path: Path; guard: string } = $props();
  const editor = getEditor();
</script>

<div class="flow-row">
  <span class="flow-label">if</span>
  <input
    class="nodrag flow-input"
    value={guard}
    list={variablesList}
    placeholder="empty: always"
    onchange={(event) => editor.setCondition([...path, "if"], event.currentTarget.value)}
  />
</div>
