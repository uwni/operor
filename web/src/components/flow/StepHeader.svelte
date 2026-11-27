<!-- A step's header: its kind and title, whether it has problems, and a
     button that gives it a guard when it has none. -->
<script lang="ts">
  import { getEditor } from "../../lib/recipe/context";
  import type { Path } from "../../lib/recipe/model";

  let { kind, title, path, guard, problems }: { kind: string; title: string; path: Path; guard: string | null; problems: string[] } = $props();
  const editor = getEditor();
</script>

<header class="flow-header">
  <span class="flow-kind">{kind}</span>
  <span class="flow-title" {title}>{title}</span>
  {#if problems.length > 0}
    <span class="flow-problem-mark" title={problems.join("\n")}>!</span>
  {/if}
  {#if guard === null}
    <button type="button" class="nodrag flow-mini" title="Run this step only when a condition holds" onclick={() => editor.set([...path, "if"], true)}>if</button>
  {/if}
</header>
