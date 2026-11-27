<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CircleCheckIcon from "@lucide/svelte/icons/circle-check";
  import InfoIcon from "@lucide/svelte/icons/info";
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import * as Alert from "$lib/components/ui/alert";
  import * as Empty from "$lib/components/ui/empty";
  import { Spinner } from "$lib/components/ui/spinner";
  import type { LogLine } from "../../lib/events";
  import { getEditor } from "../../lib/recipe/context";

  let { lines }: { lines: LogLine[] } = $props();
  const editor = getEditor();
</script>

<div class="flex flex-col gap-2">
  {#if editor.checkProblem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Recipe not checked</Alert.Title>
      <Alert.Description class="text-xs">{editor.checkProblem}</Alert.Description>
    </Alert.Root>
  {:else if lines.length === 0}
    <Empty.Root>
      <Empty.Header>
        <Empty.Media variant="icon">
          {#if editor.checking}
            <Spinner />
          {:else}
            <CircleCheckIcon />
          {/if}
        </Empty.Media>
        <Empty.Title>{editor.checking ? "Checking recipe…" : "No problems found"}</Empty.Title>
        <Empty.Description>
          {editor.checking ? "Validating against the selected adapters." : "This recipe compiled cleanly and is ready to run."}
        </Empty.Description>
      </Empty.Header>
    </Empty.Root>
  {:else}
    {#each lines as line, index (index)}
      <Alert.Root variant={line.level === "error" ? "destructive" : "default"}>
        {#if line.level === "error"}
          <CircleAlertIcon />
        {:else if line.level === "warning"}
          <TriangleAlertIcon />
        {:else}
          <InfoIcon />
        {/if}
        <Alert.Description class="font-mono text-xs whitespace-pre-wrap">{line.text}</Alert.Description>
      </Alert.Root>
    {/each}
  {/if}
</div>
