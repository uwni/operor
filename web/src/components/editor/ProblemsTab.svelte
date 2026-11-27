<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CircleCheckIcon from "@lucide/svelte/icons/circle-check";
  import InfoIcon from "@lucide/svelte/icons/info";
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import * as Alert from "$lib/components/ui/alert";
  import * as Empty from "$lib/components/ui/empty";
  import { Spinner } from "$lib/components/ui/spinner";
  import { cn } from "$lib/utils";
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
    <Empty.Root class="py-10">
      <Empty.Header>
        <Empty.Media variant="icon">
          {#if editor.checking}
            <Spinner />
          {:else}
            <CircleCheckIcon class="text-status-ok" />
          {/if}
        </Empty.Media>
        <Empty.Title class="text-sm">{editor.checking ? "Checking recipe…" : "No problems found"}</Empty.Title>
        <Empty.Description class="text-xs">
          {editor.checking ? "Validating against the selected adapters." : "This recipe compiled cleanly and is ready to run."}
        </Empty.Description>
      </Empty.Header>
    </Empty.Root>
  {:else}
    {#each lines as line, index (index)}
      <div
        class={cn(
          "flex items-start gap-2 rounded-md border px-2.5 py-2 font-mono text-[11px] break-words",
          line.level === "error"
            ? "border-destructive/30 bg-destructive/10 text-destructive"
            : line.level === "warning"
              ? "border-status-warn/30 bg-status-warn/10 text-status-warn"
              : "bg-muted/50 text-muted-foreground",
        )}
      >
        {#if line.level === "error"}
          <CircleAlertIcon class="mt-0.5 size-3.5 shrink-0" />
        {:else if line.level === "warning"}
          <TriangleAlertIcon class="mt-0.5 size-3.5 shrink-0" />
        {:else}
          <InfoIcon class="mt-0.5 size-3.5 shrink-0" />
        {/if}
        <span class="min-w-0 flex-1 whitespace-pre-wrap">{line.text}</span>
      </div>
    {/each}
  {/if}
</div>
