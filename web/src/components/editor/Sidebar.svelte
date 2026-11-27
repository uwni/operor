<!-- The recipe inspector: tabbed between Setup (adapters & instruments),
     Config (variables, constants, pipeline & run) and Problems (diagnostics). -->
<script lang="ts">
  import { Badge } from "$lib/components/ui/badge";
  import { ScrollArea } from "$lib/components/ui/scroll-area";
  import * as Tabs from "$lib/components/ui/tabs";
  import { app } from "../../lib/app.svelte";
  import { logLines } from "../../lib/events";
  import { getEditor } from "../../lib/recipe/context";
  import ConfigTab from "./ConfigTab.svelte";
  import ProblemsTab from "./ProblemsTab.svelte";
  import SetupTab from "./SetupTab.svelte";

  export type InspectorTab = "setup" | "config" | "problems";

  let { tab = $bindable<InspectorTab>("setup") }: { tab?: InspectorTab } = $props();

  const editor = getEditor();
  const lines = $derived(app.info ? [...editor.adapterEvents, ...editor.events].flatMap((event) => logLines(event, app.info!)) : []);
</script>

<aside class="flex h-full min-h-0 flex-col bg-card/50 text-xs">
  <Tabs.Root bind:value={tab} class="flex min-h-0 flex-1 flex-col gap-0">
    <div class="shrink-0 border-b px-3 py-2">
      <Tabs.List class="w-full">
        <Tabs.Trigger value="setup" class="text-xs">Setup</Tabs.Trigger>
        <Tabs.Trigger value="config" class="text-xs">Config</Tabs.Trigger>
        <Tabs.Trigger value="problems" class="text-xs">
          Problems
          {#if lines.length > 0}
            <Badge variant={editor.valid ? "secondary" : "destructive"} class="ml-1 font-mono text-[10px]">{lines.length}</Badge>
          {/if}
        </Tabs.Trigger>
      </Tabs.List>
    </div>

    <ScrollArea class="min-h-0 flex-1">
      <div class="p-3">
        <Tabs.Content value="setup" class="mt-0">
          <SetupTab />
        </Tabs.Content>
        <Tabs.Content value="config" class="mt-0">
          <ConfigTab />
        </Tabs.Content>
        <Tabs.Content value="problems" class="mt-0">
          <ProblemsTab {lines} />
        </Tabs.Content>
      </div>
    </ScrollArea>
  </Tabs.Root>
</aside>
