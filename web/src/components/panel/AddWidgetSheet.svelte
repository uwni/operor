<!-- Searchable side Sheet for adding unused adapter commands or the raw
     commands console back onto an instrument panel while editing layout. -->
<script lang="ts">
  import PlusIcon from "@lucide/svelte/icons/plus";
  import TerminalIcon from "@lucide/svelte/icons/terminal";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Command from "$lib/components/ui/command";
  import * as Sheet from "$lib/components/ui/sheet";
  import type { InstrumentPanel } from "../../lib/panel/panel.svelte";

  let { panel }: { panel: InstrumentPanel } = $props();

  const missingRaw = $derived(!panel.placed.some((entry) => entry.widget.kind === "raw"));
  const availableCount = $derived(panel.unplaced.length + (missingRaw ? 1 : 0));
</script>

<Sheet.Root>
  <Sheet.Trigger>
    {#snippet child({ props })}
      <Button variant="outline" size="sm" disabled={availableCount === 0} {...props}>
        <PlusIcon data-icon="inline-start" />
        Add widget
        {#if availableCount > 0}
          <Badge variant="secondary" class="ml-0.5 font-mono text-[10px]">{availableCount}</Badge>
        {/if}
      </Button>
    {/snippet}
  </Sheet.Trigger>
  <Sheet.Content side="right" class="flex flex-col data-[side=right]:sm:max-w-md">
    <Sheet.Header>
      <Sheet.Title>Add widget</Sheet.Title>
      <Sheet.Description>Add unused adapter commands or the raw console onto this panel.</Sheet.Description>
    </Sheet.Header>

    <div class="min-h-0 flex-1 px-4 pb-4">
      <Command.Root class="h-full rounded-lg border">
        <Command.Input placeholder="Search commands…" />
        <Command.List class="max-h-none flex-1">
          <Command.Empty>No matching commands available.</Command.Empty>
          {#if panel.unplaced.length > 0}
            <Command.Group heading="Adapter commands">
              {#each panel.unplaced as command (command.name)}
                <Command.Item
                  value={`${command.name} ${command.description ?? ""}`}
                  onSelect={() => panel.add(command)}
                >
                  <PlusIcon class="text-muted-foreground" />
                  <div class="flex min-w-0 flex-1 flex-col gap-0.5">
                    <div class="flex items-center justify-between gap-2">
                      <span class="truncate font-mono text-xs font-medium">{command.name}</span>
                      <Badge variant="secondary" class="shrink-0 text-[10px]">
                        {command.read === null ? "control" : "reading"}
                      </Badge>
                    </div>
                    {#if command.description}
                      <span class="truncate text-xs text-muted-foreground">{command.description}</span>
                    {/if}
                  </div>
                </Command.Item>
              {/each}
            </Command.Group>
          {/if}
          {#if missingRaw}
            <Command.Group heading="Utilities">
              <Command.Item value="raw commands console scpi visa" onSelect={() => panel.addRaw()}>
                <TerminalIcon class="text-muted-foreground" />
                <div class="flex min-w-0 flex-1 flex-col gap-0.5">
                  <span class="text-xs font-medium">Raw commands console</span>
                  <span class="text-xs text-muted-foreground">Send raw write, query, or read strings</span>
                </div>
              </Command.Item>
            </Command.Group>
          {/if}
        </Command.List>
      </Command.Root>
    </div>
  </Sheet.Content>
</Sheet.Root>
