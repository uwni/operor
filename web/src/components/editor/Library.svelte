<!-- The node library: the commands of each instrument's adapter, and the
     other kinds of steps. Drag one onto a task, or double-click it to add it
     at the end of the last task. -->
<script lang="ts">
  import CalculatorIcon from "@lucide/svelte/icons/calculator";
  import ClockIcon from "@lucide/svelte/icons/clock";
  import GitForkIcon from "@lucide/svelte/icons/git-fork";
  import PlusIcon from "@lucide/svelte/icons/plus";
  import SearchIcon from "@lucide/svelte/icons/search";
  import XIcon from "@lucide/svelte/icons/x";
  import type { Component } from "svelte";
  import * as Accordion from "$lib/components/ui/accordion";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { ScrollArea } from "$lib/components/ui/scroll-area";
  import { Separator } from "$lib/components/ui/separator";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import { getEditor, stepDragType } from "../../lib/recipe/context";
  import type { NewStep } from "../../lib/recipe/edit";

  const editor = getEditor();
  const others: { step: NewStep; label: string; title: string; icon: Component }[] = [
    { step: { kind: "compute" }, label: "compute", title: "Computes an expression into a variable", icon: CalculatorIcon },
    { step: { kind: "sleep" }, label: "wait", title: "Waits a number of milliseconds", icon: ClockIcon },
    { step: { kind: "parallel" }, label: "parallel", title: "Steps on different instruments that run side by side", icon: GitForkIcon },
  ];

  let query = $state("");
  const needle = $derived(query.trim().toLowerCase());
  const filteredOthers = $derived(
    needle === "" ? others : others.filter((item) => item.label.includes(needle) || item.title.toLowerCase().includes(needle)),
  );

  const instrumentGroups = $derived.by(() =>
    (editor.recipe?.instruments ?? []).map((instrument) => {
      const allCommands = editor.commands(instrument.name);
      const commands =
        needle === ""
          ? allCommands
          : allCommands.filter(
              (cmd) =>
                cmd.name.toLowerCase().includes(needle) ||
                (cmd.description ?? "").toLowerCase().includes(needle) ||
                instrument.name.toLowerCase().includes(needle),
            );
      return { instrument, allCount: allCommands.length, commands };
    }),
  );

  const visibleGroups = $derived(needle === "" ? instrumentGroups : instrumentGroups.filter((group) => group.commands.length > 0));
  const openGroups = $derived(visibleGroups.map((group) => group.instrument.name));

  function ondragstart(event: DragEvent, step: NewStep): void {
    event.dataTransfer?.setData(stepDragType, JSON.stringify(step));
    if (event.dataTransfer) event.dataTransfer.effectAllowed = "copy";
  }
</script>

<aside class="flex h-full min-h-0 flex-col bg-card/50">
  <div class="shrink-0 border-b p-2.5">
    <InputGroup.Root>
      <InputGroup.Addon>
        <SearchIcon />
      </InputGroup.Addon>
      <InputGroup.Input class="text-xs" placeholder="Filter steps & commands…" bind:value={query} />
      {#if query !== ""}
        <InputGroup.Addon align="inline-end">
          <InputGroup.Button size="icon-xs" aria-label="Clear filter" onclick={() => (query = "")}>
            <XIcon />
          </InputGroup.Button>
        </InputGroup.Addon>
      {/if}
    </InputGroup.Root>
  </div>

  <ScrollArea class="min-h-0 flex-1">
    <div class="flex flex-col gap-3 p-3">
      {#if filteredOthers.length > 0 || needle === ""}
        <div class="flex flex-col gap-1.5">
          <h3 class="text-xs font-semibold tracking-wide text-muted-foreground uppercase">Steps</h3>
          <div role="list" class="flex flex-col gap-1">
            {#each filteredOthers as item (item.label)}
              {@const Icon = item.icon}
              <Tooltip.Root>
                <Tooltip.Trigger>
                  {#snippet child({ props })}
                    <div
                      class="flex cursor-grab items-center gap-2 rounded-md border bg-background px-2.5 py-1.5 text-xs font-medium transition-colors select-none hover:border-primary hover:bg-accent"
                      role="listitem"
                      draggable="true"
                      ondragstart={(event) => ondragstart(event, item.step)}
                      ondblclick={() => editor.appendStep(item.step)}
                      {...props}
                    >
                      <Icon class="size-3.5 shrink-0 text-muted-foreground" />
                      <span>{item.label}</span>
                    </div>
                  {/snippet}
                </Tooltip.Trigger>
                <Tooltip.Content side="right">{item.title}</Tooltip.Content>
              </Tooltip.Root>
            {/each}
          </div>
          {#if needle === ""}
            <Button variant="outline" size="sm" class="mt-1 w-full justify-start" onclick={() => editor.addTask()}>
              <PlusIcon data-icon="inline-start" />
              Add a task
            </Button>
          {/if}
        </div>
        <Separator />
      {/if}

      {#if visibleGroups.length > 0}
        <Accordion.Root type="multiple" value={openGroups}>
          {#each visibleGroups as group (group.instrument.name)}
            <Accordion.Item value={group.instrument.name} class="border-b-0">
              <Accordion.Trigger class="py-1.5 text-xs hover:no-underline">
                <div class="flex min-w-0 flex-1 items-center gap-1.5 pr-1">
                  <span class="truncate font-mono font-semibold text-foreground">{group.instrument.name}</span>
                  <Badge variant="secondary" class="font-mono text-[10px]">{group.commands.length}</Badge>
                </div>
              </Accordion.Trigger>
              <Accordion.Content class="pb-2">
                <div role="list" class="flex flex-col gap-1">
                  {#each group.commands as command (command.name)}
                    {@const call = editor.callName(group.instrument.name, command.name)}
                    {@const step: NewStep | null = call === null ? null : { kind: "call", call }}
                    <Tooltip.Root disabled={!command.description}>
                      <Tooltip.Trigger>
                        {#snippet child({ props })}
                          <div
                            class={cn(
                              "flex items-center justify-between gap-2 rounded-md border bg-background px-2.5 py-1.5 font-mono text-xs transition-colors select-none",
                              step !== null ? "cursor-grab hover:border-primary hover:bg-accent" : "cursor-not-allowed opacity-60",
                            )}
                            role="listitem"
                            draggable={step !== null}
                            ondragstart={(event) => step && ondragstart(event, step)}
                            ondblclick={() => step && editor.appendStep(step)}
                            {...props}
                          >
                            <span class="truncate">{command.name}</span>
                            {#if command.read}
                              <span class="shrink-0 text-[11px] text-muted-foreground">→ value</span>
                            {/if}
                          </div>
                        {/snippet}
                      </Tooltip.Trigger>
                      {#if command.description}
                        <Tooltip.Content side="right" class="max-w-xs text-xs">{command.description}</Tooltip.Content>
                      {/if}
                    </Tooltip.Root>
                  {:else}
                    <p class="text-xs text-muted-foreground">
                      {editor.adapterDir === "" ? "No adapters yet." : `${group.instrument.adapter} has no commands here.`}
                    </p>
                  {/each}
                </div>
              </Accordion.Content>
            </Accordion.Item>
          {/each}
        </Accordion.Root>
      {:else if needle !== ""}
        <div class="flex flex-col items-center gap-2 py-6 text-center text-xs text-muted-foreground">
          <p>No steps or commands match "{query}".</p>
          <Button variant="outline" size="xs" onclick={() => (query = "")}>Clear filter</Button>
        </div>
      {:else}
        <p class="text-xs text-muted-foreground">Add instruments in the Setup tab to see their commands.</p>
      {/if}
    </div>
  </ScrollArea>
</aside>
