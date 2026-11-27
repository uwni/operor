<script lang="ts">
  import ArrowDownIcon from "@lucide/svelte/icons/arrow-down";
  import SearchIcon from "@lucide/svelte/icons/search";
  import TerminalIcon from "@lucide/svelte/icons/terminal";
  import XIcon from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as CodeBlock from "$lib/components/ui/code-block";
  import * as Empty from "$lib/components/ui/empty";
  import * as InputGroup from "$lib/components/ui/input-group";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import { cn } from "$lib/utils";
  import type { LogLine } from "../lib/events";

  type LevelFilter = "all" | "issues" | "dry_run";

  let { lines, hiddenLines }: { lines: LogLine[]; hiddenLines: number } = $props();

  let query = $state("");
  let level = $state<LevelFilter>("all");
  let container = $state<HTMLPreElement | null>(null);
  let pinned = $state(true);

  const issueCount = $derived(lines.filter((line) => line.level === "warning" || line.level === "error").length);
  const dryCount = $derived(lines.filter((line) => line.level === "dry_run").length);

  const filtered = $derived.by(() => {
    const q = query.trim().toLowerCase();
    return lines.filter((line) => {
      if (level === "issues" && line.level !== "warning" && line.level !== "error") return false;
      if (level === "dry_run" && line.level !== "dry_run") return false;
      if (q !== "" && !line.text.toLowerCase().includes(q)) return false;
      return true;
    });
  });

  const copyableText = $derived(filtered.map((line) => line.text).join("\n"));

  $effect(() => {
    void lines.length;
    if (pinned && container) {
      requestAnimationFrame(() => container?.scrollTo({ top: container.scrollHeight }));
    }
  });

  function onScroll(): void {
    if (!container) return;
    pinned = container.scrollHeight - container.scrollTop - container.clientHeight < 24;
  }

  function jumpToBottom(): void {
    pinned = true;
    container?.scrollTo({ top: container.scrollHeight, behavior: "smooth" });
  }
</script>

<Card.Root size="sm">
  <Card.Header>
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex flex-col gap-0.5">
        <Card.Title>Event log</Card.Title>
        <Card.Description>
          {filtered.length}{filtered.length !== lines.length ? ` of ${lines.length}` : ""}
          {lines.length === 1 ? " line" : " lines"}{#if hiddenLines > 0} · {hiddenLines} earlier lines hidden{/if}
        </Card.Description>
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <InputGroup.Root class="w-56">
          <InputGroup.Addon>
            <SearchIcon />
          </InputGroup.Addon>
          <InputGroup.Input class="text-xs" placeholder="Search log…" bind:value={query} />
          {#if query !== ""}
            <InputGroup.Addon align="inline-end">
              <InputGroup.Button size="icon-xs" aria-label="Clear log filter" onclick={() => (query = "")}>
                <XIcon />
              </InputGroup.Button>
            </InputGroup.Addon>
          {/if}
        </InputGroup.Root>

        <ToggleGroup.Root
          type="single"
          variant="outline"
          size="sm"
          value={level}
          onValueChange={(next) => {
            if (next === "all" || next === "issues" || next === "dry_run") level = next;
          }}
        >
          <ToggleGroup.Item value="all">All</ToggleGroup.Item>
          <ToggleGroup.Item value="issues">
            Warn &amp; Err
            {#if issueCount > 0}
              <Badge variant="destructive" class="ml-1 font-mono text-[10px]">{issueCount}</Badge>
            {/if}
          </ToggleGroup.Item>
          {#if dryCount > 0}
            <ToggleGroup.Item value="dry_run">Dry run ({dryCount})</ToggleGroup.Item>
          {/if}
        </ToggleGroup.Root>

        {#if !pinned && filtered.length > 0}
          <Button variant="outline" size="xs" onclick={jumpToBottom}>
            <ArrowDownIcon data-icon="inline-start" />
            Latest
          </Button>
        {/if}
      </div>
    </div>
  </Card.Header>
  <Card.Content>
    {#if lines.length === 0}
      <div class="rounded-lg border bg-muted/30 px-4 py-8 text-center font-mono text-xs text-muted-foreground">
        Waiting for log output…
      </div>
    {:else if filtered.length === 0}
      <Empty.Root class="py-8">
        <Empty.Header>
          <Empty.Media variant="icon">
            <SearchIcon />
          </Empty.Media>
          <Empty.Title>No matching log lines</Empty.Title>
          <Empty.Description>Adjust the level filter or search term to see all log entries.</Empty.Description>
        </Empty.Header>
        <Empty.Content>
          <Button
            variant="outline"
            size="sm"
            onclick={() => {
              query = "";
              level = "all";
            }}
          >
            Reset filter
          </Button>
        </Empty.Content>
      </Empty.Root>
    {:else}
      <CodeBlock.Root size="sm">
        <CodeBlock.Header class="border-b pb-1.5">
          <CodeBlock.Title class="font-mono text-xs text-muted-foreground">
            <TerminalIcon />
            run output
          </CodeBlock.Title>
          <CodeBlock.Actions>
            <CodeBlock.CopyButton value={copyableText} onclick={() => toast.success("Log copied")} />
          </CodeBlock.Actions>
        </CodeBlock.Header>
        <CodeBlock.Content bind:ref={container} wrap class="log max-h-[60vh]" onscroll={onScroll}>
          {#if hiddenLines > 0}
            <CodeBlock.Line class="text-muted-foreground">… {hiddenLines} earlier lines are not shown</CodeBlock.Line>
          {/if}
          {#each filtered as line, i (i)}
            <CodeBlock.Line
              class={cn(
                line.level === "warning" && "text-status-warn",
                line.level === "error" && "text-status-err",
                line.level === "dry_run" && "text-status-dry",
                line.level === "state" && "italic text-muted-foreground",
              )}
              code={line.text}
            />
          {/each}
        </CodeBlock.Content>
      </CodeBlock.Root>
    {/if}
  </Card.Content>
</Card.Root>
