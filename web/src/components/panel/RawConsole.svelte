<!-- Commands that the adapter does not have, as in `operor repl`: write,
     query or read, with the session's terminations. Responses that are not
     text show in hexadecimal. -->
<script lang="ts">
  import EraserIcon from "@lucide/svelte/icons/eraser";
  import { Button } from "$lib/components/ui/button";
  import * as ButtonGroup from "$lib/components/ui/button-group";
  import * as Card from "$lib/components/ui/card";
  import * as CodeBlock from "$lib/components/ui/code-block";
  import * as InputGroup from "$lib/components/ui/input-group";
  import * as Kbd from "$lib/components/ui/kbd";
  import type { InstrumentPanel } from "../../lib/panel/panel.svelte";
  import { errorText } from "../../lib/rpc";

  let { panel }: { panel: InstrumentPanel } = $props();

  /** A command and what came back; requests wait for their turn, so answers come later. */
  interface Exchange {
    id: number;
    /** Null for a read. */
    sent: string | null;
    received: string | null;
    failed: string | null;
  }

  /** How many exchanges the console keeps. */
  const maxExchanges = 100;
  let text = $state("");
  let exchanges = $state<Exchange[]>([]);
  let nextId = 1;
  let log = $state<HTMLPreElement | null>(null);
  const usable = $derived(panel.sessionState === "open");

  async function run(kind: "write" | "query" | "read"): Promise<void> {
    const command = text.trim();
    if (kind !== "read" && command === "") return;
    exchanges = [...exchanges, { id: nextId, sent: kind === "read" ? null : command, received: null, failed: null }].slice(-maxExchanges);
    // The proxy that `exchanges` keeps, which changes reach the page through.
    const exchange = exchanges.find((found) => found.id === nextId)!;
    nextId++;
    scroll();
    try {
      exchange.received = await panel.raw(kind, command);
    } catch (error) {
      exchange.failed = errorText(error);
    }
    scroll();
  }

  function scroll(): void {
    queueMicrotask(() => log?.scrollTo({ top: log.scrollHeight }));
  }
</script>

<Card.Header>
  <Card.Title class="font-mono text-xs">Raw commands</Card.Title>
  {#if exchanges.length > 0}
    <Card.Action>
      <Button variant="ghost" size="xs" onclick={() => (exchanges = [])}>
        <EraserIcon data-icon="inline-start" />
        Clear
      </Button>
    </Card.Action>
  {/if}
</Card.Header>

<Card.Content class="flex flex-col gap-2">
  <CodeBlock.Root size="sm">
    <CodeBlock.Content bind:ref={log} wrap class="h-40" aria-live="polite">
      {#each exchanges as exchange (exchange.id)}
        {#if exchange.sent !== null}
          <CodeBlock.Line><span class="mr-1.5 select-none text-muted-foreground">&gt;</span>{exchange.sent}</CodeBlock.Line>
        {/if}
        {#if exchange.received !== null}
          <CodeBlock.Line><span class="mr-1.5 select-none text-muted-foreground">&lt;</span>{exchange.received}</CodeBlock.Line>
        {/if}
        {#if exchange.failed !== null}
          <CodeBlock.Line class="text-destructive">{exchange.failed}</CodeBlock.Line>
        {/if}
      {:else}
        <CodeBlock.Line class="font-sans text-muted-foreground">
          Commands the adapter does not have, e.g. *IDN?
        </CodeBlock.Line>
      {/each}
    </CodeBlock.Content>
  </CodeBlock.Root>

  <form
    class="flex flex-wrap items-center gap-2"
    onsubmit={(event) => {
      event.preventDefault();
      void run(text.trim().endsWith("?") ? "query" : "write");
    }}
  >
    <InputGroup.Root class="min-w-40 flex-1">
      <InputGroup.Input
        type="text"
        class="font-mono text-xs"
        aria-label="Command"
        placeholder="*IDN?"
        bind:value={text}
        disabled={!usable}
      />
      <InputGroup.Addon align="inline-end">
        <Kbd.Root>↵</Kbd.Root>
      </InputGroup.Addon>
    </InputGroup.Root>
    <ButtonGroup.Root>
      <Button type="button" variant="outline" size="sm" disabled={!usable} onclick={() => void run("write")}>Write</Button>
      <Button type="button" variant="outline" size="sm" disabled={!usable} onclick={() => void run("query")}>Query</Button>
      <Button type="button" variant="outline" size="sm" disabled={!usable} onclick={() => void run("read")}>Read</Button>
    </ButtonGroup.Root>
  </form>
</Card.Content>
