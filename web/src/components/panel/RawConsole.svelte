<!-- Commands that the adapter does not have, as in `operor repl`: write,
     query or read, with the session's terminations. Responses that are not
     text show in hexadecimal. -->
<script lang="ts">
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
  let log: HTMLOListElement;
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

<header>
  <h3>Raw commands</h3>
  {#if exchanges.length > 0}<button type="button" class="clear" onclick={() => (exchanges = [])}>Clear</button>{/if}
</header>
<ol class="log" bind:this={log} aria-live="polite">
  {#each exchanges as exchange (exchange.id)}
    {#if exchange.sent !== null}<li class="sent">{exchange.sent}</li>{/if}
    {#if exchange.received !== null}<li class="received">{exchange.received}</li>{/if}
    {#if exchange.failed !== null}<li class="failed">{exchange.failed}</li>{/if}
  {:else}
    <li class="muted hint">Commands the adapter does not have, e.g. <code>*IDN?</code></li>
  {/each}
</ol>
<form
  onsubmit={(event) => {
    event.preventDefault();
    void run(text.trim().endsWith("?") ? "query" : "write");
  }}
>
  <input type="text" aria-label="Command" placeholder="*IDN?" bind:value={text} disabled={!usable} />
  <button type="button" disabled={!usable} onclick={() => void run("write")}>Write</button>
  <button type="button" disabled={!usable} onclick={() => void run("query")}>Query</button>
  <button type="button" disabled={!usable} onclick={() => void run("read")}>Read</button>
</form>

<style>
  header {
    display: flex;
    align-items: center;
  }

  h3 {
    flex: 1;
    margin: 0;
    font-size: 13px;
  }

  .clear {
    padding: 0 8px;
    font-size: 12px;
  }

  .log {
    list-style: none;
    margin: 0;
    padding: 6px 8px;
    height: 160px;
    overflow-y: auto;
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: 6px;
    font-family: var(--mono);
    font-size: 12px;
  }

  .log li {
    white-space: pre-wrap;
    word-break: break-all;
  }

  .sent::before {
    content: "> ";
    color: var(--muted);
  }

  .received::before {
    content: "< ";
    color: var(--muted);
  }

  .failed {
    color: var(--err);
  }

  .hint {
    font-family: inherit;
  }

  form {
    display: flex;
    gap: 6px;
  }

  input {
    flex: 1;
    min-width: 0;
    font: inherit;
    font-family: var(--mono);
    padding: 4px 8px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--bg);
    color: var(--fg);
  }
</style>
