<script lang="ts">
  import { app } from "../lib/app.svelte";

  const connection = $derived(app.connection);
  // operor and operord are released together; an operord left running from
  // an older install still answers, but may lack what this page uses.
  const mismatch = $derived(
    connection.status === "open" && app.info !== null && connection.operord.version !== app.info.version
      ? `operord ${connection.operord.version} is running, but this page is from operor ${app.info.version}. Stop it with 'operor daemon stop' when no run is in progress.`
      : null,
  );
</script>

<div class="status" title={mismatch ?? undefined}>
  {#if app.problem}
    <!-- The page says why it does not connect. -->
  {:else if connection.status === "open"}
    <span class="dot ok"></span>
    operord {connection.operord.version} (pid {connection.operord.pid})
    {#if mismatch}<span class="warn">version differs</span>{/if}
  {:else if connection.status === "connecting"}
    <span class="dot"></span> connecting…
  {:else}
    <span class="dot err"></span> {connection.reason}; reconnecting…
  {/if}
</div>

<style>
  .status {
    display: flex;
    align-items: center;
    gap: 6px;
    color: var(--muted);
    font-size: 13px;
  }

  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--muted);
  }

  .dot.ok {
    background: var(--ok);
  }

  .dot.err {
    background: var(--err);
  }

  .warn {
    color: var(--warn);
  }
</style>
