<!-- The REPL of `operor repl`, which `operor web` runs: its commands, in a
     terminal that edits the lines and goes through those typed before. -->
<script lang="ts">
  import { info } from "../lib/app.svelte";
  import { pageRepl } from "../lib/repl/terminal";

  const { repl, view } = pageRepl();

  function startAgain(): void {
    repl.start();
    view.terminal.focus();
  }
</script>

<section class="repl">
  <div class="heading">
    <h2>REPL</h2>
    <span class="muted">The commands of <code>{info().exe_name} repl</code>; <code>help</code> lists them.</span>
    <button onclick={() => view.terminal.clear()} title="Ctrl+L while typing">Clear</button>
  </div>
  <div class="terminal" {@attach (host) => view.attach(host)}></div>
  {#if repl.state.status === "ended"}
    <p class="ended">
      {repl.state.reason === null ? "The REPL ended." : `The REPL stopped: ${repl.state.reason}.`}
      <button onclick={startAgain}>Start a new one</button>
    </p>
  {/if}
</section>

<style>
  .repl {
    display: flex;
    flex-direction: column;
    height: calc(100vh - 120px);
    min-height: 320px;
  }

  .heading {
    display: flex;
    align-items: baseline;
    gap: 12px;
  }

  .heading h2 {
    margin: 0 0 12px;
  }

  .heading button {
    margin-left: auto;
  }

  .terminal {
    flex: 1;
    min-height: 0;
    padding: 8px 10px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
  }

  .terminal :global(.repl-terminal) {
    height: 100%;
  }

  .ended {
    margin: 8px 0 0;
    color: var(--muted);
  }
</style>
