<!-- A control: a command that reads nothing, sent with what its inputs hold
     when a switch, an option or a slider changes, on Enter in a text field,
     or with the button. -->
<script lang="ts">
  import { defaultInput, type Control } from "../../lib/panel/layout";
  import type { InstrumentPanel } from "../../lib/panel/panel.svelte";
  import { formatAge } from "../../lib/panel/values";
  import ArgField from "./ArgField.svelte";

  let { panel, id, control }: { panel: InstrumentPanel; id: number; control: Control } = $props();

  const command = $derived(panel.command(control.command));
  const request = $derived(panel.state(id));
  const usable = $derived(panel.sessionState === "open");
  /** Made with the widget, for a command the adapter has. */
  const inputs = $derived(panel.inputs[id] ?? {});
</script>

<header>
  <h3 title={command?.description ?? undefined}>{control.label || control.command}</h3>
</header>
{#if command === null}
  <p class="error">The adapter has no command {control.command} any more.</p>
{:else}
  {#if command.args.length > 0}
    <div class="args">
      {#each command.args as arg (arg.name)}
        <ArgField
          {arg}
          bind:value={inputs[arg.name]}
          style={control.inputs[arg.name] ?? defaultInput(arg)}
          range={control.ranges[arg.name]}
          disabled={!usable}
          oncommit={() => panel.send(id)}
        />
      {/each}
    </div>
  {/if}
  <footer>
    <button type="button" disabled={!usable || request.pending} onclick={() => panel.send(id)}>{command.args.length > 0 ? "Send" : control.label || control.command}</button>
    {#if request.error}
      <span class="error" title={request.error}>{request.error}</span>
    {:else if request.pending}
      <span class="muted">Sending…</span>
    {:else if request.at !== null}
      <span class="muted">Sent {formatAge(request.at, panel.now)}</span>
    {/if}
  </footer>
{/if}

<style>
  h3 {
    margin: 0;
    font-size: 13px;
    font-family: var(--mono);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .args {
    display: grid;
    gap: 6px;
  }

  footer {
    display: flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
  }

  footer span {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    font-size: 12px;
  }

  .error {
    color: var(--err);
  }
</style>
