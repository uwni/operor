<!-- The REPL of `operor repl`, which `operor web` runs: its commands, in a
     terminal that edits the lines and goes through those typed before. -->
<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import EraserIcon from "@lucide/svelte/icons/eraser";
  import RotateCwIcon from "@lucide/svelte/icons/rotate-cw";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Kbd from "$lib/components/ui/kbd";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import { info } from "../lib/app.svelte";
  import { pageRepl } from "../lib/repl/terminal";

  const { repl, view } = pageRepl();
  const ended = $derived(repl.state.status === "ended");

  function startAgain(): void {
    repl.start();
    view.terminal.focus();
  }
</script>

<section class="flex h-[calc(100vh-5.5rem)] min-h-[340px] flex-col gap-3">
  <div class="flex flex-wrap items-center gap-3">
    <h1 class="text-lg font-semibold tracking-tight">REPL</h1>
    <Badge variant={ended ? "secondary" : "outline"} class="font-mono">
      <span class={cn("size-1.5 shrink-0 rounded-full", ended ? "bg-muted-foreground" : "bg-status-ok")} aria-hidden="true"></span>
      {ended ? "ended" : "connected"}
    </Badge>
    <span class="flex items-center gap-1.5 text-xs text-muted-foreground">
      <span>Commands of <code class="font-mono">{info().exe_name} repl</code>; type</span>
      <Kbd.Root>help</Kbd.Root>
      <span>to list them.</span>
    </span>
    <div class="ml-auto flex items-center gap-2">
      {#if ended}
        <Button size="sm" onclick={startAgain}>
          <RotateCwIcon data-icon="inline-start" />
          Start a new one
        </Button>
      {/if}
      <Tooltip.Root>
        <Tooltip.Trigger>
          {#snippet child({ props })}
            <Button variant="outline" size="sm" onclick={() => view.terminal.clear()} {...props}>
              <EraserIcon data-icon="inline-start" />
              Clear
            </Button>
          {/snippet}
        </Tooltip.Trigger>
        <Tooltip.Content class="flex items-center gap-1.5">
          <span>Clear terminal</span>
          <Kbd.Group>
            <Kbd.Root>Ctrl</Kbd.Root>
            <Kbd.Root>L</Kbd.Root>
          </Kbd.Group>
        </Tooltip.Content>
      </Tooltip.Root>
    </div>
  </div>

  {#if repl.state.status === "ended"}
    <Alert.Root>
      <CircleAlertIcon />
      <Alert.Title>REPL session ended</Alert.Title>
      <Alert.Description>
        {repl.state.reason === null ? "The REPL ended." : `The REPL stopped: ${repl.state.reason}.`}
      </Alert.Description>
      <Alert.Action>
        <Button size="xs" onclick={startAgain}>
          <RotateCwIcon data-icon="inline-start" />
          Restart
        </Button>
      </Alert.Action>
    </Alert.Root>
  {/if}

  <Card.Root class="flex min-h-0 flex-1 flex-col overflow-hidden py-0">
    <div class="terminal-host min-h-0 flex-1 bg-muted p-2.5" {@attach (host) => view.attach(host)}></div>
  </Card.Root>
</section>

<style>
  .terminal-host :global(.repl-terminal) {
    height: 100%;
  }
</style>
