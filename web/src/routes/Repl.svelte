<!-- The REPL of `operor repl`, which `operor web` runs: its commands, in a
     terminal that edits the lines and goes through those typed before. -->
<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import EraserIcon from "@lucide/svelte/icons/eraser";
  import RotateCwIcon from "@lucide/svelte/icons/rotate-cw";
  import { mode } from "mode-watcher";
  import * as Alert from "$lib/components/ui/alert";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Kbd from "$lib/components/ui/kbd";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import StatusBadge from "../components/StatusBadge.svelte";
  import { info } from "../lib/app.svelte";
  import { pageRepl } from "../lib/repl/terminal";
  import { errorText } from "../lib/rpc";

  const { repl, view } = pageRepl();
  const ended = $derived(repl.state.status === "ended");
  /** Why the terminal could not start, until it is tried again. */
  let terminalProblem = $state<string | null>(null);
  /** Each try shows the terminal in a new host. */
  let terminalTries = $state(0);

  // In the colors mode-watcher gives the page, as the charts are.
  $effect(() => {
    view.setDark(mode.current === "dark");
  });

  function startAgain(): void {
    repl.start();
    view.terminal.focus();
  }

  function showTerminal(host: HTMLElement): () => void {
    return view.attach(host, (error) => {
      terminalProblem = errorText(error);
    });
  }

  function tryTerminalAgain(): void {
    terminalProblem = null;
    terminalTries += 1;
  }
</script>

<section class="flex h-[calc(100svh-var(--header-height)-4rem)] min-h-[340px] flex-col gap-3">
  <div class="flex flex-wrap items-center gap-3">
    <StatusBadge tone={ended ? "muted" : "ok"} label={ended ? "Ended" : "Connected"} />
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
        <Tooltip.Trigger onclick={() => repl.clear()}>
          {#snippet child({ props })}
            <Button variant="outline" size="sm" {...props}>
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

  {#if terminalProblem !== null}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Terminal could not start</Alert.Title>
      <Alert.Description>{terminalProblem}</Alert.Description>
      <Alert.Action>
        <Button size="xs" onclick={tryTerminalAgain}>Retry</Button>
      </Alert.Action>
    </Alert.Root>
  {/if}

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

  <Card.Root class="flex min-h-0 flex-1 flex-col">
    <Card.Content class="flex min-h-0 flex-1 flex-col">
      {#key terminalTries}
        <div class="terminal-host min-h-0 flex-1 overflow-hidden rounded-lg bg-muted p-2.5" {@attach showTerminal}></div>
      {/key}
    </Card.Content>
  </Card.Root>
</section>

<style>
  .terminal-host :global(.repl-terminal) {
    position: relative;
    width: 100%;
    height: 100%;
    outline: none;
  }
</style>
