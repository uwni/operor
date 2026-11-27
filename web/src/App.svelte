<script lang="ts">
  import ActivityIcon from "@lucide/svelte/icons/activity";
  import CpuIcon from "@lucide/svelte/icons/cpu";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import KeyRoundIcon from "@lucide/svelte/icons/key-round";
  import TerminalIcon from "@lucide/svelte/icons/terminal";
  import WifiOffIcon from "@lucide/svelte/icons/wifi-off";
  import { onMount } from "svelte";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Empty from "$lib/components/ui/empty";
  import { Separator } from "$lib/components/ui/separator";
  import { Toaster } from "$lib/components/ui/sonner";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import ConnectionStatus from "./components/ConnectionStatus.svelte";
  import { app, start } from "./lib/app.svelte";
  import { exeName, tokenFragment } from "./lib/gateway.gen";
  import { route } from "./lib/route.svelte";
  import Editor from "./routes/Editor.svelte";
  import Instruments from "./routes/Instruments.svelte";
  import Panel from "./routes/Panel.svelte";
  import Recipes from "./routes/Recipes.svelte";
  import Repl from "./routes/Repl.svelte";
  import RunDetail from "./routes/RunDetail.svelte";
  import RunList from "./routes/RunList.svelte";

  const program = $derived(app.info?.exe_name ?? exeName);
  const fullWidth = $derived(route.current.name === "recipe");

  const navItems = [
    { label: "Runs", href: "#/", icon: ActivityIcon, active: () => route.current.name === "runs" || route.current.name === "run" },
    { label: "Recipes", href: "#/recipes", icon: FileCode2Icon, active: () => route.current.name === "recipes" || route.current.name === "recipe" },
    { label: "Instruments", href: "#/instruments", icon: CpuIcon, active: () => route.current.name === "instruments" || route.current.name === "panel" },
    { label: "REPL", href: "#/repl", icon: TerminalIcon, active: () => route.current.name === "repl" },
  ];

  onMount(() => {
    void start();
  });
</script>

<Tooltip.Provider delayDuration={250}>
  <div class="flex min-h-screen flex-col bg-background text-foreground">
    <header class="sticky top-0 z-30 flex h-12 shrink-0 items-center gap-3 border-b bg-background/95 px-4 backdrop-blur sm:px-6">
      <a href="#/" class="font-mono text-sm font-semibold tracking-tight text-foreground no-underline hover:text-primary">
        {program}
      </a>
      <Separator orientation="vertical" class="h-4 data-vertical:self-center" />
      <nav aria-label="Primary" class="flex flex-1 items-center gap-1 overflow-x-auto">
        {#each navItems as item (item.href)}
          {@const Icon = item.icon}
          <Button href={item.href} variant={item.active() ? "secondary" : "ghost"} size="sm">
            <Icon data-icon="inline-start" />
            {item.label}
          </Button>
        {/each}
      </nav>
      <ConnectionStatus />
    </header>

    <main class={cn("w-full flex-1", fullWidth ? "p-0" : "mx-auto max-w-[1400px] px-4 py-5 sm:px-6")}>
      {#if app.problem === "no-token" || app.problem === "wrong-token"}
        <Card.Root class="mx-auto my-12 max-w-lg">
          <Card.Content>
            <Empty.Root>
              <Empty.Header>
                <Empty.Media variant="icon">
                  <KeyRoundIcon />
                </Empty.Media>
                <Empty.Title>
                  {app.problem === "no-token" ? "This page needs its token" : "The token is not valid any more"}
                </Empty.Title>
                <Empty.Description>
                  Open the address that <code class="font-mono text-foreground">{program} web</code> printed in its terminal; it ends with
                  <code class="font-mono text-foreground">{tokenFragment}…</code>. Every start of
                  <code class="font-mono text-foreground">{program} web</code> makes a new token.
                </Empty.Description>
              </Empty.Header>
            </Empty.Root>
          </Card.Content>
        </Card.Root>
      {:else if app.problem === "no-gateway"}
        <Card.Root class="mx-auto my-12 max-w-lg">
          <Card.Content>
            <Empty.Root>
              <Empty.Header>
                <Empty.Media variant="icon">
                  <WifiOffIcon />
                </Empty.Media>
                <Empty.Title>{program} web is not running</Empty.Title>
                <Empty.Description>
                  Start it with <code class="font-mono text-foreground">{program} web</code> and open the address it prints.
                </Empty.Description>
              </Empty.Header>
            </Empty.Root>
          </Card.Content>
        </Card.Root>
      {:else if app.info === null}
        <div class="flex items-center justify-center gap-2 py-16 text-sm text-muted-foreground">
          <Spinner />
          <span>Connecting…</span>
        </div>
      {:else if route.current.name === "run"}
        {#key route.current.id}
          <RunDetail id={route.current.id} />
        {/key}
      {:else if route.current.name === "recipes"}
        <Recipes dir={route.current.dir} />
      {:else if route.current.name === "recipe"}
        {#key route.current.path}
          <Editor path={route.current.path} adapters={route.current.adapters} />
        {/key}
      {:else if route.current.name === "instruments"}
        <Instruments adapters={route.current.adapters} />
      {:else if route.current.name === "panel"}
        {#key `${route.current.adapters}\n${route.current.adapter}\n${route.current.resource}`}
          <Panel adapters={route.current.adapters} adapter={route.current.adapter} resource={route.current.resource} />
        {/key}
      {:else if route.current.name === "repl"}
        <Repl />
      {:else}
        <RunList />
      {/if}
    </main>
  </div>
  <Toaster theme="system" position="bottom-right" />
</Tooltip.Provider>
