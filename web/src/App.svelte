<script lang="ts">
  import KeyRoundIcon from "@lucide/svelte/icons/key-round";
  import WifiOffIcon from "@lucide/svelte/icons/wifi-off";
  import { ModeWatcher } from "mode-watcher";
  import { onMount } from "svelte";
  import * as Card from "$lib/components/ui/card";
  import * as Empty from "$lib/components/ui/empty";
  import * as Sidebar from "$lib/components/ui/sidebar";
  import { Toaster } from "$lib/components/ui/sonner";
  import { Spinner } from "$lib/components/ui/spinner";
  import AppSidebar from "./components/AppSidebar.svelte";
  import SiteHeader from "./components/SiteHeader.svelte";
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
  import Settings from "./routes/Settings.svelte";

  const program = $derived(app.info?.exe_name ?? exeName);
  const fullBleed = $derived(route.current.name === "recipe");

  onMount(() => {
    void start();
  });
</script>

<ModeWatcher />
<Sidebar.Provider
  style="--sidebar-width: calc(var(--spacing) * 72); --header-height: calc(var(--spacing) * 12);"
>
  <AppSidebar variant="inset" />
  <Sidebar.Inset class="min-w-0">
    <SiteHeader />
    <div class="flex flex-1 flex-col">
      <div class="@container/main flex flex-1 flex-col gap-2">
        {#if app.problem === "no-token" || app.problem === "wrong-token"}
          <div class="px-4 py-4 md:py-6 lg:px-6">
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
          </div>
        {:else if app.problem === "no-gateway"}
          <div class="px-4 py-4 md:py-6 lg:px-6">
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
          </div>
        {:else if app.info === null}
          <div class="flex flex-1 items-center justify-center gap-2 py-16 text-sm text-muted-foreground">
            <Spinner />
            <span>Connecting…</span>
          </div>
        {:else if fullBleed && route.current.name === "recipe"}
          {#key route.current.path}
            <Editor path={route.current.path} adapters={route.current.adapters} />
          {/key}
        {:else}
          <div class="flex flex-1 flex-col gap-4 px-4 py-4 md:gap-6 md:py-6 lg:px-6">
            {#if route.current.name === "run"}
              {#key route.current.id}
                <RunDetail id={route.current.id} />
              {/key}
            {:else if route.current.name === "recipes"}
              <Recipes dir={route.current.dir} />
            {:else if route.current.name === "instruments"}
              <Instruments adapters={route.current.adapters} />
            {:else if route.current.name === "panel"}
              {#key `${route.current.adapters}\n${route.current.adapter}\n${route.current.resource}`}
                <Panel adapters={route.current.adapters} adapter={route.current.adapter} resource={route.current.resource} />
              {/key}
            {:else if route.current.name === "repl"}
              <Repl />
            {:else if route.current.name === "settings"}
              <Settings />
            {:else}
              <RunList />
            {/if}
          </div>
        {/if}
      </div>
    </div>
  </Sidebar.Inset>
</Sidebar.Provider>
<Toaster position="bottom-right" />
