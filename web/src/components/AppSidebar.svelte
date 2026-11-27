<script lang="ts">
  import ActivityIcon from "@lucide/svelte/icons/activity";
  import CpuIcon from "@lucide/svelte/icons/cpu";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import SettingsIcon from "@lucide/svelte/icons/settings";
  import TerminalIcon from "@lucide/svelte/icons/terminal";
  import type { ComponentProps } from "svelte";
  import * as Sidebar from "$lib/components/ui/sidebar";
  import ConnectionStatus from "./ConnectionStatus.svelte";
  import { app } from "../lib/app.svelte";
  import { exeName } from "../lib/gateway.gen";
  import { route } from "../lib/route.svelte";

  let { ...restProps }: ComponentProps<typeof Sidebar.Root> = $props();

  const program = $derived(app.info?.exe_name ?? exeName);

  const navItems = [
    {
      title: "Runs",
      url: "#/",
      icon: ActivityIcon,
      active: () => route.current.name === "runs" || route.current.name === "run",
    },
    {
      title: "Recipes",
      url: "#/recipes",
      icon: FileCode2Icon,
      active: () => route.current.name === "recipes" || route.current.name === "recipe",
    },
    {
      title: "Instruments",
      url: "#/instruments",
      icon: CpuIcon,
      active: () => route.current.name === "instruments" || route.current.name === "panel",
    },
    {
      title: "REPL",
      url: "#/repl",
      icon: TerminalIcon,
      active: () => route.current.name === "repl",
    },
  ];
</script>

<Sidebar.Root collapsible="offcanvas" {...restProps}>
  <Sidebar.Header>
    <Sidebar.Menu>
      <Sidebar.MenuItem>
        <Sidebar.MenuButton class="data-[slot=sidebar-menu-button]:!p-1.5">
          {#snippet child({ props })}
            <a href="#/" {...props}>
              <ActivityIcon class="!size-5" />
              <span class="text-base font-semibold">{program}</span>
            </a>
          {/snippet}
        </Sidebar.MenuButton>
      </Sidebar.MenuItem>
    </Sidebar.Menu>
  </Sidebar.Header>
  <Sidebar.Content>
    <Sidebar.Group>
      <Sidebar.GroupContent class="flex flex-col gap-2">
        <Sidebar.Menu>
          {#each navItems as item (item.title)}
            <Sidebar.MenuItem>
              <Sidebar.MenuButton isActive={item.active()} tooltipContent={item.title}>
                {#snippet child({ props })}
                  <a href={item.url} {...props}>
                    <item.icon />
                    <span>{item.title}</span>
                  </a>
                {/snippet}
              </Sidebar.MenuButton>
            </Sidebar.MenuItem>
          {/each}
        </Sidebar.Menu>
      </Sidebar.GroupContent>
    </Sidebar.Group>
    <Sidebar.Group class="mt-auto">
      <Sidebar.GroupContent>
        <Sidebar.Menu>
          <Sidebar.MenuItem>
            <Sidebar.MenuButton isActive={route.current.name === "settings"} tooltipContent="Settings">
              {#snippet child({ props })}
                <a href="#/settings" {...props}>
                  <SettingsIcon />
                  <span>Settings</span>
                </a>
              {/snippet}
            </Sidebar.MenuButton>
          </Sidebar.MenuItem>
        </Sidebar.Menu>
      </Sidebar.GroupContent>
    </Sidebar.Group>
  </Sidebar.Content>
  <Sidebar.Footer>
    <ConnectionStatus />
  </Sidebar.Footer>
</Sidebar.Root>
