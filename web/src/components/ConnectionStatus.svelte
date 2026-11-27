<script lang="ts">
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import * as Alert from "$lib/components/ui/alert";
  import { Button } from "$lib/components/ui/button";
  import * as HoverCard from "$lib/components/ui/hover-card";
  import * as Popover from "$lib/components/ui/popover";
  import { Separator } from "$lib/components/ui/separator";
  import * as Sidebar from "$lib/components/ui/sidebar";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import StatusBadge from "./StatusBadge.svelte";
  import { app } from "../lib/app.svelte";
  import { fill } from "../lib/events";
  import { daemonExeName } from "../lib/gateway.gen";

  const sidebar = Sidebar.useSidebar();
  const contentSide = $derived<"top" | "right">(sidebar.isMobile ? "top" : "right");
  const connection = $derived(app.connection);
  const daemon = $derived(app.info?.daemon_exe_name ?? daemonExeName);
  // operor and operord are released together; an operord left running from
  // an older install still answers, but may lack what this page uses.
  const mismatch = $derived(
    connection.status === "open" && app.info !== null && connection.operord.version !== app.info.version
      ? fill(app.info.version_mismatch, { daemon_version: connection.operord.version })
      : null,
  );
</script>

<div class="flex min-w-0 flex-col gap-1.5 px-1.5 py-1">
  {#if app.problem}
    <!-- The page says why it does not connect. -->
  {:else if connection.status === "open"}
    <HoverCard.Root openDelay={200} closeDelay={100}>
      <HoverCard.Trigger>
        {#snippet child({ props })}
          <button
            type="button"
            class="inline-flex w-fit max-w-full cursor-default items-center rounded-full focus-visible:outline-none"
            {...props}
          >
            <StatusBadge tone="ok" label={`${daemon} ${connection.operord.version}`} class="max-w-full" />
          </button>
        {/snippet}
      </HoverCard.Trigger>
      <HoverCard.Content side={contentSide} align="end" sideOffset={8} class="w-72">
        <div class="flex flex-col gap-2.5 text-xs">
          <div class="flex items-center justify-between gap-2">
            <span class="font-medium text-foreground">Daemon connection</span>
            <StatusBadge tone="ok" label="Connected" />
          </div>
          <Separator />
          <dl class="grid grid-cols-[max-content_1fr] gap-x-3 gap-y-1">
            <dt class="text-muted-foreground">Daemon</dt>
            <dd class="truncate font-mono">{daemon} {connection.operord.version}</dd>
            <dt class="text-muted-foreground">PID</dt>
            <dd class="font-mono tabular-nums">{connection.operord.pid}</dd>
            {#if app.info}
              <dt class="text-muted-foreground">Gateway</dt>
              <dd class="truncate font-mono">{app.info.exe_name} {app.info.version}</dd>
              <dt class="text-muted-foreground">Directory</dt>
              <dd class="truncate font-mono" title={app.info.cwd}>{app.info.cwd}</dd>
            {/if}
          </dl>
          {#if mismatch}
            <Alert.Root>
              <TriangleAlertIcon />
              <Alert.Title>Version differs</Alert.Title>
              <Alert.Description class="font-mono text-xs whitespace-pre-wrap">{mismatch}</Alert.Description>
            </Alert.Root>
          {/if}
        </div>
      </HoverCard.Content>
    </HoverCard.Root>

    {#if mismatch}
      <Popover.Root>
        <Popover.Trigger>
          {#snippet child({ props })}
            <Button variant="outline" size="xs" class="w-fit" {...props}>
              <TriangleAlertIcon data-icon="inline-start" />
              Version differs
            </Button>
          {/snippet}
        </Popover.Trigger>
        <Popover.Content side={contentSide} align="end" sideOffset={8} class="w-80">
          <Popover.Header>
            <Popover.Title>Daemon version differs</Popover.Title>
            <Popover.Description class="font-mono text-xs whitespace-pre-wrap">{mismatch}</Popover.Description>
          </Popover.Header>
        </Popover.Content>
      </Popover.Root>
    {/if}
  {:else if connection.status === "connecting"}
    <StatusBadge tone="loading" label="Connecting…" />
  {:else}
    <Tooltip.Root>
      <Tooltip.Trigger>
        {#snippet child({ props })}
          <span class="inline-flex max-w-full" {...props}>
            <StatusBadge tone="error" label={`${connection.reason}; reconnecting…`} class="max-w-full" />
          </span>
        {/snippet}
      </Tooltip.Trigger>
      <Tooltip.Content side={contentSide} align="end" class="max-w-sm font-mono text-xs">
        {connection.reason}; reconnecting…
      </Tooltip.Content>
    </Tooltip.Root>
  {/if}
</div>
