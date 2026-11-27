<script lang="ts">
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as HoverCard from "$lib/components/ui/hover-card";
  import * as Popover from "$lib/components/ui/popover";
  import { Separator } from "$lib/components/ui/separator";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { app } from "../lib/app.svelte";
  import { fill } from "../lib/events";
  import { daemonExeName } from "../lib/gateway.gen";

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

<div class="flex items-center gap-2">
  {#if app.problem}
    <!-- The page says why it does not connect. -->
  {:else if connection.status === "open"}
    <HoverCard.Root openDelay={200} closeDelay={100}>
      <HoverCard.Trigger>
        {#snippet child({ props })}
          <button type="button" class="inline-flex cursor-default items-center rounded-full focus-visible:outline-none" {...props}>
            <Badge variant="outline" class="font-mono">
              <span class="size-1.5 shrink-0 rounded-full bg-status-ok" aria-hidden="true"></span>
              {daemon} {connection.operord.version}
            </Badge>
          </button>
        {/snippet}
      </HoverCard.Trigger>
      <HoverCard.Content align="end" class="w-72">
        <div class="flex flex-col gap-2.5 text-xs">
          <div class="flex items-center justify-between gap-2">
            <span class="font-medium text-foreground">Daemon connection</span>
            <Badge variant="outline" class="font-mono">
              <span class="size-1.5 shrink-0 rounded-full bg-status-ok" aria-hidden="true"></span>
              connected
            </Badge>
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
              <TriangleAlertIcon class="text-status-warn" />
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
            <Button variant="outline" size="xs" {...props}>
              <TriangleAlertIcon data-icon="inline-start" class="text-status-warn" />
              Version differs
            </Button>
          {/snippet}
        </Popover.Trigger>
        <Popover.Content align="end" class="w-80">
          <Popover.Header>
            <Popover.Title>Daemon version differs</Popover.Title>
            <Popover.Description class="font-mono text-xs whitespace-pre-wrap">{mismatch}</Popover.Description>
          </Popover.Header>
        </Popover.Content>
      </Popover.Root>
    {/if}
  {:else if connection.status === "connecting"}
    <Badge variant="secondary">
      <Spinner data-icon="inline-start" />
      Connecting…
    </Badge>
  {:else}
    <Tooltip.Root>
      <Tooltip.Trigger>
        {#snippet child({ props })}
          <span class="inline-flex max-w-xs" {...props}>
            <Badge variant="destructive" class="max-w-full truncate">
              <span class="size-1.5 shrink-0 rounded-full bg-destructive" aria-hidden="true"></span>
              <span class="truncate">{connection.reason}; reconnecting…</span>
            </Badge>
          </span>
        {/snippet}
      </Tooltip.Trigger>
      <Tooltip.Content align="end" class="max-w-sm font-mono text-xs">
        {connection.reason}; reconnecting…
      </Tooltip.Content>
    </Tooltip.Root>
  {/if}
</div>
