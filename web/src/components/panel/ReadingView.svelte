<!-- A reading: what a command read, shown in the reading's style. Numbers
     outside the alarm limits are red; a value that is not a number shows
     as text, and a list or object as all its parts. -->
<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import RefreshCwIcon from "@lucide/svelte/icons/refresh-cw";
  import { mergeProps } from "bits-ui";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import { Progress } from "$lib/components/ui/progress";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import type { Reading } from "../../lib/panel/layout";
  import { shownPart, type InstrumentPanel } from "../../lib/panel/panel.svelte";
  import { formatAge, formatNumber, isAlarm, partsOf } from "../../lib/panel/values";
  import Gauge from "./Gauge.svelte";
  import SevenSegment from "./SevenSegment.svelte";
  import Sparkline from "./Sparkline.svelte";

  let { panel, id, reading }: { panel: InstrumentPanel; id: number; reading: Reading } = $props();

  const command = $derived(panel.command(reading.command));
  const request = $derived(panel.state(id));
  const shown = $derived(request.value === null ? null : shownPart(reading, request.value));
  const alarm = $derived(typeof shown === "number" && isAlarm(shown, reading.low, reading.high));
  /** The fixed arguments, e.g. "channel 1". */
  const fixed = $derived(
    Object.entries(reading.values)
      .filter(([, value]) => value !== "")
      .map(([name, value]) => `${name} ${value}`)
      .join(", "),
  );
  /** The scale of bars: the reading's, or from 0 to what it read. */
  const scale = $derived.by(() => {
    const seen = typeof shown === "number" ? [...request.history, shown] : request.history;
    const bottom = reading.min ?? Math.min(0, ...seen);
    const top = reading.max ?? Math.max(bottom + 1, ...seen.map((value) => value * 1.2));
    return { bottom, top };
  });
  const fill = $derived(typeof shown === "number" ? Math.min(100, Math.max(0, ((shown - scale.bottom) / (scale.top - scale.bottom)) * 100)) : 0);
</script>

<Card.Header>
  <Card.Title class="truncate font-mono" title={command?.description ?? undefined}>
    {reading.label || reading.command}{reading.part !== null ? ` [${reading.part}]` : ""}
  </Card.Title>
  {#if fixed}
    <Card.Description class="font-mono">{fixed}</Card.Description>
  {/if}
  <Card.Action>
    <Tooltip.Root>
      <Tooltip.Trigger>
        {#snippet child({ props })}
          {@const buttonProps = mergeProps(props, { onclick: () => panel.read(id) })}
          <Button
            variant="ghost"
            size="icon-xs"
            aria-label="Read {reading.label || reading.command} now"
            {...buttonProps}
            disabled={panel.sessionState !== "open" || request.pending}
          >
            {#if request.pending}
              <Spinner />
            {:else}
              <RefreshCwIcon />
            {/if}
          </Button>
        {/snippet}
      </Tooltip.Trigger>
      <Tooltip.Content>Read now</Tooltip.Content>
    </Tooltip.Root>
  </Card.Action>
</Card.Header>

<Card.Content class="flex flex-col gap-2.5">
  <div class="flex min-h-14 flex-col justify-center gap-1.5">
    {#if command === null}
      <Alert.Root variant="destructive">
        <CircleAlertIcon />
        <Alert.Description class="text-xs">The adapter has no command {reading.command} any more.</Alert.Description>
      </Alert.Root>
    {:else if request.value === null}
      <p class="text-xs text-muted-foreground">
        {reading.interval > 0 && panel.sessionState === "open" ? "Waiting for the first read…" : "Not read yet"}
      </p>
    {:else if shown === null}
      <dl class="grid grid-cols-[auto_1fr] gap-x-2.5 gap-y-0.5 font-mono text-xs">
        {#each partsOf(request.value) as part (part.key)}
          <dt class="text-muted-foreground">{part.key}</dt>
          <dd class="break-all tabular-nums">{typeof part.value === "number" ? formatNumber(part.value, reading.digits) : String(part.value)}</dd>
        {/each}
      </dl>
    {:else if typeof shown === "boolean"}
      {#if reading.style === "text"}
        <output class="font-mono text-2xl tabular-nums">{shown ? "true" : "false"}</output>
      {:else}
        <span class="light" class:on={shown} role="img" aria-label={shown ? "on" : "off"}></span>
      {/if}
    {:else if typeof shown === "string"}
      <output class="font-mono text-xs break-all">{shown}</output>
    {:else if reading.style === "gauge"}
      <Gauge value={shown} min={scale.bottom} max={scale.top} low={reading.low} high={reading.high} label="{formatNumber(shown, reading.digits)} {reading.unit}" />
      <span class="-mt-3 flex items-baseline justify-center gap-1.5">
        <output class={cn("font-mono text-xl tabular-nums", alarm && "text-destructive")}>{formatNumber(shown, reading.digits)}</output>
        {#if reading.unit}<span class="text-xs text-muted-foreground">{reading.unit}</span>{/if}
      </span>
    {:else if reading.style === "segments"}
      <span class="flex items-baseline gap-1.5">
        <SevenSegment text={formatNumber(shown, reading.digits)} {alarm} />
        {#if reading.unit}<span class="text-xs text-muted-foreground">{reading.unit}</span>{/if}
      </span>
    {:else if reading.style === "light"}
      <span class="light" class:on={shown !== 0} class:alarm role="img" aria-label={shown !== 0 ? "on" : "off"}></span>
    {:else}
      <span class="flex items-baseline gap-1.5">
        <output class={cn("font-mono text-[28px] leading-tight tabular-nums", alarm && "text-destructive")}>{formatNumber(shown, reading.digits)}</output>
        {#if reading.unit}<span class="text-xs text-muted-foreground">{reading.unit}</span>{/if}
      </span>
      {#if reading.style === "bar"}
        <Progress
          value={fill}
          max={100}
          aria-label={reading.label || reading.command}
          class={cn("h-2.5", alarm && "[&_[data-slot=progress-indicator]]:bg-destructive")}
        />
        <div class="flex justify-between font-mono text-[11px] tabular-nums text-muted-foreground">
          <span>{formatNumber(scale.bottom, null)}</span>
          <span>{formatNumber(scale.top, null)}</span>
        </div>
      {:else if reading.style === "trend"}
        <Sparkline values={request.history} min={reading.min} max={reading.max} low={reading.low} high={reading.high} />
      {/if}
    {/if}
  </div>

  <div class="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
    {#if request.error}
      <span class="truncate text-destructive" title={request.error}>{request.error}</span>
    {:else if request.pending}
      <span class="truncate">Reading…</span>
    {:else if request.at !== null}
      <span class="truncate tabular-nums">Read {formatAge(request.at, panel.now)}</span>
    {/if}
    {#if reading.interval > 0}
      <Badge variant="secondary" class="ml-auto font-mono">every {reading.interval / 1000} s</Badge>
    {/if}
  </div>
</Card.Content>

<style>
  .light {
    width: 28px;
    height: 28px;
    border-radius: 50%;
    background: var(--border);
    box-shadow: inset 0 0 0 2px var(--muted);
  }

  .light.on {
    background: var(--primary);
    box-shadow: 0 0 10px var(--primary);
  }

  .light.on.alarm {
    background: var(--destructive);
    box-shadow: 0 0 10px var(--destructive);
  }
</style>
