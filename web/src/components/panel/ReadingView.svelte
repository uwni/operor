<!-- A reading: what a command read, shown in the reading's style. Numbers
     outside the alarm limits are red; a value that is not a number shows
     as text, and a list or object as all its parts. -->
<script lang="ts">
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

<header>
  <h3 title={command?.description ?? undefined}>{reading.label || reading.command}{reading.part !== null ? ` [${reading.part}]` : ""}</h3>
  <button type="button" class="read" title="Read now" aria-label="Read {reading.label || reading.command} now" disabled={panel.sessionState !== "open" || request.pending} onclick={() => panel.read(id)}>↻</button>
</header>
{#if fixed}<p class="fixed muted">{fixed}</p>{/if}

<div class="value">
  {#if command === null}
    <p class="error">The adapter has no command {reading.command} any more.</p>
  {:else if request.value === null}
    <p class="muted empty">{reading.interval > 0 && panel.sessionState === "open" ? "Waiting for the first read…" : "Not read yet"}</p>
  {:else if shown === null}
    <dl class="parts">
      {#each partsOf(request.value) as part (part.key)}
        <dt>{part.key}</dt>
        <dd>{typeof part.value === "number" ? formatNumber(part.value, reading.digits) : String(part.value)}</dd>
      {/each}
    </dl>
  {:else if typeof shown === "boolean"}
    {#if reading.style === "text"}
      <output class="digital">{shown ? "true" : "false"}</output>
    {:else}
      <span class="light" class:on={shown} role="img" aria-label={shown ? "on" : "off"}></span>
    {/if}
  {:else if typeof shown === "string"}
    <output class="text">{shown}</output>
  {:else if reading.style === "gauge"}
    <Gauge value={shown} min={scale.bottom} max={scale.top} low={reading.low} high={reading.high} label="{formatNumber(shown, reading.digits)} {reading.unit}" />
    <span class="number centered">
      <output class="digital small" class:alarm>{formatNumber(shown, reading.digits)}</output>
      <span class="unit">{reading.unit}</span>
    </span>
  {:else if reading.style === "segments"}
    <span class="number"><SevenSegment text={formatNumber(shown, reading.digits)} {alarm} /><span class="unit">{reading.unit}</span></span>
  {:else if reading.style === "light"}
    <span class="light" class:on={shown !== 0} class:alarm role="img" aria-label={shown !== 0 ? "on" : "off"}></span>
  {:else}
    <span class="number">
      <output class="digital" class:alarm>{formatNumber(shown, reading.digits)}</output>
      <span class="unit">{reading.unit}</span>
    </span>
    {#if reading.style === "bar"}
      <div class="bar" class:alarm role="meter" aria-valuenow={shown} aria-valuemin={scale.bottom} aria-valuemax={scale.top} aria-label={reading.label || reading.command}>
        <div style:width="{fill}%"></div>
      </div>
      <div class="scale muted"><span>{formatNumber(scale.bottom, null)}</span><span>{formatNumber(scale.top, null)}</span></div>
    {:else if reading.style === "trend"}
      <Sparkline values={request.history} min={reading.min} max={reading.max} low={reading.low} high={reading.high} />
    {/if}
  {/if}
</div>

<footer class="muted">
  {#if request.error}
    <span class="error" title={request.error}>{request.error}</span>
  {:else if request.pending}
    <span>Reading…</span>
  {:else if request.at !== null}
    <span>Read {formatAge(request.at, panel.now)}</span>
  {/if}
  {#if reading.interval > 0}<span class="every">every {reading.interval / 1000} s</span>{/if}
</footer>

<style>
  header {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  h3 {
    flex: 1;
    margin: 0;
    font-size: 13px;
    font-family: var(--mono);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .read {
    padding: 0 8px;
  }

  .fixed {
    margin: 0;
    font-size: 12px;
  }

  .value {
    min-height: 56px;
    display: flex;
    flex-direction: column;
    justify-content: center;
    gap: 6px;
  }

  .empty {
    margin: 0;
  }

  .number {
    display: flex;
    align-items: baseline;
    gap: 6px;
  }

  .digital {
    font-family: var(--mono);
    font-size: 28px;
    font-variant-numeric: tabular-nums;
  }

  .digital.small {
    font-size: 20px;
  }

  .centered {
    justify-content: center;
    margin-top: -12px;
  }

  .text {
    font-family: var(--mono);
    word-break: break-all;
  }

  .unit {
    color: var(--muted);
  }

  .alarm {
    color: var(--err);
  }

  .light {
    width: 28px;
    height: 28px;
    border-radius: 50%;
    background: var(--border);
    box-shadow: inset 0 0 0 2px var(--panel);
  }

  .light.on {
    background: var(--ok);
    box-shadow: 0 0 10px var(--ok);
  }

  .light.on.alarm {
    background: var(--err);
    box-shadow: 0 0 10px var(--err);
  }

  .bar {
    height: 10px;
    border-radius: 5px;
    background: var(--border);
    overflow: hidden;
  }

  .bar div {
    height: 100%;
    background: var(--accent);
  }

  .bar.alarm div {
    background: var(--err);
  }

  .scale {
    display: flex;
    justify-content: space-between;
    font-size: 11px;
  }

  .parts {
    display: grid;
    grid-template-columns: auto 1fr;
    gap: 2px 10px;
    margin: 0;
    font-family: var(--mono);
  }

  dt {
    color: var(--muted);
  }

  dd {
    margin: 0;
    word-break: break-all;
  }

  footer {
    display: flex;
    gap: 8px;
    font-size: 12px;
    min-width: 0;
  }

  footer span {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .every {
    margin-left: auto;
  }

  .error {
    color: var(--err);
  }
</style>
