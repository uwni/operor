<script lang="ts">
  import uPlot from "uplot";
  import "uplot/dist/uPlot.min.css";
  import { Label } from "$lib/components/ui/label";
  import * as Select from "$lib/components/ui/select";
  import { Toggle } from "$lib/components/ui/toggle";
  import type { FrameSeries } from "../lib/frames";

  let { series }: { series: FrameSeries } = $props();

  const fallbackPalette = ["#2563eb", "#dc2626", "#16a34a", "#d97706", "#7c3aed", "#0891b2", "#db2777", "#65a30d"];
  const metadataColumns = new Set(["seq", "recorded_at"]);
  const height = 320;
  const frameChoice = "frame";

  let container: HTMLDivElement | undefined = $state();
  /** Columns on the vertical axis: at first the recorded numeric variables, not metadata like `$ITER`, `seq`, `recorded_at`. */
  let shown = $state<string[]>([]);
  /** Column on the horizontal axis; empty for the frame number. */
  let horizontal = $state("");
  let palette = $state<string[]>(fallbackPalette);
  let themeTick = $state(0);

  function defaultShown(s: FrameSeries): string[] {
    const hasPoints = s.x.length > 0;
    const plottable = (column: string) => !hasPoints || s.hasNumericData(column);
    const primary = s.columns.filter((column) => !column.startsWith("$") && !metadataColumns.has(column) && plottable(column));
    if (primary.length > 0) return primary.slice(0, 4);
    const fallback = s.columns.filter((column) => plottable(column));
    return (fallback.length > 0 ? fallback : s.columns).slice(0, 4);
  }

  $effect.pre(() => {
    shown = defaultShown(series);
    horizontal = "";
  });

  $effect(() => {
    const media = matchMedia("(prefers-color-scheme: dark)");
    const update = () => {
      themeTick++;
    };
    media.addEventListener("change", update);
    return () => media.removeEventListener("change", update);
  });

  /** The selected columns, with rows whose horizontal value is not a number left out. */
  function plotData(columns: string[], x: string): uPlot.AlignedData {
    const ys = columns.map((column) => series.values[series.columns.indexOf(column)] ?? []);
    if (x === "") return [series.x, ...ys];
    const xs = series.values[series.columns.indexOf(x)] ?? [];
    const keep = xs.flatMap((value, i) => (value === null ? [] : [i]));
    return [keep.map((i) => xs[i] as number), ...ys.map((y) => keep.map((i) => y[i] ?? null))];
  }

  $effect(() => {
    void themeTick;
    if (!container) return;
    const target = container;
    const columns = shown;
    const x = horizontal;
    // The canvas cannot use CSS variables directly.
    const style = getComputedStyle(target);
    const colors = fallbackPalette.map((fallback, i) => style.getPropertyValue(`--chart-${i + 1}`).trim() || fallback);
    palette = colors;
    const muted = style.getPropertyValue("--muted-foreground").trim();
    const grid = style.getPropertyValue("--border").trim();
    const axis = { stroke: muted, grid: { stroke: grid, width: 1 }, ticks: { stroke: grid, width: 1 } };
    const plot = new uPlot(
      {
        width: target.clientWidth,
        height,
        scales: { x: { time: false } },
        series: [
          { label: x === "" ? "frame" : x },
          ...columns.map((column, i) => ({
            label: column,
            stroke: colors[i % colors.length],
            width: 1.5,
            points: { show: (u: uPlot) => (u.data[0]?.length ?? 0) <= 32, size: 5 },
          })),
        ],
        axes: [axis, axis],
        legend: { live: true },
      },
      plotData(columns, x),
      target,
    );
    let pending = 0;
    const stopListening = series.subscribe(() => {
      if (pending !== 0) return;
      pending = requestAnimationFrame(() => {
        pending = 0;
        plot.setData(plotData(columns, x));
      });
    });
    const resize = new ResizeObserver(() => plot.setSize({ width: target.clientWidth, height }));
    resize.observe(target);
    return () => {
      stopListening();
      resize.disconnect();
      cancelAnimationFrame(pending);
      plot.destroy();
    };
  });

  function toggle(column: string, pressed: boolean): void {
    shown = pressed ? series.columns.filter((c) => c === column || shown.includes(c)) : shown.filter((c) => c !== column);
  }

  const xSelectValue = $derived(horizontal === "" ? frameChoice : `col:${horizontal}`);

  function onXChange(value: string): void {
    horizontal = value === frameChoice ? "" : value.slice("col:".length);
  }
</script>

<div class="flex flex-col gap-3">
  <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-xs">
    <div class="flex items-center gap-2">
      <Label class="text-xs text-muted-foreground">X axis</Label>
      <Select.Root type="single" value={xSelectValue} onValueChange={onXChange}>
        <Select.Trigger size="sm" class="min-w-32 font-mono text-xs">
          {horizontal === "" ? "frame" : horizontal}
        </Select.Trigger>
        <Select.Content>
          <Select.Group>
            <Select.Item value={frameChoice} label="frame" />
            {#each series.columns as column (column)}
              <Select.Item value={`col:${column}`} label={column} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>
    </div>

    <div class="flex flex-wrap items-center gap-1.5" role="group" aria-label="Plotted series">
      {#each series.columns as column (column)}
        {@const activeIndex = shown.indexOf(column)}
        {@const pressed = activeIndex >= 0}
        <Toggle
          variant="outline"
          size="sm"
          class="font-mono text-xs"
          {pressed}
          onPressedChange={(next) => toggle(column, next)}
        >
          <span
            class="size-2 shrink-0 rounded-full border"
            style:background={pressed ? palette[activeIndex % palette.length] : "transparent"}
            style:border-color={pressed ? palette[activeIndex % palette.length] : "var(--muted-foreground)"}
            aria-hidden="true"
          ></span>
          {column}
        </Toggle>
      {/each}
    </div>
  </div>

  <div class="min-h-[320px] w-full" bind:this={container}></div>
</div>
