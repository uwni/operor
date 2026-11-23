<script lang="ts">
  import uPlot from "uplot";
  import "uplot/dist/uPlot.min.css";
  import type { FrameSeries } from "../lib/frames";

  let { series }: { series: FrameSeries } = $props();

  const palette = ["#2563eb", "#dc2626", "#16a34a", "#d97706", "#7c3aed", "#0891b2", "#db2777", "#65a30d"];
  const height = 320;

  let container: HTMLDivElement | undefined = $state();
  /** Columns on the vertical axis: at first the recorded variables, not the built-in ones like `$ITER`. */
  let shown = $state<string[]>([]);
  /** Column on the horizontal axis; empty for the frame number. */
  let horizontal = $state("");

  $effect.pre(() => {
    shown = series.columns.filter((column) => !column.startsWith("$")).slice(0, 4);
    horizontal = "";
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
    if (!container) return;
    const target = container;
    const columns = shown;
    const x = horizontal;
    // The canvas cannot use CSS variables.
    const style = getComputedStyle(target);
    const muted = style.getPropertyValue("--muted").trim();
    const grid = style.getPropertyValue("--border").trim();
    const axis = { stroke: muted, grid: { stroke: grid, width: 1 }, ticks: { stroke: grid, width: 1 } };
    const plot = new uPlot(
      {
        width: target.clientWidth,
        height,
        scales: { x: { time: false } },
        series: [
          { label: x === "" ? "frame" : x },
          ...columns.map((column, i) => ({ label: column, stroke: palette[i % palette.length], width: 1.5 })),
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

  function toggle(column: string, checked: boolean): void {
    shown = checked ? series.columns.filter((c) => c === column || shown.includes(c)) : shown.filter((c) => c !== column);
  }
</script>

<div class="controls">
  <label>
    Horizontal axis
    <select bind:value={horizontal}>
      <option value="">frame</option>
      {#each series.columns as column (column)}
        <option value={column}>{column}</option>
      {/each}
    </select>
  </label>
  <span class="columns">
    {#each series.columns as column (column)}
      <label>
        <input type="checkbox" checked={shown.includes(column)} onchange={(event) => toggle(column, event.currentTarget.checked)} />
        {column}
      </label>
    {/each}
  </span>
</div>
<div class="plot" bind:this={container}></div>

<style>
  .controls {
    display: flex;
    flex-wrap: wrap;
    gap: 8px 20px;
    align-items: center;
    margin-bottom: 8px;
    font-size: 13px;
  }

  .columns {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 14px;
  }

  .plot {
    width: 100%;
    min-height: 320px;
  }
</style>
