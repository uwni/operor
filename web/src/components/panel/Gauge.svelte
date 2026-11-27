<!-- A pointer gauge: ECharts' gauge, of which the page bundles only the
     gauge and the canvas renderer. The scale outside the alarm limits is
     red, and the colors follow the page's, also in dark mode. The reading
     shows the number itself, below the gauge. -->
<script lang="ts">
  import { GaugeChart, type GaugeSeriesOption } from "echarts/charts";
  import { init, use, type ComposeOption, type ECharts } from "echarts/core";
  import { CanvasRenderer } from "echarts/renderers";
  import { mode } from "mode-watcher";
  import { onMount } from "svelte";
  import { formatNumber } from "../../lib/panel/values";

  use([GaugeChart, CanvasRenderer]);

  let {
    value,
    min,
    max,
    low,
    high,
    label,
  }: { value: number; min: number; max: number; low: number | null; high: number | null; label: string } = $props();

  let element: HTMLDivElement;
  let chart: ECharts | null = null;
  const dark = matchMedia("(prefers-color-scheme: dark)");

  function option(): ComposeOption<GaugeSeriesOption> {
    const style = getComputedStyle(element);
    const color = (name: string) => style.getPropertyValue(name).trim();
    const span = max - min || 1;
    const fraction = (limit: number) => Math.min(1, Math.max(0, (limit - min) / span));
    const bands: [number, string][] = [];
    if (low !== null) bands.push([fraction(low), color("--destructive")]);
    bands.push([high !== null ? fraction(high) : 1, color("--primary")]);
    if (high !== null) bands.push([1, color("--destructive")]);
    return {
      series: [
        {
          type: "gauge",
          min,
          max,
          radius: "92%",
          axisLine: { lineStyle: { width: 8, color: bands } },
          pointer: { width: 4, itemStyle: { color: color("--foreground") } },
          axisTick: { distance: -8, length: 4, lineStyle: { color: color("--muted-foreground") } },
          splitLine: { distance: -8, length: 8, lineStyle: { color: color("--muted-foreground") } },
          axisLabel: { distance: 12, fontSize: 10, color: color("--muted-foreground"), formatter: (tick: number) => formatNumber(tick, null) },
          anchor: { show: true, size: 8, itemStyle: { color: color("--foreground") } },
          detail: { show: false },
          data: [{ value: Number.isFinite(value) ? value : min }],
        },
      ],
    };
  }

  onMount(() => {
    chart = init(element, undefined, { renderer: "canvas" });
    chart.setOption(option());
    const resize = new ResizeObserver(() => chart?.resize());
    resize.observe(element);
    const recolor = () => chart?.setOption(option());
    dark.addEventListener("change", recolor);
    return () => {
      dark.removeEventListener("change", recolor);
      resize.disconnect();
      chart?.dispose();
      chart = null;
    };
  });

  $effect(() => {
    // The props and theme that the option reads.
    void [value, min, max, low, high, mode.current];
    chart?.setOption(option());
  });
</script>

<div class="gauge" bind:this={element} role="img" aria-label={label}></div>

<style>
  .gauge {
    width: 100%;
    height: 170px;
  }
</style>
