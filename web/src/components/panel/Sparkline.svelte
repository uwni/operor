<!-- The numbers a reading showed lately as a small curve, on the reading's
     scale or else on theirs, with its alarm limits dashed. -->
<script lang="ts">
  let { values, min, max, low, high }: { values: number[]; min: number | null; max: number | null; low: number | null; high: number | null } = $props();

  const width = 100;
  const height = 32;

  const finite = $derived(values.filter((value) => Number.isFinite(value)));
  const bottom = $derived(min ?? Math.min(...finite));
  const top = $derived(max ?? Math.max(...finite));

  function y(value: number): number {
    const span = top - bottom;
    const fraction = span > 0 ? (value - bottom) / span : 0.5;
    return height - Math.min(1, Math.max(0, fraction)) * height;
  }

  const points = $derived(values.map((value, index) => (Number.isFinite(value) ? `${(index / Math.max(1, values.length - 1)) * width},${y(value)}` : "")).filter((point) => point !== "").join(" "));
</script>

<svg class="sparkline" viewBox="0 -1 {width} {height + 2}" preserveAspectRatio="none" role="img" aria-label="The last {values.length} values">
  {#each [low, high] as limit, index (index)}
    {#if limit !== null && finite.length > 0}
      <line class="limit" x1="0" x2={width} y1={y(limit)} y2={y(limit)} />
    {/if}
  {/each}
  {#if finite.length > 0}
    <polyline {points} />
  {/if}
</svg>

<style>
  .sparkline {
    width: 100%;
    height: 56px;
    display: block;
  }

  polyline {
    fill: none;
    stroke: var(--primary);
    stroke-width: 1.5;
    vector-effect: non-scaling-stroke;
  }

  .limit {
    stroke: var(--destructive);
    stroke-width: 1;
    stroke-dasharray: 3 3;
    vector-effect: non-scaling-stroke;
  }
</style>
