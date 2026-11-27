<!-- A number as a seven-segment display shows it. Characters it cannot show
     appear as a dash; a decimal point lights the point of the digit before it. -->
<script lang="ts">
  let { text, alarm = false }: { text: string; alarm?: boolean } = $props();

  /** The lit segments of each character, a to g clockwise from the top, g in the middle. */
  const glyphs: Record<string, string> = {
    "0": "abcdef",
    "1": "bc",
    "2": "abdeg",
    "3": "abcdg",
    "4": "bcfg",
    "5": "acdfg",
    "6": "acdefg",
    "7": "abc",
    "8": "abcdefg",
    "9": "abcdfg",
    "-": "g",
    "−": "g",
    " ": "",
    E: "adefg",
    e: "adefg",
    N: "abcef",
    a: "abcdeg",
    r: "eg",
    o: "cdeg",
  };

  const segments: Record<string, { x: number; y: number; width: number; height: number }> = {
    a: { x: 2, y: 0, width: 6, height: 1.6 },
    b: { x: 8.4, y: 1.8, width: 1.6, height: 6.4 },
    c: { x: 8.4, y: 9.8, width: 1.6, height: 6.4 },
    d: { x: 2, y: 16.4, width: 6, height: 1.6 },
    e: { x: 0, y: 9.8, width: 1.6, height: 6.4 },
    f: { x: 0, y: 1.8, width: 1.6, height: 6.4 },
    g: { x: 2, y: 8.2, width: 6, height: 1.6 },
  };
  const cellWidth = 13;

  const cells = $derived.by(() => {
    const out: { lit: string; point: boolean }[] = [];
    for (const char of text) {
      const last = out.at(-1);
      if (char === "." && last && !last.point) last.point = true;
      else out.push({ lit: glyphs[char] ?? (char === "." ? "" : "g"), point: char === "." });
    }
    return out;
  });
</script>

<svg class="segments" class:alarm viewBox="-1 -1 {cells.length * cellWidth + 1} 20" role="img" aria-label={text}>
  {#each cells as cell, index (index)}
    <g transform="translate({index * cellWidth} 0) skewX(-6)">
      {#each Object.entries(segments) as [name, box] (name)}
        <rect {...box} rx="0.8" class:on={cell.lit.includes(name)} />
      {/each}
      <circle cx="11.3" cy="17.2" r="0.95" class:on={cell.point} />
    </g>
  {/each}
</svg>

<style>
  .segments {
    height: 2.6em;
    max-width: 100%;
    color: var(--primary);
  }

  .alarm {
    color: var(--destructive);
  }

  rect,
  circle {
    fill: currentColor;
    opacity: 0.1;
  }

  .on {
    opacity: 1;
  }
</style>
