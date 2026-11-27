<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import DatabaseIcon from "@lucide/svelte/icons/database";
  import FileSpreadsheetIcon from "@lucide/svelte/icons/file-spreadsheet";
  import InfoIcon from "@lucide/svelte/icons/info";
  import RefreshCwIcon from "@lucide/svelte/icons/refresh-cw";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { Spinner } from "$lib/components/ui/spinner";
  import Plot from "./Plot.svelte";
  import { baseName } from "../lib/format";
  import type { FrameSeries } from "../lib/frames";
  import type { ActualDataSource } from "../lib/protocol.gen";

  export type PlotMeta =
    | { kind: "live" }
    | {
        kind: "persisted";
        source: ActualDataSource;
        location: string;
        totalRows: number;
        stride: number;
        truncated: boolean;
      };

  let {
    series,
    plotMeta,
    loading,
    error,
    ended,
    dryRun,
    hasPersisted,
    dropped,
    onreload,
  }: {
    series: FrameSeries | null;
    plotMeta: PlotMeta;
    loading: boolean;
    error: string | null;
    ended: boolean;
    dryRun: boolean;
    hasPersisted: boolean;
    dropped: number;
    onreload: () => void;
  } = $props();
</script>

{#if loading && series === null}
  <Card.Root size="sm">
    <Card.Header>
      <Card.Title>Results plot</Card.Title>
      <Card.Description>Loading persisted measurement data…</Card.Description>
    </Card.Header>
    <Card.Content>
      <Skeleton class="h-[320px] w-full" />
    </Card.Content>
  </Card.Root>
{:else if error}
  <Alert.Root variant="destructive">
    <CircleAlertIcon />
    <Alert.Title>Could not load persisted plot</Alert.Title>
    <Alert.Description class="font-mono text-xs break-all">{error}</Alert.Description>
    <Alert.Action>
      <Button variant="outline" size="xs" onclick={onreload}>Retry</Button>
    </Alert.Action>
  </Alert.Root>
{:else if plotMeta.kind === "persisted" && series}
  <Card.Root size="sm">
    <Card.Header>
      <div class="flex flex-wrap items-center gap-2">
        <Card.Title>Results plot</Card.Title>
        <Badge variant="outline" class="font-mono text-[11px]">
          {#if plotMeta.source === "database"}
            <DatabaseIcon data-icon="inline-start" />
            PostgreSQL
          {:else}
            <FileSpreadsheetIcon data-icon="inline-start" />
            CSV
          {/if}
        </Badge>
        {#if plotMeta.stride > 1}
          <Badge variant="secondary" class="font-mono text-[11px]">
            1:{plotMeta.stride} sample
          </Badge>
        {/if}
      </div>
      <Card.Description>
        {plotMeta.totalRows.toLocaleString()} persisted {plotMeta.totalRows === 1 ? "row" : "rows"} from
        <code class="font-mono text-xs">{plotMeta.source === "csv" ? baseName(plotMeta.location) : plotMeta.location}</code>{#if plotMeta.stride > 1}
          (plotted {series.x.length.toLocaleString()} evenly sampled points){/if}{#if plotMeta.truncated}
          (clipped to RPC payload limit){/if}.
      </Card.Description>
      <Card.Action>
        <Button variant="outline" size="sm" onclick={onreload} disabled={loading}>
          {#if loading}
            <Spinner data-icon="inline-start" />
          {:else}
            <RefreshCwIcon data-icon="inline-start" />
          {/if}
          Reload
        </Button>
      </Card.Action>
    </Card.Header>
    <Card.Content>
      {#if series.columns.length > 0 && series.x.length > 0}
        <Plot {series} />
      {:else}
        <p class="py-6 text-center text-xs text-muted-foreground">No persisted rows to plot yet.</p>
      {/if}
    </Card.Content>
  </Card.Root>
{:else if series && series.columns.length > 0}
  {#if ended && series.x.length < 2 && !hasPersisted}
    <Alert.Root>
      <InfoIcon />
      <Alert.Title>No persisted data for completed run</Alert.Title>
      <Alert.Description>
        {#if dryRun}
          Dry runs write no persisted output; live frames are only plotted while a run is active.
        {:else}
          This recipe did not configure <code class="font-mono text-xs">pipeline.file_path</code> or
          <code class="font-mono text-xs">pipeline.database</code>, so historical frames were not persisted.
        {/if}
      </Alert.Description>
    </Alert.Root>
  {:else}
    <Card.Root size="sm">
      <Card.Header>
        <Card.Title>Live data</Card.Title>
        <Card.Description>
          Frames streamed since opening this run{#if dropped > 0}; {dropped} dropped because the page read too slowly{/if}.
        </Card.Description>
      </Card.Header>
      <Card.Content>
        <Plot {series} />
      </Card.Content>
    </Card.Root>
  {/if}
{/if}
