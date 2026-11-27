<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CopyIcon from "@lucide/svelte/icons/copy";
  import DatabaseIcon from "@lucide/svelte/icons/database";
  import DownloadIcon from "@lucide/svelte/icons/download";
  import FileSpreadsheetIcon from "@lucide/svelte/icons/file-spreadsheet";
  import InfoIcon from "@lucide/svelte/icons/info";
  import RefreshCwIcon from "@lucide/svelte/icons/refresh-cw";
  import Table2Icon from "@lucide/svelte/icons/table-2";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Empty from "$lib/components/ui/empty";
  import * as Pagination from "$lib/components/ui/pagination";
  import * as Select from "$lib/components/ui/select";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Table from "$lib/components/ui/table";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { rpc } from "../lib/app.svelte";
  import { saveFile } from "../lib/files";
  import { baseName } from "../lib/format";
  import { formatCsv, toNumber } from "../lib/frames";
  import type { ActualDataSource, DataSource, RunDataResult } from "../lib/protocol.gen";
  import { errorText } from "../lib/rpc";

  let {
    runId,
    running,
    dataFile,
    databaseTable,
    refreshKey = 0,
    onSourceChange,
    onTotalRows,
  }: {
    runId: string;
    running: boolean;
    dataFile: string | null;
    databaseTable: string | null;
    refreshKey?: number;
    onSourceChange?: (source: ActualDataSource) => void;
    onTotalRows?: (total: number) => void;
  } = $props();

  const pageSizeChoices = [50, 100, 250, 500] as const;
  const maxExportRows = 2000;

  let requestedSource = $state<DataSource>("auto");
  let page = $state(1);
  let pageSize = $state<number>(100);
  let result = $state<RunDataResult | null>(null);
  let loading = $state(false);
  let exporting = $state(false);
  let error = $state<string | null>(null);
  let requestSeq = 0;

  const hasBothSources = $derived(
    (result?.available_sources?.length ?? 0) > 1 || (dataFile !== null && databaseTable !== null),
  );
  const activeSource = $derived<ActualDataSource>(
    result?.source ?? (requestedSource === "auto" ? (databaseTable !== null ? "database" : "csv") : requestedSource),
  );
  const showRowIndex = $derived(result !== null && result.columns[0] !== "seq");

  /** Columns whose non-null cells on this page are all numeric get right alignment. */
  const numericColumns = $derived.by(() => {
    if (!result || result.rows.length === 0) return new Set<number>();
    const numeric = new Set<number>();
    for (let col = 0; col < result.columns.length; col++) {
      let seen = false;
      let allNum = true;
      for (const row of result.rows) {
        const cell = row[col];
        if (cell === null || cell === undefined || cell === "") continue;
        seen = true;
        if (toNumber(cell) === null) {
          allNum = false;
          break;
        }
      }
      if (seen && allNum) numeric.add(col);
    }
    return numeric;
  });

  const rangeStart = $derived(result && result.rows.length > 0 ? result.offset + 1 : 0);
  const rangeEnd = $derived(result && result.rows.length > 0 ? result.offset + result.rows.length : 0);

  $effect(() => {
    void runId;
    void requestedSource;
    void page;
    void pageSize;
    void dataFile;
    void databaseTable;
    void refreshKey;
    void loadPage();
  });

  async function loadPage(): Promise<void> {
    if (dataFile === null && databaseTable === null) return;
    const seq = ++requestSeq;
    loading = true;
    try {
      const res = await rpc().call("run.data", {
        run: runId,
        source: requestedSource,
        offset: (page - 1) * pageSize,
        limit: pageSize,
        stride: 1,
      });
      if (seq !== requestSeq) return;
      result = res;
      error = null;
      onTotalRows?.(res.total_rows);
    } catch (err) {
      if (seq !== requestSeq) return;
      error = errorText(err);
    } finally {
      if (seq === requestSeq) loading = false;
    }
  }

  function switchSource(value: string): void {
    if (value !== "database" && value !== "csv") return;
    if (value === activeSource && requestedSource === value) return;
    requestedSource = value;
    page = 1;
    onSourceChange?.(value);
  }

  function changePageSize(value: string): void {
    const parsed = Number(value);
    if (!Number.isFinite(parsed) || parsed <= 0 || parsed === pageSize) return;
    pageSize = parsed;
    page = 1;
  }

  async function copyLocation(): Promise<void> {
    const target = result?.location ?? (activeSource === "database" ? databaseTable : dataFile);
    if (!target) return;
    try {
      await navigator.clipboard.writeText(target);
      toast.success(activeSource === "database" ? "Table name copied" : "Data path copied");
    } catch (err) {
      toast.error(errorText(err));
    }
  }

  async function exportCsv(): Promise<void> {
    if (!result || result.total_rows === 0) return;
    exporting = true;
    try {
      const allFit = result.total_rows <= maxExportRows;
      const exportData = allFit && result.rows.length < result.total_rows
        ? await rpc().call("run.data", {
            run: runId,
            source: result.source,
            offset: 0,
            limit: maxExportRows,
            stride: 1,
          })
        : result;
      const csv = formatCsv(exportData.columns, exportData.rows);
      const filename =
        exportData.source === "csv"
          ? baseName(exportData.location)
          : `${exportData.location.replaceAll(".", "_")}.csv`;
      saveFile(filename, { text: csv });
      toast.success(
        exportData.rows.length >= exportData.total_rows
          ? `Exported all ${exportData.rows.length} rows`
          : `Exported ${exportData.rows.length} rows from current page`,
      );
    } catch (err) {
      toast.error(errorText(err));
    } finally {
      exporting = false;
    }
  }
</script>

<Card.Root size="sm">
  <Card.Header>
    <div class="flex flex-wrap items-center gap-2">
      <Card.Title>Persisted results</Card.Title>
      <Badge variant="outline" class="font-mono text-[11px]">
        {#if activeSource === "database"}
          <DatabaseIcon data-icon="inline-start" />
          PostgreSQL
        {:else}
          <FileSpreadsheetIcon data-icon="inline-start" />
          CSV
        {/if}
      </Badge>
      {#if result}
        <Badge variant="secondary" class="font-mono text-[11px] tabular-nums">
          {result.total_rows.toLocaleString()} {result.total_rows === 1 ? "row" : "rows"}
        </Badge>
      {/if}
    </div>
    <Card.Description class="flex items-center gap-1.5 font-mono text-xs">
      {@const loc = result?.location ?? (activeSource === "database" ? databaseTable : dataFile) ?? ""}
      <Tooltip.Root>
        <Tooltip.Trigger>
          {#snippet child({ props })}
            <span class="max-w-xl truncate" {...props}>
              {activeSource === "csv" ? baseName(loc) : loc}
            </span>
          {/snippet}
        </Tooltip.Trigger>
        <Tooltip.Content class="max-w-lg font-mono text-xs break-all">{loc}</Tooltip.Content>
      </Tooltip.Root>
      {#if loc}
        <Button variant="ghost" size="icon-xs" onclick={() => void copyLocation()} aria-label="Copy source location">
          <CopyIcon />
        </Button>
      {/if}
    </Card.Description>
    <Card.Action class="flex flex-wrap items-center gap-2">
      {#if hasBothSources}
        <ToggleGroup.Root
          type="single"
          variant="outline"
          size="sm"
          value={activeSource}
          onValueChange={switchSource}
          aria-label="Persisted data source"
        >
          <ToggleGroup.Item value="database" class="text-xs">
            <DatabaseIcon data-icon="inline-start" />
            Database
          </ToggleGroup.Item>
          <ToggleGroup.Item value="csv" class="text-xs">
            <FileSpreadsheetIcon data-icon="inline-start" />
            CSV
          </ToggleGroup.Item>
        </ToggleGroup.Root>
      {/if}

      <Select.Root type="single" value={String(pageSize)} onValueChange={changePageSize}>
        <Select.Trigger size="sm" class="w-28 text-xs tabular-nums">
          {pageSize} / page
        </Select.Trigger>
        <Select.Content>
          <Select.Group>
            {#each pageSizeChoices as size (size)}
              <Select.Item value={String(size)} label={`${size} / page`} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>

      <Button variant="outline" size="sm" onclick={() => void loadPage()} disabled={loading}>
        {#if loading}
          <Spinner data-icon="inline-start" />
        {:else}
          <RefreshCwIcon data-icon="inline-start" />
        {/if}
        Refresh
      </Button>

      <Button
        variant="outline"
        size="sm"
        onclick={() => void exportCsv()}
        disabled={exporting || !result || result.total_rows === 0}
      >
        {#if exporting}
          <Spinner data-icon="inline-start" />
        {:else}
          <DownloadIcon data-icon="inline-start" />
        {/if}
        Export CSV
      </Button>
    </Card.Action>
  </Card.Header>

  <Card.Content class="flex flex-col gap-3">
    {#if error}
      <Alert.Root variant="destructive">
        <CircleAlertIcon />
        <Alert.Title>Unable to read persisted results</Alert.Title>
        <Alert.Description class="font-mono text-xs break-all">{error}</Alert.Description>
        <Alert.Action>
          <Button variant="outline" size="xs" onclick={() => void loadPage()}>Retry</Button>
        </Alert.Action>
      </Alert.Root>
    {:else if loading && result === null}
      <div class="flex flex-col gap-2 rounded-lg border p-3">
        <Skeleton class="h-7 w-full" />
        <Skeleton class="h-6 w-full" />
        <Skeleton class="h-6 w-full" />
        <Skeleton class="h-6 w-full" />
        <Skeleton class="h-6 w-full" />
      </div>
    {:else if result && result.total_rows === 0}
      <Empty.Root class="py-8">
        <Empty.Header>
          <Empty.Media variant="icon">
            <Table2Icon />
          </Empty.Media>
          <Empty.Title>No rows persisted yet</Empty.Title>
          <Empty.Description>
            {running
              ? "Frames will appear here as the run flushes rows to storage."
              : "This output contains headers only and recorded zero rows."}
          </Empty.Description>
        </Empty.Header>
        {#if running}
          <Empty.Content>
            <Button variant="outline" size="sm" onclick={() => void loadPage()}>
              <RefreshCwIcon data-icon="inline-start" />
              Check again
            </Button>
          </Empty.Content>
        {/if}
      </Empty.Root>
    {:else if result}
      {#if result.truncated}
        <Alert.Root>
          <InfoIcon />
          <Alert.Title>Page clipped to RPC payload limit</Alert.Title>
          <Alert.Description>
            Showing {result.rows.length} of {pageSize} requested rows because cells are large. Choose a smaller page size to step cleanly.
          </Alert.Description>
        </Alert.Root>
      {/if}

      <div class="max-h-[540px] overflow-auto rounded-lg border">
        <Table.Root>
          <Table.Header class="sticky top-0 z-10 bg-muted/95 backdrop-blur-xs">
            <Table.Row>
              {#if showRowIndex}
                <Table.Head class="w-14 text-right font-mono text-xs text-muted-foreground">#</Table.Head>
              {/if}
              {#each result.columns as column, colIndex (column)}
                <Table.Head
                  class={[
                    "font-mono text-xs whitespace-nowrap",
                    numericColumns.has(colIndex) && "text-right",
                  ]}
                >
                  {column}
                </Table.Head>
              {/each}
            </Table.Row>
          </Table.Header>
          <Table.Body>
            {#each result.rows as row, rowIndex (result.offset + rowIndex)}
              <Table.Row>
                {#if showRowIndex}
                  <Table.Cell class="text-right font-mono text-xs tabular-nums text-muted-foreground">
                    {result.offset + rowIndex + 1}
                  </Table.Cell>
                {/if}
                {#each result.columns as _, colIndex (colIndex)}
                  {@const cell = row[colIndex] ?? null}
                  <Table.Cell
                    class={[
                      "max-w-[24rem] truncate font-mono text-xs whitespace-nowrap",
                      numericColumns.has(colIndex) && "text-right tabular-nums",
                    ]}
                    title={cell !== null && cell.length > 36 ? cell : undefined}
                  >
                    {#if cell === null}
                      <span class="text-muted-foreground/60">—</span>
                    {:else}
                      {cell}
                    {/if}
                  </Table.Cell>
                {/each}
              </Table.Row>
            {/each}
          </Table.Body>
        </Table.Root>
      </div>

      <div class="flex flex-wrap items-center justify-between gap-3 pt-1">
        <p class="text-xs text-muted-foreground tabular-nums">
          Showing {rangeStart.toLocaleString()}–{rangeEnd.toLocaleString()} of {result.total_rows.toLocaleString()} rows
        </p>

        {#if result.total_rows > pageSize}
          <Pagination.Root
            count={result.total_rows}
            perPage={pageSize}
            bind:page
            siblingCount={1}
            class="mx-0 w-auto justify-end"
          >
            {#snippet children({ pages, currentPage })}
              <Pagination.Content>
                <Pagination.Item>
                  <Pagination.Previous />
                </Pagination.Item>
                {#each pages as item (item.key)}
                  {#if item.type === "ellipsis"}
                    <Pagination.Item>
                      <Pagination.Ellipsis />
                    </Pagination.Item>
                  {:else}
                    <Pagination.Item>
                      <Pagination.Link page={item} isActive={currentPage === item.value} />
                    </Pagination.Item>
                  {/if}
                {/each}
                <Pagination.Item>
                  <Pagination.Next />
                </Pagination.Item>
              </Pagination.Content>
            {/snippet}
          </Pagination.Root>
        {/if}
      </div>
    {/if}
  </Card.Content>
</Card.Root>
