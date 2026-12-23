<script lang="ts">
  import ArchiveIcon from "@lucide/svelte/icons/archive";
  import ArchiveRestoreIcon from "@lucide/svelte/icons/archive-restore";
  import ArrowLeftIcon from "@lucide/svelte/icons/arrow-left";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import DownloadIcon from "@lucide/svelte/icons/download";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import FolderArchiveIcon from "@lucide/svelte/icons/folder-archive";
  import ScrollTextIcon from "@lucide/svelte/icons/scroll-text";
  import SearchXIcon from "@lucide/svelte/icons/search-x";
  import SquareIcon from "@lucide/svelte/icons/square";
  import Table2Icon from "@lucide/svelte/icons/table-2";
  import Trash2Icon from "@lucide/svelte/icons/trash-2";
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Empty from "$lib/components/ui/empty";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import RemoveRunDialog from "../components/RemoveRunDialog.svelte";
  import RunFiles from "../components/RunFiles.svelte";
  import RunLiveStrip from "../components/RunLiveStrip.svelte";
  import RunLog from "../components/RunLog.svelte";
  import RunPlotCard, { type PlotMeta } from "../components/RunPlotCard.svelte";
  import RunResults from "../components/RunResults.svelte";
  import StatusBadge from "../components/StatusBadge.svelte";
  import { app, hasEnded, info, removeRun, rpc, setRunArchived, stopRun, token } from "../lib/app.svelte";
  import { isIssueLine, logLines, type LogLine, type Texts } from "../lib/events";
  import { baseName, dateTime, duration } from "../lib/format";
  import { FrameSeries } from "../lib/frames";
  import { downloadRunArchive } from "../lib/gateway";
  import {
    Code,
    type ActualDataSource,
    type DataSource,
    type Live,
    type RunInfo,
  } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText, RpcFailure } from "../lib/rpc";

  let { id }: { id: string } = $props();

  /** Most log lines kept; a long dry run logs every command. */
  const maxLines = 5000;
  /** Maximum points pulled from persisted storage for the overview plot. */
  const maxPlotPoints = 2000;

  const run = $derived<RunInfo | undefined>(app.runs.find((known) => known.id === id));
  let lines = $state<LogLine[]>([]);
  let hiddenLines = $state(0);
  let live = $state<Live | null>(null);
  let series = $state<FrameSeries | null>(null);
  let plotMeta = $state<PlotMeta>({ kind: "live" });
  let plotLoading = $state(false);
  let plotError = $state<string | null>(null);
  let preferredSource = $state<DataSource>("auto");
  let persistedRows = $state<number | null>(null);
  let resultsRefreshKey = $state(0);
  /** Frames operord dropped because the page read too slowly. */
  let dropped = $state(0);
  let problem = $state<string | null>(null);
  let gone = $state(false);
  let dataFile = $state<string | null>(null);
  let databaseFile = $state<string | null>(null);
  let files = $state<string[]>([]);
  let confirmRemoveOpen = $state(false);
  let downloading = $state(false);
  let archiving = $state(false);
  let activeTab = $state<"results" | "log" | "files">("log");
  let tabInitialized = false;
  let plotRequestSeq = 0;
  /** The next event to ask for when subscribing (again). */
  let nextSeq = 1;
  const texts: Texts = $derived(info());
  const issueCount = $derived(lines.filter(isIssueLine).length);
  const hasPersisted = $derived(dataFile !== null || databaseFile !== null);

  $effect(() => {
    const connection = rpc();
    const stopEvents = connection.on("run.event", (params) => {
      if (params.run !== id) return;
      if (params.seq === null) {
        if (params.event.type === "live") live = params.event.data;
        return;
      }
      if (params.seq < nextSeq) return;
      nextSeq = params.seq + 1;
      if (params.event.type === "state" && hasEnded(params.event.data)) {
        live = null;
        if (dataFile !== null || databaseFile !== null) resultsRefreshKey++;
      }
      append(logLines(params.event, texts));
    });
    const stopFrames = connection.on("run.frames", (params) => {
      if (params.run !== id || series === null) return;
      dropped = params.dropped;
      if (plotMeta.kind === "live") series.add(params.frames);
    });
    const stopOpen = connection.onOpen(() => void follow());
    return () => {
      stopOpen();
      stopEvents();
      stopFrames();
      connection.call("run.unsubscribe", { run: id }).catch(() => {});
    };
  });

  async function follow(): Promise<void> {
    try {
      const got = await rpc().call("run.get", { run: id });
      dataFile = got.data_file ?? null;
      databaseFile = got.database_file ?? null;
      files = got.files ?? [];
      if (got.run.archived) return;
      const persisted = dataFile !== null || databaseFile !== null;
      const ended = hasEnded(got.run);

      if (!tabInitialized) {
        tabInitialized = true;
        if (ended && persisted) activeTab = "results";
      }

      if (persisted && (ended || (series === null && got.frame_count > 1))) {
        void hydratePlot(got.frame_count, preferredSource);
      } else if (series === null) {
        series = new FrameSeries(got.columns, got.frame_count - (got.latest_frame ? 1 : 0));
        if (got.latest_frame) series.add([got.latest_frame]);
        plotMeta = { kind: "live" };
      }

      await rpc().call("run.subscribe", { run: id, from_seq: nextSeq, frames: true });
      problem = null;
    } catch (error) {
      if (error instanceof RpcFailure && error.error.code === Code.run_not_found) gone = true;
      else problem = errorText(error);
    }
  }

  async function hydratePlot(knownRows: number, source: DataSource): Promise<void> {
    const seq = ++plotRequestSeq;
    plotLoading = true;
    plotError = null;
    try {
      const initialStride = Math.max(1, Math.ceil(Math.max(1, knownRows) / maxPlotPoints));
      let res = await rpc().call("run.data", {
        run: id,
        source,
        offset: 0,
        limit: maxPlotPoints,
        stride: initialStride,
      });
      if (seq !== plotRequestSeq) return;
      const neededStride = Math.max(1, Math.ceil(res.total_rows / maxPlotPoints));
      if (neededStride > res.stride) {
        res = await rpc().call("run.data", {
          run: id,
          source: res.source,
          offset: 0,
          limit: maxPlotPoints,
          stride: neededStride,
        });
        if (seq !== plotRequestSeq) return;
      }
      persistedRows = res.total_rows;
      series = FrameSeries.fromTable(res.columns, res.rows, res.offset, res.stride);
      plotMeta = {
        kind: "persisted",
        source: res.source,
        location: res.location,
        totalRows: res.total_rows,
        stride: res.stride,
        truncated: res.truncated ?? false,
      };
    } catch (err) {
      if (seq !== plotRequestSeq) return;
      plotError = errorText(err);
    } finally {
      if (seq === plotRequestSeq) plotLoading = false;
    }
  }

  function handleResultsSourceChange(source: ActualDataSource): void {
    preferredSource = source;
    if (plotMeta.kind === "persisted" && plotMeta.source !== source) {
      void hydratePlot(persistedRows ?? 0, source);
    }
  }

  function reloadPlot(): void {
    const known = persistedRows ?? (plotMeta.kind === "persisted" ? plotMeta.totalRows : 0);
    void hydratePlot(known, preferredSource);
  }

  function append(added: LogLine[]): void {
    if (added.length === 0) return;
    lines.push(...added);
    const excess = lines.length - maxLines;
    if (excess > 0) {
      lines.splice(0, excess);
      hiddenLines += excess;
    }
  }

  async function stop(): Promise<void> {
    try {
      await stopRun(id);
      toast.info(`Stopping ${id}`);
    } catch (error) {
      problem = errorText(error);
    }
  }

  async function downloadBundle(): Promise<void> {
    if (downloading) return;
    downloading = true;
    try {
      await downloadRunArchive(token(), id);
      toast.success(`Downloaded ${id}.zip`);
    } catch (error) {
      problem = errorText(error);
    } finally {
      downloading = false;
    }
  }

  async function toggleArchive(): Promise<void> {
    if (!run || archiving) return;
    const next = !(run.archived ?? false);
    archiving = true;
    try {
      await setRunArchived(id, next);
      if (next) {
        await rpc().call("run.unsubscribe", { run: id }).catch(() => {});
      } else {
        await follow();
      }
      toast.success(next ? `Archived ${id}` : `Unarchived ${id}`);
    } catch (error) {
      problem = errorText(error);
    } finally {
      archiving = false;
    }
  }

  async function confirmRemove(): Promise<void> {
    confirmRemoveOpen = false;
    try {
      await removeRun(id);
      toast.success(`Deleted ${id}`);
      location.hash = "#/";
    } catch (error) {
      problem = errorText(error);
    }
  }
</script>

<div class="flex flex-col gap-4">
  <div class="flex flex-wrap items-center gap-3">
    <Breadcrumb.Root>
      <Breadcrumb.List>
        <Breadcrumb.Item>
          <Breadcrumb.Link href="#/">Runs</Breadcrumb.Link>
        </Breadcrumb.Item>
        <Breadcrumb.Separator />
        <Breadcrumb.Item>
          <Breadcrumb.Page class="font-mono font-semibold">{id}</Breadcrumb.Page>
        </Breadcrumb.Item>
      </Breadcrumb.List>
    </Breadcrumb.Root>

    {#if run}
      <StatusBadge status={run.status} />
      {#if run.archived}
        <Badge variant="secondary" class="px-1.5">Archived</Badge>
      {/if}
      {#if run.dry_run}
        <Badge variant="outline" class="px-1.5 text-muted-foreground">Dry run</Badge>
      {/if}
      {#if run.owner}
        <Badge variant="outline" class="px-1.5 text-muted-foreground">{run.owner}</Badge>
      {/if}
      <div class="ml-auto flex flex-wrap items-center gap-2">
        <Button href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })} variant="outline" size="sm">
          <FileCode2Icon data-icon="inline-start" />
          Open in flowchart
        </Button>
        {#if hasEnded(run)}
          <Button variant="outline" size="sm" onclick={() => void downloadBundle()} disabled={downloading}>
            {#if downloading}
              <Spinner data-icon="inline-start" />
              Preparing…
            {:else}
              <DownloadIcon data-icon="inline-start" />
              Download
            {/if}
          </Button>
          <Button variant="outline" size="sm" onclick={() => void toggleArchive()} disabled={archiving}>
            {#if run.archived}
              <ArchiveRestoreIcon data-icon="inline-start" />
              Unarchive
            {:else}
              <ArchiveIcon data-icon="inline-start" />
              Archive
            {/if}
          </Button>
        {:else}
          <Button variant="outline" size="sm" onclick={() => void stop()} disabled={run.status === "stopping"}>
            {#if run.status === "stopping"}
              <Spinner data-icon="inline-start" />
              Stopping…
            {:else}
              <SquareIcon data-icon="inline-start" />
              Stop
            {/if}
          </Button>
        {/if}
      </div>
    {/if}
  </div>

  {#if gone}
    <Card.Root>
      <Card.Content>
        <Empty.Root>
          <Empty.Header>
            <Empty.Media variant="icon">
              <SearchXIcon />
            </Empty.Media>
            <Empty.Title>Run not found</Empty.Title>
            <Empty.Description>
              There is no run <code class="font-mono">{id}</code>; it may have been removed.
            </Empty.Description>
          </Empty.Header>
          <Empty.Content>
            <Button href="#/" variant="outline" size="sm">
              <ArrowLeftIcon data-icon="inline-start" />
              Back to runs
            </Button>
          </Empty.Content>
        </Empty.Root>
      </Card.Content>
    </Card.Root>
  {:else}
    {#if problem}
      <Alert.Root variant="destructive">
        <CircleAlertIcon />
        <Alert.Title>Error</Alert.Title>
        <Alert.Description>{problem}</Alert.Description>
      </Alert.Root>
    {/if}

    {#if run}
      <Card.Root>
        <Card.Content class="flex flex-col gap-3">
          <div class="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <div class="flex min-w-0 flex-col gap-0.5">
              <span class="text-xs text-muted-foreground">Recipe</span>
              <Tooltip.Root>
                <Tooltip.Trigger>
                  {#snippet child({ props })}
                    <a
                      href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })}
                      class="truncate font-mono text-xs font-medium text-foreground hover:text-primary hover:underline"
                      {...props}
                    >
                      {baseName(run.recipe)}
                    </a>
                  {/snippet}
                </Tooltip.Trigger>
                <Tooltip.Content class="max-w-md font-mono text-xs break-all">{run.recipe}</Tooltip.Content>
              </Tooltip.Root>
            </div>
            <div class="flex min-w-0 flex-col gap-0.5">
              <span class="text-xs text-muted-foreground">Adapters</span>
              <Tooltip.Root>
                <Tooltip.Trigger>
                  {#snippet child({ props })}
                    <span class="truncate font-mono text-xs text-foreground" {...props}>{baseName(run.adapter_dir)}</span>
                  {/snippet}
                </Tooltip.Trigger>
                <Tooltip.Content class="max-w-md font-mono text-xs break-all">{run.adapter_dir}</Tooltip.Content>
              </Tooltip.Root>
            </div>
            <div class="flex min-w-0 flex-col gap-0.5">
              <span class="text-xs text-muted-foreground">Started</span>
              <span class="font-mono text-xs tabular-nums">{dateTime(run.created_at)}</span>
            </div>
            <div class="flex min-w-0 flex-col gap-0.5">
              <span class="text-xs text-muted-foreground">{run.finished_at !== null ? "Duration" : "Elapsed"}</span>
              <span class="font-mono text-xs tabular-nums">
                {run.finished_at !== null ? `${duration(run.created_at, run.finished_at)} (ended ${dateTime(run.finished_at)})` : "In progress"}
              </span>
            </div>
          </div>
          {#if run.note}
            <div class="flex flex-col gap-0.5 border-t pt-2.5">
              <span class="text-xs text-muted-foreground">Note</span>
              <p class="text-xs text-foreground">{run.note}</p>
            </div>
          {/if}
        </Card.Content>
      </Card.Root>

      {#if run.err}
        <Alert.Root variant="destructive">
          <CircleAlertIcon />
          <Alert.Title>Run failed</Alert.Title>
          <Alert.Description class="font-mono text-xs break-all">{run.err}</Alert.Description>
        </Alert.Root>
      {/if}
    {/if}

    {#if run?.archived}
      <p class="text-sm text-muted-foreground">Unarchive this run to view measurements, events and source files.</p>
    {:else}
    {#if live}
      <RunLiveStrip {live} />
    {/if}

    <RunPlotCard
      {series}
      {plotMeta}
      loading={plotLoading}
      error={plotError}
      ended={run ? hasEnded(run) : false}
      dryRun={run?.dry_run ?? false}
      {hasPersisted}
      {dropped}
      onreload={reloadPlot}
    />

    <Tabs.Root bind:value={activeTab}>
      <Tabs.List
        class="**:data-[slot=badge]:min-w-5 **:data-[slot=badge]:rounded-full **:data-[slot=badge]:bg-muted-foreground/30 **:data-[slot=badge]:px-1"
      >
        {#if hasPersisted}
          <Tabs.Trigger value="results">
            <Table2Icon data-icon="inline-start" />
            Results
            {#if persistedRows !== null}
              <Badge variant="secondary" class="tabular-nums">
                {persistedRows.toLocaleString()}
              </Badge>
            {/if}
          </Tabs.Trigger>
        {/if}
        <Tabs.Trigger value="log">
          <ScrollTextIcon data-icon="inline-start" />
          Event log
          <Badge variant={issueCount > 0 ? "destructive" : "secondary"}>
            {lines.length}
          </Badge>
        </Tabs.Trigger>
        <Tabs.Trigger value="files">
          <FolderArchiveIcon data-icon="inline-start" />
          Files &amp; snapshots
          {#if files.length > 0 || hasPersisted}
            <Badge variant="secondary">{files.length}</Badge>
          {/if}
        </Tabs.Trigger>
      </Tabs.List>

      {#if hasPersisted}
        <Tabs.Content value="results" class="mt-3">
          <RunResults
            runId={id}
            running={run ? !hasEnded(run) : false}
            {dataFile}
            {databaseFile}
            refreshKey={resultsRefreshKey}
            onSourceChange={handleResultsSourceChange}
            onTotalRows={(total) => (persistedRows = total)}
          />
        </Tabs.Content>
      {/if}

      <Tabs.Content value="log" class="mt-3">
        <RunLog {lines} {hiddenLines} />
      </Tabs.Content>

      <Tabs.Content value="files" class="mt-3">
        <RunFiles runId={id} dryRun={run?.dry_run ?? false} {dataFile} {databaseFile} {files} onproblem={(msg) => (problem = msg)} />
      </Tabs.Content>
    </Tabs.Root>
    {/if}

    {#if run && hasEnded(run)}
      <Card.Root class="border-destructive/40">
        <Card.Header>
          <Card.Title class="flex items-center gap-2 text-sm text-destructive">
            <TriangleAlertIcon class="size-4" />
            Danger Zone
          </Card.Title>
          <Card.Description>
            Deleting permanently removes this run record, event log, and compiled snapshots. Use <strong>Archive</strong> above if you only want to hide it from the main list.
          </Card.Description>
        </Card.Header>
        <Card.Content class="flex items-center justify-between gap-4">
          <div class="text-xs text-muted-foreground">
            Run <code class="font-mono text-foreground">{id}</code> cannot be recovered after deletion.
          </div>
          <Button variant="destructive" size="sm" onclick={() => (confirmRemoveOpen = true)}>
            <Trash2Icon data-icon="inline-start" />
            Delete run
          </Button>
        </Card.Content>
      </Card.Root>
    {/if}
  {/if}
</div>

<RemoveRunDialog runId={confirmRemoveOpen ? id : null} onconfirm={() => void confirmRemove()} oncancel={() => (confirmRemoveOpen = false)} />
