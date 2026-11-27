<script lang="ts">
  import ArrowLeftIcon from "@lucide/svelte/icons/arrow-left";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CopyIcon from "@lucide/svelte/icons/copy";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import FolderArchiveIcon from "@lucide/svelte/icons/folder-archive";
  import InfoIcon from "@lucide/svelte/icons/info";
  import ScrollTextIcon from "@lucide/svelte/icons/scroll-text";
  import SearchXIcon from "@lucide/svelte/icons/search-x";
  import SquareIcon from "@lucide/svelte/icons/square";
  import Trash2Icon from "@lucide/svelte/icons/trash-2";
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
  import Plot from "../components/Plot.svelte";
  import RemoveRunDialog from "../components/RemoveRunDialog.svelte";
  import RunFiles from "../components/RunFiles.svelte";
  import RunLiveStrip from "../components/RunLiveStrip.svelte";
  import RunLog from "../components/RunLog.svelte";
  import StatusBadge from "../components/StatusBadge.svelte";
  import { app, hasEnded, info, rpc, stopRun } from "../lib/app.svelte";
  import { logLines, type LogLine, type Texts } from "../lib/events";
  import { baseName, dateTime, duration } from "../lib/format";
  import { FrameSeries } from "../lib/frames";
  import { Code, finalStatuses, type Live, type RunInfo } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText, RpcFailure } from "../lib/rpc";

  let { id }: { id: string } = $props();

  /** Most log lines kept; a long dry run logs every command. */
  const maxLines = 5000;

  const run = $derived<RunInfo | undefined>(app.runs.find((known) => known.id === id));
  let lines = $state<LogLine[]>([]);
  let hiddenLines = $state(0);
  let live = $state<Live | null>(null);
  let series = $state<FrameSeries | null>(null);
  /** Frames operord dropped because the page read too slowly. */
  let dropped = $state(0);
  let problem = $state<string | null>(null);
  let gone = $state(false);
  let dataFile = $state<string | null>(null);
  let databaseTable = $state<string | null>(null);
  let files = $state<string[]>([]);
  let confirmRemoveOpen = $state(false);
  let activeTab = $state<"log" | "files">("log");
  /** The next event to ask for when subscribing (again). */
  let nextSeq = 1;
  const texts: Texts = $derived(info());
  const issueCount = $derived(lines.filter((line) => line.level === "warning" || line.level === "error").length);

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
      if (params.event.type === "state" && finalStatuses.includes(params.event.data.status)) live = null;
      append(logLines(params.event, texts));
    });
    const stopFrames = connection.on("run.frames", (params) => {
      if (params.run !== id || series === null) return;
      dropped = params.dropped;
      series.add(params.frames);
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
      databaseTable = got.database_table ?? null;
      files = got.files ?? [];
      if (series === null) {
        series = new FrameSeries(got.columns, got.frame_count - (got.latest_frame ? 1 : 0));
        if (got.latest_frame) series.add([got.latest_frame]);
      }
      await rpc().call("run.subscribe", { run: id, from_seq: nextSeq, frames: true });
      problem = null;
    } catch (error) {
      if (error instanceof RpcFailure && error.error.code === Code.run_not_found) gone = true;
      else problem = errorText(error);
    }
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

  async function copyText(text: string, label: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      toast.success(label);
    } catch (error) {
      problem = errorText(error);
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

  async function confirmRemove(): Promise<void> {
    confirmRemoveOpen = false;
    try {
      await rpc().call("run.remove", { run: id });
      toast.success(`Removed ${id}`);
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
      {#if run.dry_run}
        <Badge variant="outline" class="font-mono text-status-dry">dry run</Badge>
      {/if}
      {#if run.owner}
        <Badge variant="secondary" class="font-mono">{run.owner}</Badge>
      {/if}
      <div class="ml-auto flex items-center gap-2">
        <Button href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })} variant="outline" size="sm">
          <FileCode2Icon data-icon="inline-start" />
          Open in flowchart
        </Button>
        {#if hasEnded(run)}
          <Button variant="destructive" size="sm" onclick={() => (confirmRemoveOpen = true)}>
            <Trash2Icon data-icon="inline-start" />
            Remove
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
      <Card.Root size="sm">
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

    {#if live}
      <RunLiveStrip {live} />
    {/if}

    {#if series && series.columns.length > 0}
      {#if run && hasEnded(run) && series.x.length < 2}
        <Alert.Root>
          <InfoIcon />
          <Alert.Title>Live plot unavailable for completed run</Alert.Title>
          <Alert.Description>
            The page plots frames streamed while a run is active; this run finished before it was opened.
            {#if dataFile !== null && databaseTable !== null}
              Data saved to <code class="font-mono text-xs">{dataFile}</code> and table <code class="font-mono text-xs">{databaseTable}</code>.
            {:else if dataFile !== null}
              Data saved to <code class="font-mono text-xs">{dataFile}</code>.
            {:else if databaseTable !== null}
              Data saved to table <code class="font-mono text-xs">{databaseTable}</code>.
            {:else if run.dry_run}
              Dry runs write no data file.
            {:else}
              Data are written to the recipe's <code class="font-mono text-xs">pipeline.file_path</code>.
            {/if}
          </Alert.Description>
          {#if dataFile !== null || databaseTable !== null}
            <Alert.Action>
              <Button
                variant="outline"
                size="xs"
                onclick={() =>
                  dataFile
                    ? void copyText(dataFile, "Data path copied")
                    : databaseTable && void copyText(databaseTable, "Table name copied")}
              >
                <CopyIcon data-icon="inline-start" />
                {dataFile !== null ? "Copy path" : "Copy table"}
              </Button>
            </Alert.Action>
          {/if}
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

    <Tabs.Root bind:value={activeTab}>
      <Tabs.List>
        <Tabs.Trigger value="log">
          <ScrollTextIcon data-icon="inline-start" />
          Event log
          <Badge variant={issueCount > 0 ? "destructive" : "secondary"} class="ml-1 font-mono text-[10px]">
            {lines.length}
          </Badge>
        </Tabs.Trigger>
        <Tabs.Trigger value="files">
          <FolderArchiveIcon data-icon="inline-start" />
          Files &amp; snapshots
          {#if files.length > 0 || dataFile !== null || databaseTable !== null}
            <Badge variant="secondary" class="ml-1 font-mono text-[10px]">{files.length}</Badge>
          {/if}
        </Tabs.Trigger>
      </Tabs.List>

      <Tabs.Content value="log" class="mt-3">
        <RunLog {lines} {hiddenLines} />
      </Tabs.Content>

      <Tabs.Content value="files" class="mt-3">
        <RunFiles runId={id} dryRun={run?.dry_run ?? false} {dataFile} {databaseTable} {files} onproblem={(msg) => (problem = msg)} />
      </Tabs.Content>
    </Tabs.Root>
  {/if}
</div>

<RemoveRunDialog runId={confirmRemoveOpen ? id : null} onconfirm={() => void confirmRemove()} oncancel={() => (confirmRemoveOpen = false)} />
