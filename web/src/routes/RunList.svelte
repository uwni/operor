<script lang="ts">
  import ActivityIcon from "@lucide/svelte/icons/activity";
  import ArchiveIcon from "@lucide/svelte/icons/archive";
  import ArchiveRestoreIcon from "@lucide/svelte/icons/archive-restore";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CopyIcon from "@lucide/svelte/icons/copy";
  import DownloadIcon from "@lucide/svelte/icons/download";
  import EllipsisVerticalIcon from "@lucide/svelte/icons/ellipsis-vertical";
  import ExternalLinkIcon from "@lucide/svelte/icons/external-link";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import SearchIcon from "@lucide/svelte/icons/search";
  import SquareIcon from "@lucide/svelte/icons/square";
  import Trash2Icon from "@lucide/svelte/icons/trash-2";
  import XIcon from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import * as Empty from "$lib/components/ui/empty";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Table from "$lib/components/ui/table";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import RemoveRunDialog from "../components/RemoveRunDialog.svelte";
  import StatusBadge from "../components/StatusBadge.svelte";
  import { app, rpc, hasEnded, info, removeRun, setRunArchived, stopRun, token } from "../lib/app.svelte";
  import { baseName, dateTime, duration } from "../lib/format";
  import { downloadRunArchive } from "../lib/gateway";
  import type { RunInfo } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  type Filter = "all" | "active" | "finished" | "failed" | "archived";

  const runs = $derived([...app.runs].reverse());
  const showOwner = $derived(runs.some((run) => run.owner != null));
  let query = $state("");
  let filter = $state<Filter>("all");
  let problem = $state<string | null>(null);
  let pendingRemove = $state<string | null>(null);

  function category(run: RunInfo): Filter {
    if (run.archived) return "archived";
    if (!hasEnded(run)) return "active";
    if (run.status === "finished" || run.status === "failed") return run.status;
    return "all";
  }

  const counts = $derived.by(() => {
    const totals = { all: 0, active: 0, finished: 0, failed: 0, archived: 0 };
    for (const run of runs) {
      const group = category(run);
      if (group !== "archived") totals.all++;
      if (group !== "all") totals[group]++;
    }
    return totals;
  });

  const filtered = $derived.by(() => {
    const q = query.trim().toLowerCase();
    return runs.filter((run) => {
      const group = category(run);
      if (filter === "all" ? group === "archived" : group !== filter) return false;
      if (
        q !== "" &&
        !run.id.toLowerCase().includes(q) &&
        !run.recipe.toLowerCase().includes(q) &&
        !(run.owner ?? "").toLowerCase().includes(q) &&
        !(run.note ?? "").toLowerCase().includes(q)
      ) {
        return false;
      }
      return true;
    });
  });

  async function stop(run: RunInfo): Promise<void> {
    try {
      await stopRun(run.id);
      toast.info(`Stopping ${run.id}`);
    } catch (error) {
      problem = `Could not stop ${run.id}: ${errorText(error)}`;
    }
  }

  async function toggleArchive(run: RunInfo): Promise<void> {
    const next = !(run.archived ?? false);
    try {
      await setRunArchived(run.id, next);
      toast.success(next ? `Archived ${run.id}` : `Unarchived ${run.id}`);
    } catch (error) {
      problem = `Could not ${next ? "archive" : "unarchive"} ${run.id}: ${errorText(error)}`;
    }
  }

  async function downloadBundle(id: string): Promise<void> {
    try {
      await downloadRunArchive(token(), id);
      toast.success(`Downloaded ${id}.zip`);
    } catch (error) {
      problem = `Could not download ${id}: ${errorText(error)}`;
    }
  }

  async function confirmRemove(id: string): Promise<void> {
    pendingRemove = null;
    try {
      await removeRun(id);
      toast.success(`Deleted ${id}`);
    } catch (error) {
      problem = `Could not delete ${id}: ${errorText(error)}`;
    }
  }

  async function copyId(id: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(id);
      toast.success("Run ID copied");
    } catch (error) {
      toast.error(errorText(error));
    }
  }
  const pendingStorage = $derived(runs.filter((run) =>
    !hasEnded(run) || run.storage_incomplete || (run.missing_frames ?? 0) > 0 || run.packaging !== "ready" ||
    (run.backup && !["off", "verified"].includes(run.backup))
  ));

  async function retryStorage(run: RunInfo) {
    try {
      await rpc().call("run.archive", { run: run.id, retry: true });
    } catch (error) {
      problem = errorText(error);
    }
  }
</script>

<div class="flex flex-col gap-4">
  {#if runs.length > 0}
    <details class="rounded-lg border p-3 text-sm" open={pendingStorage.some((r) => r.storage_incomplete || (r.missing_frames ?? 0) > 0 || r.packaging === "failed" || r.backup === "failed")}>
      <summary class="cursor-pointer font-medium">
        Shutdown check · {pendingStorage.length ? pendingStorage.length + " outstanding" : "No pending storage jobs"}
      </summary>
      <p class="mt-2 text-xs text-muted-foreground">Check the run results separately for missing measurements. Downloads are not tracked.</p>
      {#each pendingStorage as item (item.id)}
        <div class="mt-2 flex flex-wrap items-center gap-3">
          <a class="font-mono text-xs underline" href={href({ name: "run", id: item.id })}>{item.id}</a>
          {#if !hasEnded(item)}Running or flushing data
          {:else}
            {#if item.storage_incomplete}<span class="text-destructive">Storage incomplete · loss unknown</span>{/if}
            {#if item.missing_frames}<span class="text-destructive">{item.missing_frames} frames lost</span>{/if}
            <span>ZIP · {item.packaging ?? "pending"}</span>
            <span>Backup · {item.backup ?? "off"}</span>
            {#if item.packaging === "failed" || item.backup === "failed"}
              <Button variant="outline" size="xs" onclick={() => void retryStorage(item)}>Retry</Button>
            {/if}
          {/if}
        </div>
      {/each}
    </details>
  {/if}
  {#if problem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Action failed</Alert.Title>
      <Alert.Description>{problem}</Alert.Description>
      <Alert.Action>
        <Button variant="ghost" size="xs" onclick={() => (problem = null)}>Dismiss</Button>
      </Alert.Action>
    </Alert.Root>
  {/if}

  {#if app.runsProblem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>{info().daemon_exe_name} did not list the runs</Alert.Title>
      <Alert.Description>{app.runsProblem}</Alert.Description>
    </Alert.Root>
  {:else if runs.length === 0}
    <div class="rounded-lg border">
      <Empty.Root>
        <Empty.Header>
          <Empty.Media variant="icon">
            <ActivityIcon />
          </Empty.Media>
          <Empty.Title>No runs yet</Empty.Title>
          <Empty.Description>
            Runs started with <code class="font-mono">{info().exe_name} submit -d &lt;adapters&gt; &lt;recipe&gt;</code> or from the recipe editor show up here.
          </Empty.Description>
        </Empty.Header>
        <Empty.Content>
          <Button href="#/recipes" variant="outline" size="sm">
            <FileCode2Icon data-icon="inline-start" />
            Open recipes
          </Button>
        </Empty.Content>
      </Empty.Root>
    </div>
  {:else}
    <div class="flex flex-wrap items-center justify-between gap-2">
      <Tabs.Root
        value={filter}
        onValueChange={(next) => {
          if (next === "all" || next === "active" || next === "finished" || next === "failed" || next === "archived") {
            filter = next;
          }
        }}
      >
        <Tabs.List
          class="**:data-[slot=badge]:min-w-5 **:data-[slot=badge]:rounded-full **:data-[slot=badge]:bg-muted-foreground/30 **:data-[slot=badge]:px-1"
        >
          <Tabs.Trigger value="all">
            All
            {#if counts.all > 0}
              <Badge variant="secondary">{counts.all}</Badge>
            {/if}
          </Tabs.Trigger>
          <Tabs.Trigger value="active">
            Active
            {#if counts.active > 0}
              <Badge variant="secondary">{counts.active}</Badge>
            {/if}
          </Tabs.Trigger>
          <Tabs.Trigger value="finished">
            Finished
            {#if counts.finished > 0}
              <Badge variant="secondary">{counts.finished}</Badge>
            {/if}
          </Tabs.Trigger>
          <Tabs.Trigger value="failed">
            Failed
            {#if counts.failed > 0}
              <Badge variant="secondary">{counts.failed}</Badge>
            {/if}
          </Tabs.Trigger>
          <Tabs.Trigger value="archived">
            Archived
            {#if counts.archived > 0}
              <Badge variant="secondary">{counts.archived}</Badge>
            {/if}
          </Tabs.Trigger>
        </Tabs.List>
      </Tabs.Root>

      <div class="flex flex-wrap items-center gap-2">
        <InputGroup.Root class="w-full sm:w-64">
          <InputGroup.Addon>
            <SearchIcon />
          </InputGroup.Addon>
          <InputGroup.Input placeholder="Filter by run ID, recipe, owner…" bind:value={query} />
          {#if query !== ""}
            <InputGroup.Addon align="inline-end">
              <InputGroup.Button size="icon-xs" aria-label="Clear search" onclick={() => (query = "")}>
                <XIcon />
              </InputGroup.Button>
            </InputGroup.Addon>
          {/if}
        </InputGroup.Root>
        <Button href="#/recipes" variant="outline" size="sm">
          <FileCode2Icon data-icon="inline-start" />
          Recipes
        </Button>
      </div>
    </div>

    <div class="overflow-hidden rounded-lg border">
      <Table.Root>
        <Table.Header class="sticky top-0 z-10 bg-muted">
          <Table.Row>
            <Table.Head>Run</Table.Head>
            <Table.Head>Recipe</Table.Head>
            {#if showOwner}
              <Table.Head>Owner</Table.Head>
            {/if}
            <Table.Head>Status</Table.Head>
            <Table.Head>Started</Table.Head>
            <Table.Head>Took</Table.Head>
            <Table.Head class="text-right">
              <span class="sr-only">Actions</span>
            </Table.Head>
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {#each filtered as run (run.id)}
            <Table.Row>
              <Table.Cell>
                <Button
                  href={href({ name: "run", id: run.id })}
                  variant="link"
                  class="w-fit px-0 text-start text-foreground tabular-nums"
                >
                  {run.id}
                </Button>
              </Table.Cell>
              <Table.Cell>
                <div class="flex items-center gap-2">
                  <Tooltip.Root>
                    <Tooltip.Trigger>
                      {#snippet child({ props })}
                        <Button
                          href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })}
                          variant="link"
                          class="w-fit px-0 text-start text-foreground"
                          {...props}
                        >
                          {baseName(run.recipe)}
                        </Button>
                      {/snippet}
                    </Tooltip.Trigger>
                    <Tooltip.Content class="max-w-md font-mono text-xs break-all">
                      {run.recipe}
                    </Tooltip.Content>
                  </Tooltip.Root>
                  {#if run.dry_run}
                    <Badge variant="outline" class="px-1.5 text-muted-foreground">Dry run</Badge>
                  {/if}
                </div>
              </Table.Cell>
              {#if showOwner}
                <Table.Cell class="text-muted-foreground">{run.owner ?? "—"}</Table.Cell>
              {/if}
              <Table.Cell>
                <div class="flex items-center gap-2">
                  <StatusBadge status={run.status} />
                  {#if run.err}
                    <Tooltip.Root>
                      <Tooltip.Trigger>
                        {#snippet child({ props })}
                          <span class="max-w-xs truncate text-xs text-destructive" {...props}>{run.err}</span>
                        {/snippet}
                      </Tooltip.Trigger>
                      <Tooltip.Content class="max-w-md font-mono text-xs whitespace-pre-wrap">{run.err}</Tooltip.Content>
                    </Tooltip.Root>
                  {/if}
                </div>
              </Table.Cell>
              <Table.Cell class="tabular-nums">{dateTime(run.created_at)}</Table.Cell>
              <Table.Cell class="text-muted-foreground tabular-nums">
                {run.finished_at !== null ? duration(run.created_at, run.finished_at) : "—"}
              </Table.Cell>
              <Table.Cell class="text-right">
                {#if !hasEnded(run)}
                  <Button variant="outline" onclick={() => void stop(run)} disabled={run.status === "stopping"}>
                    {#if run.status === "stopping"}
                      <Spinner data-icon="inline-start" />
                      Stopping…
                    {:else}
                      <SquareIcon data-icon="inline-start" />
                      Stop
                    {/if}
                  </Button>
                {:else}
                  <DropdownMenu.Root>
                    <DropdownMenu.Trigger>
                      {#snippet child({ props })}
                        <Button
                          variant="ghost"
                          size="icon"
                          class="ms-auto flex size-8 text-muted-foreground data-[state=open]:bg-muted"
                          aria-label="Actions for {run.id}"
                          {...props}
                        >
                          <EllipsisVerticalIcon />
                          <span class="sr-only">Open menu</span>
                        </Button>
                      {/snippet}
                    </DropdownMenu.Trigger>
                    <DropdownMenu.Content align="end" class="w-48">
                      <DropdownMenu.Group>
                        <DropdownMenu.Item onSelect={() => (location.hash = href({ name: "run", id: run.id }))}>
                          <ExternalLinkIcon />
                          Inspect run
                        </DropdownMenu.Item>
                        <DropdownMenu.Item onSelect={() => void downloadBundle(run.id)}>
                          <DownloadIcon />
                          Download bundle
                        </DropdownMenu.Item>
                        <DropdownMenu.Item onSelect={() => void toggleArchive(run)}>
                          {#if run.archived}
                            <ArchiveRestoreIcon />
                            Unarchive run
                          {:else}
                            <ArchiveIcon />
                            Archive run
                          {/if}
                        </DropdownMenu.Item>
                        <DropdownMenu.Item onSelect={() => (location.hash = href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir }))}>
                          <FileCode2Icon />
                          Open in flowchart
                        </DropdownMenu.Item>
                        <DropdownMenu.Item onSelect={() => void copyId(run.id)}>
                          <CopyIcon />
                          Copy run ID
                        </DropdownMenu.Item>
                      </DropdownMenu.Group>
                      <DropdownMenu.Separator />
                      <DropdownMenu.Group>
                        <DropdownMenu.Item variant="destructive" onSelect={() => (pendingRemove = run.id)}>
                          <Trash2Icon />
                          Delete run…
                        </DropdownMenu.Item>
                      </DropdownMenu.Group>
                    </DropdownMenu.Content>
                  </DropdownMenu.Root>
                {/if}
              </Table.Cell>
            </Table.Row>
          {:else}
            <Table.Row>
              <Table.Cell colspan={showOwner ? 7 : 6} class="h-24 text-center">
                No matching runs.
              </Table.Cell>
            </Table.Row>
          {/each}
        </Table.Body>
      </Table.Root>
    </div>
  {/if}
</div>

<RemoveRunDialog runId={pendingRemove} onconfirm={(id) => void confirmRemove(id)} oncancel={() => (pendingRemove = null)} />
