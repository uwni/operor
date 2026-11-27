<script lang="ts">
  import ActivityIcon from "@lucide/svelte/icons/activity";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CopyIcon from "@lucide/svelte/icons/copy";
  import ExternalLinkIcon from "@lucide/svelte/icons/external-link";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import MoreHorizontalIcon from "@lucide/svelte/icons/more-horizontal";
  import SearchIcon from "@lucide/svelte/icons/search";
  import SquareIcon from "@lucide/svelte/icons/square";
  import Trash2Icon from "@lucide/svelte/icons/trash-2";
  import XIcon from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import * as Empty from "$lib/components/ui/empty";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Table from "$lib/components/ui/table";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import RemoveRunDialog from "../components/RemoveRunDialog.svelte";
  import StatusBadge from "../components/StatusBadge.svelte";
  import { app, hasEnded, info, rpc, stopRun } from "../lib/app.svelte";
  import { baseName, dateTime, duration } from "../lib/format";
  import type { RunInfo } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  type Filter = "all" | "active" | "finished" | "failed";

  const runs = $derived([...app.runs].reverse());
  const showOwner = $derived(runs.some((run) => run.owner != null));
  let query = $state("");
  let filter = $state<Filter>("all");
  let problem = $state<string | null>(null);
  let pendingRemove = $state<string | null>(null);

  const counts = $derived.by(() => {
    let active = 0;
    let finished = 0;
    let failed = 0;
    for (const run of runs) {
      if (!hasEnded(run)) active++;
      else if (run.status === "finished") finished++;
      else if (run.status === "failed") failed++;
    }
    return { all: runs.length, active, finished, failed };
  });

  const filtered = $derived.by(() => {
    const q = query.trim().toLowerCase();
    return runs.filter((run) => {
      if (filter === "active" && hasEnded(run)) return false;
      if (filter === "finished" && run.status !== "finished") return false;
      if (filter === "failed" && run.status !== "failed") return false;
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

  async function confirmRemove(id: string): Promise<void> {
    pendingRemove = null;
    try {
      await rpc().call("run.remove", { run: id });
      toast.success(`Removed ${id}`);
    } catch (error) {
      problem = `Could not remove ${id}: ${errorText(error)}`;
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
</script>

<div class="flex flex-col gap-4">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <div class="flex items-center gap-2.5">
      <h1 class="text-lg font-semibold tracking-tight">Runs</h1>
      {#if runs.length > 0}
        <Badge variant="secondary" class="font-mono tabular-nums">{runs.length}</Badge>
      {/if}
    </div>
    <Button href="#/recipes" variant="outline" size="sm">
      <FileCode2Icon data-icon="inline-start" />
      Recipes
    </Button>
  </div>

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
    <Card.Root>
      <Card.Content>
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
      </Card.Content>
    </Card.Root>
  {:else}
    <div class="flex flex-wrap items-center justify-between gap-2">
      <InputGroup.Root class="w-full max-w-xs">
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

      <ToggleGroup.Root
        type="single"
        variant="outline"
        size="sm"
        value={filter}
        onValueChange={(next) => {
          if (next === "all" || next === "active" || next === "finished" || next === "failed") filter = next;
        }}
      >
        <ToggleGroup.Item value="all">All ({counts.all})</ToggleGroup.Item>
        <ToggleGroup.Item value="active">Active ({counts.active})</ToggleGroup.Item>
        <ToggleGroup.Item value="finished">Finished ({counts.finished})</ToggleGroup.Item>
        <ToggleGroup.Item value="failed">Failed ({counts.failed})</ToggleGroup.Item>
      </ToggleGroup.Root>
    </div>

    <Card.Root size="sm">
      <Card.Content class="px-0">
        {#if filtered.length === 0}
          <Empty.Root class="py-10">
            <Empty.Header>
              <Empty.Media variant="icon">
                <SearchIcon />
              </Empty.Media>
              <Empty.Title>No matching runs</Empty.Title>
              <Empty.Description>Try clearing the search query or choosing another status filter.</Empty.Description>
            </Empty.Header>
            <Empty.Content>
              <Button
                variant="outline"
                size="sm"
                onclick={() => {
                  query = "";
                  filter = "all";
                }}
              >
                Reset filters
              </Button>
            </Empty.Content>
          </Empty.Root>
        {:else}
          <Table.Root>
            <Table.Header>
              <Table.Row>
                <Table.Head class="pl-4">Run</Table.Head>
                <Table.Head>Recipe</Table.Head>
                {#if showOwner}
                  <Table.Head>Owner</Table.Head>
                {/if}
                <Table.Head>Status</Table.Head>
                <Table.Head>Started</Table.Head>
                <Table.Head>Took</Table.Head>
                <Table.Head class="pr-4 text-right">Actions</Table.Head>
              </Table.Row>
            </Table.Header>
            <Table.Body>
              {#each filtered as run (run.id)}
                <Table.Row>
                  <Table.Cell class="pl-4 font-mono">
                    <a href={href({ name: "run", id: run.id })} class="text-primary hover:underline">{run.id}</a>
                  </Table.Cell>
                  <Table.Cell>
                    <div class="flex items-center gap-2">
                      <Tooltip.Root>
                        <Tooltip.Trigger>
                          {#snippet child({ props })}
                            <a
                              href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })}
                              class="font-mono text-foreground hover:text-primary hover:underline"
                              {...props}
                            >
                              {baseName(run.recipe)}
                            </a>
                          {/snippet}
                        </Tooltip.Trigger>
                        <Tooltip.Content class="max-w-md font-mono text-xs break-all">
                          {run.recipe}
                        </Tooltip.Content>
                      </Tooltip.Root>
                      {#if run.dry_run}
                        <Badge variant="outline" class="font-mono text-status-dry">dry run</Badge>
                      {/if}
                    </div>
                  </Table.Cell>
                  {#if showOwner}
                    <Table.Cell class="font-mono text-xs text-muted-foreground">{run.owner ?? "—"}</Table.Cell>
                  {/if}
                  <Table.Cell>
                    <div class="flex items-center gap-2">
                      <StatusBadge status={run.status} />
                      {#if run.err}
                        <Tooltip.Root>
                          <Tooltip.Trigger>
                            {#snippet child({ props })}
                              <span class="max-w-xs truncate font-mono text-xs text-destructive" {...props}>{run.err}</span>
                            {/snippet}
                          </Tooltip.Trigger>
                          <Tooltip.Content class="max-w-md font-mono text-xs whitespace-pre-wrap">{run.err}</Tooltip.Content>
                        </Tooltip.Root>
                      {/if}
                    </div>
                  </Table.Cell>
                  <Table.Cell class="font-mono text-xs tabular-nums">{dateTime(run.created_at)}</Table.Cell>
                  <Table.Cell class="font-mono text-xs tabular-nums text-muted-foreground">
                    {run.finished_at !== null ? duration(run.created_at, run.finished_at) : "—"}
                  </Table.Cell>
                  <Table.Cell class="pr-4 text-right">
                    {#if !hasEnded(run)}
                      <Button variant="outline" size="xs" onclick={() => void stop(run)} disabled={run.status === "stopping"}>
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
                            <Button variant="ghost" size="icon-xs" aria-label="Actions for {run.id}" {...props}>
                              <MoreHorizontalIcon />
                            </Button>
                          {/snippet}
                        </DropdownMenu.Trigger>
                        <DropdownMenu.Content align="end" class="w-44">
                          <DropdownMenu.Group>
                            <DropdownMenu.Item onSelect={() => (location.hash = href({ name: "run", id: run.id }))}>
                              <ExternalLinkIcon />
                              Inspect run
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
                              Remove run
                            </DropdownMenu.Item>
                          </DropdownMenu.Group>
                        </DropdownMenu.Content>
                      </DropdownMenu.Root>
                    {/if}
                  </Table.Cell>
                </Table.Row>
              {/each}
            </Table.Body>
          </Table.Root>
        {/if}
      </Card.Content>
    </Card.Root>
  {/if}
</div>

<RemoveRunDialog runId={pendingRemove} onconfirm={(id) => void confirmRemove(id)} oncancel={() => (pendingRemove = null)} />
