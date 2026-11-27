<!-- Choosing a recipe: the directories and recipes in a directory, as `operor
     web` lists them, starting where it runs; and making a new recipe. -->
<script lang="ts">
  import ArrowUpIcon from "@lucide/svelte/icons/arrow-up";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import FolderIcon from "@lucide/svelte/icons/folder";
  import FolderOpenIcon from "@lucide/svelte/icons/folder-open";
  import PlusIcon from "@lucide/svelte/icons/plus";
  import SearchIcon from "@lucide/svelte/icons/search";
  import XIcon from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Dialog from "$lib/components/ui/dialog";
  import * as Empty from "$lib/components/ui/empty";
  import * as Field from "$lib/components/ui/field";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Table from "$lib/components/ui/table";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { app, token } from "../lib/app.svelte";
  import { joinPath } from "../lib/format";
  import { listFiles, writeFile, type Listing } from "../lib/gateway";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  let { dir }: { dir: string | null } = $props();
  const current = $derived(dir ?? app.info?.cwd ?? "/");
  let listing = $state<Listing | null>(null);
  let problem = $state<string | null>(null);
  let filter = $state("");
  let dialogOpen = $state(false);
  let name = $state("");
  let createProblem = $state<string | null>(null);
  let creating = $state(false);

  const newRecipe = "instruments: {}\npipeline:\n  record: all\ntasks: []\n";

  const breadcrumbs = $derived.by(() => {
    const path = listing?.dir ?? current;
    const isWindows = path.includes("\\") && !path.includes("/");
    const sep = isWindows ? "\\" : "/";
    const parts = path.split(/[\\/]+/).filter(Boolean);
    const items: { label: string; path: string }[] = [];
    if (!isWindows && path.startsWith("/")) {
      items.push({ label: "/", path: "/" });
      let acc = "";
      for (const part of parts) {
        acc += `/${part}`;
        items.push({ label: part, path: acc });
      }
    } else {
      let acc = "";
      for (let i = 0; i < parts.length; i++) {
        const part = parts[i]!;
        acc = i === 0 ? (part.endsWith(":") ? `${part}${sep}` : part) : joinPath(acc, part);
        items.push({ label: part, path: acc });
      }
    }
    return items;
  });

  const visibleEntries = $derived(
    (listing?.entries ?? []).filter((entry) => entry.directory || entry.kind === "recipe"),
  );

  const filteredEntries = $derived.by(() => {
    const q = filter.trim().toLowerCase();
    return q === "" ? visibleEntries : visibleEntries.filter((entry) => entry.name.toLowerCase().includes(q));
  });

  $effect(() => {
    const target = current;
    listing = null;
    problem = null;
    filter = "";
    listFiles(token(), target).then(
      (result) => {
        if (target === current) listing = result;
      },
      (error: unknown) => {
        if (target === current) problem = errorText(error);
      },
    );
  });

  function openNewDialog(): void {
    name = "";
    createProblem = null;
    dialogOpen = true;
  }

  async function create(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    createProblem = null;
    const trimmed = name.trim().replace(/\.yaml$/i, "");
    const file = `${trimmed}.yaml`;
    if (trimmed === "" || /[\\/]/.test(file)) {
      createProblem = "Give a file name without a directory.";
      return;
    }
    if (listing?.entries.some((entry) => entry.name === file)) {
      createProblem = `${file} already exists.`;
      return;
    }
    creating = true;
    const path = joinPath(listing?.dir ?? current, file);
    try {
      await writeFile(token(), path, newRecipe);
      dialogOpen = false;
      toast.success(`Created ${file}`);
      location.hash = href({ name: "recipe", path, adapters: null });
    } catch (error) {
      createProblem = errorText(error);
    } finally {
      creating = false;
    }
  }
</script>

<div class="mx-auto flex max-w-4xl flex-col gap-4">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <h1 class="text-lg font-semibold tracking-tight">Recipes</h1>
    <Button size="sm" disabled={listing === null} onclick={openNewDialog}>
      <PlusIcon data-icon="inline-start" />
      New recipe
    </Button>
  </div>

  <div class="flex flex-wrap items-center gap-2 rounded-lg border bg-card px-3 py-2">
    {#if listing?.parent !== null && listing !== null}
      {@const parentDir = listing.parent}
      <Tooltip.Root>
        <Tooltip.Trigger>
          {#snippet child({ props })}
            <Button href={href({ name: "recipes", dir: parentDir })} variant="outline" size="icon-xs" aria-label="Parent directory" {...props}>
              <ArrowUpIcon />
            </Button>
          {/snippet}
        </Tooltip.Trigger>
        <Tooltip.Content>Up to parent directory</Tooltip.Content>
      </Tooltip.Root>
    {/if}
    <Breadcrumb.Root class="min-w-0 flex-1">
      <Breadcrumb.List class="font-mono text-xs">
        {#each breadcrumbs as crumb, index (crumb.path)}
          {#if index > 0}
            <Breadcrumb.Separator />
          {/if}
          <Breadcrumb.Item>
            {#if index === breadcrumbs.length - 1}
              <Breadcrumb.Page>{crumb.label}</Breadcrumb.Page>
            {:else}
              <Breadcrumb.Link href={href({ name: "recipes", dir: crumb.path })}>{crumb.label}</Breadcrumb.Link>
            {/if}
          </Breadcrumb.Item>
        {/each}
      </Breadcrumb.List>
    </Breadcrumb.Root>
    {#if visibleEntries.length > 0}
      <InputGroup.Root class="w-48">
        <InputGroup.Addon>
          <SearchIcon />
        </InputGroup.Addon>
        <InputGroup.Input class="text-xs" placeholder="Filter…" bind:value={filter} />
        {#if filter !== ""}
          <InputGroup.Addon align="inline-end">
            <InputGroup.Button size="icon-xs" aria-label="Clear filter" onclick={() => (filter = "")}>
              <XIcon />
            </InputGroup.Button>
          </InputGroup.Addon>
        {/if}
      </InputGroup.Root>
    {/if}
  </div>

  {#if problem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Could not list directory</Alert.Title>
      <Alert.Description>{problem}</Alert.Description>
    </Alert.Root>
  {:else if listing === null}
    <Card.Root size="sm">
      <Card.Content class="flex flex-col gap-2.5 py-4">
        {#each [1, 2, 3, 4] as row (row)}
          <div class="flex items-center justify-between gap-4">
            <Skeleton class="h-4 w-48" />
            <Skeleton class="h-5 w-14 rounded-full" />
          </div>
        {/each}
      </Card.Content>
    </Card.Root>
  {:else if visibleEntries.length === 0}
    <Card.Root>
      <Card.Content>
        <Empty.Root>
          <Empty.Header>
            <Empty.Media variant="icon">
              <FolderOpenIcon />
            </Empty.Media>
            <Empty.Title>No recipes in this folder</Empty.Title>
            <Empty.Description>Navigate to another directory or create a new recipe here.</Empty.Description>
          </Empty.Header>
          <Empty.Content>
            <div class="flex items-center gap-2">
              {#if listing.parent !== null}
                <Button href={href({ name: "recipes", dir: listing.parent })} variant="outline" size="sm">
                  <ArrowUpIcon data-icon="inline-start" />
                  Parent folder
                </Button>
              {/if}
              <Button size="sm" onclick={openNewDialog}>
                <PlusIcon data-icon="inline-start" />
                New recipe
              </Button>
            </div>
          </Empty.Content>
        </Empty.Root>
      </Card.Content>
    </Card.Root>
  {:else}
    <Card.Root size="sm">
      <Card.Content class="px-0">
        {#if filteredEntries.length === 0}
          <Empty.Root class="py-8">
            <Empty.Header>
              <Empty.Media variant="icon">
                <SearchIcon />
              </Empty.Media>
              <Empty.Title>No matching files</Empty.Title>
              <Empty.Description>Nothing in this folder matches "{filter}".</Empty.Description>
            </Empty.Header>
            <Empty.Content>
              <Button variant="outline" size="sm" onclick={() => (filter = "")}>Clear filter</Button>
            </Empty.Content>
          </Empty.Root>
        {:else}
          <Table.Root>
            <Table.Header>
              <Table.Row>
                <Table.Head class="pl-4">Name</Table.Head>
                <Table.Head class="w-28 pr-4 text-right">Type</Table.Head>
              </Table.Row>
            </Table.Header>
            <Table.Body>
              {#each filteredEntries as entry (entry.name)}
                <Table.Row>
                  <Table.Cell class="pl-4">
                    {#if entry.directory}
                      <a
                        href={href({ name: "recipes", dir: joinPath(listing.dir, entry.name) })}
                        class="inline-flex items-center gap-2 text-foreground hover:text-primary hover:underline"
                      >
                        <FolderIcon class="size-4 shrink-0 text-muted-foreground" />
                        <span>{entry.name}/</span>
                      </a>
                    {:else}
                      <a
                        href={href({ name: "recipe", path: joinPath(listing.dir, entry.name), adapters: null })}
                        class="inline-flex items-center gap-2 font-mono text-xs text-primary hover:underline"
                      >
                        <FileCode2Icon class="size-4 shrink-0" />
                        <span>{entry.name}</span>
                      </a>
                    {/if}
                  </Table.Cell>
                  <Table.Cell class="pr-4 text-right">
                    <Badge variant={entry.directory ? "secondary" : "outline"}>{entry.directory ? "folder" : "recipe"}</Badge>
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

<Dialog.Root bind:open={dialogOpen}>
  <Dialog.Content>
    <Dialog.Header>
      <Dialog.Title>New recipe</Dialog.Title>
      <Dialog.Description class="font-mono text-xs break-all">
        {listing?.dir ?? current}
      </Dialog.Description>
    </Dialog.Header>
    <form class="flex flex-col gap-4" onsubmit={(event) => void create(event)}>
      <Field.FieldGroup>
        <Field.Field data-invalid={createProblem !== null ? true : undefined}>
          <Field.FieldLabel for="new-recipe-name">File name</Field.FieldLabel>
          <InputGroup.Root>
            <InputGroup.Input
              id="new-recipe-name"
              class="font-mono"
              placeholder="sweep-experiment"
              aria-invalid={createProblem !== null ? true : undefined}
              bind:value={name}
            />
            <InputGroup.Addon align="inline-end">
              <InputGroup.Text class="font-mono text-xs">.yaml</InputGroup.Text>
            </InputGroup.Addon>
          </InputGroup.Root>
          {#if createProblem}
            <Field.FieldError>{createProblem}</Field.FieldError>
          {:else}
            <Field.FieldDescription>Creates a minimal recipe and opens it in the flowchart editor.</Field.FieldDescription>
          {/if}
        </Field.Field>
      </Field.FieldGroup>
      <Dialog.Footer>
        <Dialog.Close>
          {#snippet child({ props })}
            <Button variant="outline" {...props}>Cancel</Button>
          {/snippet}
        </Dialog.Close>
        <Button type="submit" disabled={name.trim() === "" || creating}>
          {#if creating}
            <Spinner data-icon="inline-start" />
            Creating…
          {:else}
            Create recipe
          {/if}
        </Button>
      </Dialog.Footer>
    </form>
  </Dialog.Content>
</Dialog.Root>
