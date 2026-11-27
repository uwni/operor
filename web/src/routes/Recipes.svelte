<!-- Choosing a recipe: a lazy-loaded file tree of directories and recipes as
     `operor web` lists them, starting where it runs; and making a new recipe. -->
<script lang="ts">
  import ArrowUpIcon from "@lucide/svelte/icons/arrow-up";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CornerDownRightIcon from "@lucide/svelte/icons/corner-down-right";
  import FolderOpenIcon from "@lucide/svelte/icons/folder-open";
  import PlusIcon from "@lucide/svelte/icons/plus";
  import SearchIcon from "@lucide/svelte/icons/search";
  import XIcon from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Dialog from "$lib/components/ui/dialog";
  import * as Empty from "$lib/components/ui/empty";
  import * as Field from "$lib/components/ui/field";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import FileTreeBranch, { type FileTreeNode } from "../components/FileTreeBranch.svelte";
  import { app, token } from "../lib/app.svelte";
  import { joinPath, pathCrumbs } from "../lib/format";
  import { listFiles, writeFile, type Entry, type Listing } from "../lib/gateway";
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

  const breadcrumbs = $derived(pathCrumbs(listing?.dir ?? current));

  function toTreeNodes(baseDir: string, entries: Entry[]): FileTreeNode[] {
    return entries
      .filter((entry) => entry.directory || entry.kind === "recipe")
      .map((entry) => {
        const fullPath = joinPath(baseDir, entry.name);
        return entry.directory
          ? { type: "folder", name: entry.name, path: fullPath }
          : {
              type: "file",
              name: entry.name,
              path: fullPath,
              href: href({ name: "recipe", path: fullPath, adapters: null }),
            };
      });
  }

  const visibleEntries = $derived(
    (listing?.entries ?? []).filter((entry) => entry.directory || entry.kind === "recipe"),
  );

  const filteredNodes = $derived.by(() => {
    if (!listing) return [];
    const q = filter.trim().toLowerCase();
    const entries = q === "" ? visibleEntries : visibleEntries.filter((entry) => entry.name.toLowerCase().includes(q));
    return toTreeNodes(listing.dir, entries);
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

  async function loadFolder(folder: FileTreeNode): Promise<FileTreeNode[]> {
    const result = await listFiles(token(), folder.path);
    return toTreeNodes(result.dir, result.entries);
  }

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

<div class="flex flex-col gap-4">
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
        <InputGroup.Input placeholder="Filter…" bind:value={filter} />
        {#if filter !== ""}
          <InputGroup.Addon align="inline-end">
            <InputGroup.Button size="icon-xs" aria-label="Clear filter" onclick={() => (filter = "")}>
              <XIcon />
            </InputGroup.Button>
          </InputGroup.Addon>
        {/if}
      </InputGroup.Root>
    {/if}
    <Button size="sm" disabled={listing === null} onclick={openNewDialog}>
      <PlusIcon data-icon="inline-start" />
      New recipe
    </Button>
  </div>

  {#if problem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Could not list directory</Alert.Title>
      <Alert.Description>{problem}</Alert.Description>
    </Alert.Root>
  {:else if listing === null}
    <Card.Root>
      <Card.Content class="flex flex-col gap-2.5">
        {#each [1, 2, 3, 4] as row (row)}
          <Skeleton class="h-7 w-2/3" />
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
    <Card.Root>
      <Card.Content>
        {#if filteredNodes.length === 0}
          <Empty.Root>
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
          {#key listing.dir}
            <FileTreeBranch nodes={filteredNodes} loadChildren={loadFolder}>
              {#snippet folderAction(folder)}
                <Tooltip.Root>
                  <Tooltip.Trigger>
                    {#snippet child({ props })}
                      <Button
                        {...props}
                        href={href({ name: "recipes", dir: folder.path })}
                        variant="ghost"
                        size="icon-xs"
                        aria-label="Open {folder.name}"
                      >
                        <CornerDownRightIcon />
                      </Button>
                    {/snippet}
                  </Tooltip.Trigger>
                  <Tooltip.Content>Open folder</Tooltip.Content>
                </Tooltip.Root>
              {/snippet}
            </FileTreeBranch>
          {/key}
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
