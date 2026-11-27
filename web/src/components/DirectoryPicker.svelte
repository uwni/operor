<script lang="ts">
  import ArrowUpIcon from "@lucide/svelte/icons/arrow-up";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import FolderIcon from "@lucide/svelte/icons/folder";
  import FolderOpenIcon from "@lucide/svelte/icons/folder-open";
  import * as Alert from "$lib/components/ui/alert";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Button } from "$lib/components/ui/button";
  import * as Dialog from "$lib/components/ui/dialog";
  import * as Empty from "$lib/components/ui/empty";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { ScrollArea } from "$lib/components/ui/scroll-area";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import FileTreeBranch, { type FileTreeNode } from "./FileTreeBranch.svelte";
  import { app, token } from "../lib/app.svelte";
  import { dirName, joinPath, pathCrumbs } from "../lib/format";
  import { listFiles, type Entry, type Listing } from "../lib/gateway";
  import { errorText } from "../lib/rpc";

  let {
    value,
    onselect,
    compact = false,
    title = "Choose adapter directory",
    description = "Click a folder to select it, use the arrow to preview its contents, or double-click to enter it.",
  }: {
    value: string;
    onselect: (dir: string) => void;
    compact?: boolean;
    title?: string;
    description?: string;
  } = $props();

  let open = $state(false);
  let rootDir = $state("");
  let picked = $state("");
  let listing = $state<Listing | null>(null);
  let loading = $state(false);
  let problem = $state<string | null>(null);
  let requestSeq = 0;

  const breadcrumbs = $derived(pathCrumbs(listing?.dir ?? rootDir));

  function toNodes(baseDir: string, entries: Entry[]): FileTreeNode[] {
    return entries
      .filter((entry) => entry.directory || entry.kind === "recipe")
      .map((entry) => {
        const fullPath = joinPath(baseDir, entry.name);
        return entry.directory
          ? { type: "folder", name: entry.name, path: fullPath }
          : { type: "file", name: entry.name, path: fullPath, disabled: true };
      });
  }

  const treeNodes = $derived<FileTreeNode[]>(listing ? toNodes(listing.dir, listing.entries) : []);

  async function openRoot(target: string, fallback = true): Promise<void> {
    const seq = ++requestSeq;
    rootDir = target;
    loading = true;
    problem = null;
    try {
      const result = await listFiles(token(), target);
      if (seq !== requestSeq) return;
      listing = result;
      rootDir = result.dir;
      picked = result.dir;
    } catch (error) {
      if (seq !== requestSeq) return;
      if (fallback) {
        const parent = dirName(target);
        const cwd = app.info?.cwd ?? "/";
        const retryTarget = parent && parent !== target ? parent : cwd !== target ? cwd : null;
        if (retryTarget) {
          void openRoot(retryTarget, false);
          return;
        }
      }
      listing = null;
      problem = errorText(error);
    } finally {
      if (seq === requestSeq) loading = false;
    }
  }

  async function loadChildren(folder: FileTreeNode): Promise<FileTreeNode[]> {
    const result = await listFiles(token(), folder.path);
    return toNodes(result.dir, result.entries);
  }

  function handleOpenChange(next: boolean): void {
    open = next;
    if (next) {
      const start = value.trim() || app.info?.adapter_dir || app.info?.cwd || "/";
      void openRoot(start);
    }
  }

  function confirm(): void {
    if (!picked) return;
    open = false;
    onselect(picked);
  }
</script>

<Dialog.Root {open} onOpenChange={handleOpenChange}>
  <Dialog.Trigger>
    {#snippet child({ props })}
      {#if compact}
        <Tooltip.Root>
          <Tooltip.Trigger>
            {#snippet child({ props: tipProps })}
              <InputGroup.Button
                {...props}
                {...tipProps}
                type="button"
                size="icon-xs"
                aria-label="Browse adapter directory"
              >
                <FolderOpenIcon />
              </InputGroup.Button>
            {/snippet}
          </Tooltip.Trigger>
          <Tooltip.Content>Browse directories</Tooltip.Content>
        </Tooltip.Root>
      {:else}
        <InputGroup.Button {...props} type="button">
          <FolderOpenIcon data-icon="inline-start" />
          Browse
        </InputGroup.Button>
      {/if}
    {/snippet}
  </Dialog.Trigger>

  <Dialog.Content class="sm:max-w-lg">
    <Dialog.Header>
      <Dialog.Title>{title}</Dialog.Title>
      <Dialog.Description>{description}</Dialog.Description>
    </Dialog.Header>

    <div class="flex min-w-0 flex-col gap-3">
      <div class="flex min-w-0 items-center gap-2 rounded-lg border px-2.5 py-1.5">
        <Button
          type="button"
          variant="outline"
          size="icon-xs"
          aria-label="Parent directory"
          disabled={!listing?.parent || loading}
          onclick={() => listing?.parent && void openRoot(listing.parent, false)}
        >
          <ArrowUpIcon />
        </Button>
        <Breadcrumb.Root class="min-w-0 flex-1 overflow-x-auto">
          <Breadcrumb.List class="flex-nowrap font-mono text-xs">
            {#each breadcrumbs as crumb, index (crumb.path)}
              {#if index > 0}
                <Breadcrumb.Separator />
              {/if}
              <Breadcrumb.Item>
                {#if index === breadcrumbs.length - 1}
                  <Breadcrumb.Page>{crumb.label}</Breadcrumb.Page>
                {:else}
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    class="h-auto px-1 py-0 font-mono"
                    onclick={() => void openRoot(crumb.path, false)}
                  >
                    {crumb.label}
                  </Button>
                {/if}
              </Breadcrumb.Item>
            {/each}
          </Breadcrumb.List>
        </Breadcrumb.Root>
      </div>

      {#if problem}
        <Alert.Root variant="destructive">
          <CircleAlertIcon />
          <Alert.Title>Could not list directory</Alert.Title>
          <Alert.Description>{problem}</Alert.Description>
        </Alert.Root>
      {:else if loading && listing === null}
        <div class="flex flex-col gap-2 rounded-lg border p-3">
          <Skeleton class="h-7 w-2/3" />
          <Skeleton class="h-7 w-1/2" />
          <Skeleton class="h-7 w-3/5" />
        </div>
      {:else if treeNodes.length === 0}
        <div class="rounded-lg border">
          <Empty.Root>
            <Empty.Header>
              <Empty.Media variant="icon">
                <FolderIcon />
              </Empty.Media>
              <Empty.Title>No folders or YAML files here</Empty.Title>
              <Empty.Description>Navigate up or select this folder below.</Empty.Description>
            </Empty.Header>
          </Empty.Root>
        </div>
      {:else}
        <ScrollArea class="h-72 rounded-lg border [&_[data-slot=scroll-area-viewport]>div]:w-full [&_[data-slot=scroll-area-viewport]>div]:table-fixed">
          <div class="min-w-0 p-2">
            {#key listing?.dir}
              <FileTreeBranch
                nodes={treeNodes}
                selected={picked}
                selectFolders
                {loadChildren}
                onSelect={(node) => (picked = node.path)}
                onOpenFolder={(folder) => void openRoot(folder.path, false)}
              />
            {/key}
          </div>
        </ScrollArea>
      {/if}

      {#if picked}
        <div class="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
          <span class="shrink-0">Selected:</span>
          <code class="min-w-0 flex-1 truncate font-mono text-foreground" title={picked}>{picked}</code>
        </div>
      {/if}
    </div>

    <Dialog.Footer>
      <Dialog.Close>
        {#snippet child({ props })}
          <Button variant="outline" {...props}>Cancel</Button>
        {/snippet}
      </Dialog.Close>
      <Button type="button" disabled={!picked} onclick={confirm}>Use folder</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
