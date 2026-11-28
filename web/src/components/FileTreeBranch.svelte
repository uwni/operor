<script lang="ts" module>
  export interface FileTreeNode {
    type: "folder" | "file";
    name: string;
    path: string;
    /** Preloaded children for static trees; omit for lazy-loaded folders. */
    children?: FileTreeNode[];
    /** Optional navigation URL for file rows rendered as link buttons. */
    href?: string;
    /** Start expanded when rendered in a static tree. */
    defaultOpen?: boolean;
    /** Render file row as read-only preview item (non-clickable). */
    disabled?: boolean;
  }
</script>

<script lang="ts">
  import ChevronRightIcon from "@lucide/svelte/icons/chevron-right";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import FileTextIcon from "@lucide/svelte/icons/file-text";
  import FolderIcon from "@lucide/svelte/icons/folder";
  import FolderOpenIcon from "@lucide/svelte/icons/folder-open";
  import type { Snippet } from "svelte";
  import { SvelteMap, SvelteSet } from "svelte/reactivity";
  import { Button } from "$lib/components/ui/button";
  import { errorText } from "../lib/rpc";
  import * as Collapsible from "$lib/components/ui/collapsible";
  import { Spinner } from "$lib/components/ui/spinner";
  import { cn } from "$lib/utils";
  import Self from "./FileTreeBranch.svelte";

  let {
    nodes,
    selected = null,
    selectFolders = false,
    onSelect,
    onOpenFolder,
    loadChildren,
    fileAction,
    folderAction,
  }: {
    nodes: FileTreeNode[];
    selected?: string | null;
    selectFolders?: boolean;
    onSelect?: (node: FileTreeNode) => void;
    onOpenFolder?: (node: FileTreeNode) => void;
    loadChildren?: (folder: FileTreeNode) => Promise<FileTreeNode[]>;
    fileAction?: Snippet<[FileTreeNode]>;
    folderAction?: Snippet<[FileTreeNode]>;
  } = $props();

  const openMap = new SvelteMap<string, boolean>();
  const loadedMap = new SvelteMap<string, FileTreeNode[]>();
  const loadingSet = new SvelteSet<string>();
  const leafSet = new SvelteSet<string>();
  const errorMap = new SvelteMap<string, string>();

  function isOpen(node: FileTreeNode): boolean {
    return openMap.get(node.path) ?? Boolean(node.defaultOpen);
  }

  function childrenOf(node: FileTreeNode): FileTreeNode[] {
    return node.children ?? loadedMap.get(node.path) ?? [];
  }

  function isLeaf(node: FileTreeNode): boolean {
    if (node.children !== undefined) return node.children.length === 0;
    return leafSet.has(node.path);
  }

  async function handleToggle(node: FileTreeNode, nextOpen: boolean): Promise<void> {
    if (isLeaf(node)) {
      openMap.set(node.path, false);
      return;
    }
    if (!nextOpen) {
      openMap.set(node.path, false);
      return;
    }
    if (node.children !== undefined || loadedMap.has(node.path) || !loadChildren) {
      openMap.set(node.path, true);
      return;
    }

    loadingSet.add(node.path);
    errorMap.delete(node.path);
    try {
      const items = await loadChildren(node);
      loadedMap.set(node.path, items);
      if (items.length === 0) {
        leafSet.add(node.path);
        openMap.set(node.path, false);
      } else {
        openMap.set(node.path, true);
      }
    } catch (error) {
      errorMap.set(node.path, errorText(error));
      openMap.set(node.path, true);
    } finally {
      loadingSet.delete(node.path);
    }
  }
</script>

<div class="flex min-w-0 flex-col gap-0.5" role="tree">
  {#each nodes as node (node.path)}
    {#if node.type === "folder"}
      {@const open = isOpen(node)}
      {@const children = childrenOf(node)}
      {@const isLoading = loadingSet.has(node.path)}
      {@const leaf = isLeaf(node)}
      {@const loadError = errorMap.get(node.path)}
      <Collapsible.Root {open} onOpenChange={(next) => void handleToggle(node, next)} class="group/folder min-w-0">
        <div class="flex min-w-0 items-center gap-0.5">
          {#if selectFolders}
            {#if leaf}
              <span class="size-6 shrink-0" aria-hidden="true"></span>
            {:else}
              <Collapsible.Trigger>
                {#snippet child({ props })}
                  <Button
                    {...props}
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label="{open ? 'Collapse' : 'Expand'} {node.name}"
                  >
                    {#if isLoading}
                      <Spinner />
                    {:else}
                      <ChevronRightIcon class={cn("transition-transform", open && "rotate-90")} />
                    {/if}
                  </Button>
                {/snippet}
              </Collapsible.Trigger>
            {/if}
            <Button
              type="button"
              variant={selected === node.path ? "secondary" : "ghost"}
              size="sm"
              class="min-w-0 flex-1 shrink justify-start overflow-hidden"
              title={node.name}
              onclick={() => onSelect?.(node)}
              ondblclick={() => onOpenFolder?.(node)}
            >
              {#if open}
                <FolderOpenIcon data-icon="inline-start" />
              {:else}
                <FolderIcon data-icon="inline-start" />
              {/if}
              <span class="min-w-0 flex-1 truncate text-left">{node.name}</span>
            </Button>
          {:else}
            <Collapsible.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  type="button"
                  variant={selected === node.path ? "secondary" : "ghost"}
                  size="sm"
                  class="min-w-0 flex-1 shrink justify-start overflow-hidden"
                  title={node.name}
                >
                  {#if isLoading}
                    <Spinner data-icon="inline-start" />
                  {:else}
                    <ChevronRightIcon
                      data-icon="inline-start"
                      class={cn("transition-transform", open && "rotate-90", leaf && "opacity-0")}
                    />
                  {/if}
                  {#if open}
                    <FolderOpenIcon data-icon="inline-start" />
                  {:else}
                    <FolderIcon data-icon="inline-start" />
                  {/if}
                  <span class="min-w-0 flex-1 truncate text-left">{node.name}</span>
                </Button>
              {/snippet}
            </Collapsible.Trigger>
          {/if}
          {#if folderAction}
            {@render folderAction(node)}
          {/if}
        </div>
        {#if loadError || children.length > 0}
          <Collapsible.Content class="min-w-0">
            <div class="ms-4 flex min-w-0 flex-col border-l pl-2">
              {#if loadError}
                <p class="px-2 py-1 text-xs text-destructive">{loadError}</p>
              {:else}
                <Self
                  nodes={children}
                  {selected}
                  {selectFolders}
                  {onSelect}
                  {onOpenFolder}
                  {loadChildren}
                  {fileAction}
                  {folderAction}
                />
              {/if}
            </div>
          </Collapsible.Content>
        {/if}
      </Collapsible.Root>
    {:else}
      <div class="flex min-w-0 items-center gap-0.5">
        {#if selectFolders}
          <span class="size-6 shrink-0" aria-hidden="true"></span>
        {/if}
        {#if node.href}
          <Button
            href={node.href}
            variant={selected === node.path ? "secondary" : "ghost"}
            size="sm"
            class="min-w-0 flex-1 shrink justify-start overflow-hidden font-mono"
            title={node.name}
          >
            <FileCode2Icon data-icon="inline-start" />
            <span class="min-w-0 flex-1 truncate text-left">{node.name}</span>
          </Button>
        {:else}
          <Button
            type="button"
            variant={selected === node.path ? "secondary" : "ghost"}
            size="sm"
            disabled={node.disabled}
            class="min-w-0 flex-1 shrink justify-start overflow-hidden font-mono"
            title={node.name}
            onclick={() => !node.disabled && onSelect?.(node)}
          >
            <FileTextIcon data-icon="inline-start" />
            <span class="min-w-0 flex-1 truncate text-left">{node.name}</span>
          </Button>
        {/if}
        {#if fileAction}
          {@render fileAction(node)}
        {/if}
      </div>
    {/if}
  {/each}
</div>
