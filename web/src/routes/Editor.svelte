<!-- Editing a recipe as a flowchart (8.3.5): resizable node library,
     flowchart / YAML CodeBlock view and tabbed inspector, with saving and starting runs. -->
<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import Code2Icon from "@lucide/svelte/icons/code-2";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import FlaskConicalIcon from "@lucide/svelte/icons/flask-conical";
  import PanelLeftIcon from "@lucide/svelte/icons/panel-left";
  import PanelRightIcon from "@lucide/svelte/icons/panel-right";
  import PlayIcon from "@lucide/svelte/icons/play";
  import SaveIcon from "@lucide/svelte/icons/save";
  import WorkflowIcon from "@lucide/svelte/icons/workflow";
  import { SvelteFlowProvider } from "@xyflow/svelte";
  import { onMount } from "svelte";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as CodeBlock from "$lib/components/ui/code-block";
  import { Label } from "$lib/components/ui/label";
  import * as Resizable from "$lib/components/ui/resizable";
  import { Separator } from "$lib/components/ui/separator";
  import { Spinner } from "$lib/components/ui/spinner";
  import { Switch } from "$lib/components/ui/switch";
  import { Toggle } from "$lib/components/ui/toggle";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { useHighlightedCode } from "$lib/hooks/use-highlighted-code.svelte";
  import { cn } from "$lib/utils";
  import Library from "../components/editor/Library.svelte";
  import Sidebar, { type InspectorTab } from "../components/editor/Sidebar.svelte";
  import Canvas from "../components/flow/Canvas.svelte";
  import { rpc } from "../lib/app.svelte";
  import { baseName, dirName } from "../lib/format";
  import { scalarVarsList, setEditor, variablesList } from "../lib/recipe/context";
  import { RecipeEditor } from "../lib/recipe/editor.svelte";
  import { href } from "../lib/route.svelte";

  let { path, adapters }: { path: string; adapters: string | null } = $props();
  // The page is recreated for another recipe (App keys it by path).
  // svelte-ignore state_referenced_locally
  const editor = new RecipeEditor(path);
  setEditor(editor);

  /** Kept for this viewer only, as a convenience. */
  const allLinksKey = "operor-flow-all-links";
  let allLinks = $state(readAllLinks());
  let view = $state<"flow" | "yaml">("flow");
  let showLibrary = $state(true);
  let showInspector = $state(true);
  let inspectorTab = $state<InspectorTab>("setup");

  const yamlLines = useHighlightedCode(
    () => (view === "yaml" ? editor.text : ""),
    () => "yaml",
  );

  const problemCount = $derived(editor.events.filter((event) => event.type === "setup_error" || event.type === "diagnostic").length);
  const status = $derived.by(() => {
    if (editor.checkProblem !== null) return { text: "not checked", tone: "warn" as const };
    if (editor.checking) return { text: "checking…", tone: "checking" as const };
    const plural = problemCount === 1 ? "" : "s";
    if (!editor.valid) return { text: `${problemCount} problem${plural}`, tone: "err" as const };
    return problemCount > 0 ? { text: `${problemCount} warning${plural}`, tone: "warn" as const } : { text: "no problems", tone: "ok" as const };
  });

  const runBlockedReason = $derived.by(() => {
    if (editor.busy) return "Working…";
    if (editor.checking) return "Waiting for recipe check…";
    if (editor.adapterDir === "") return "Set an adapter directory in Setup first";
    if (!editor.valid) return "Fix recipe problems in the Problems tab first";
    return null;
  });

  function readAllLinks(): boolean {
    try {
      return localStorage.getItem(allLinksKey) === "true";
    } catch {
      return false;
    }
  }

  function onAllLinksChange(checked: boolean): void {
    allLinks = checked;
    try {
      localStorage.setItem(allLinksKey, String(checked));
    } catch {
      // Storage may be off; the choice lasts while the page is open.
    }
  }

  function openProblems(): void {
    showInspector = true;
    inspectorTab = "problems";
  }

  async function save(): Promise<void> {
    if (await editor.save()) {
      toast.success(`Saved ${baseName(path)}`);
    }
  }

  onMount(() => {
    let stop = () => {};
    let closed = false;
    void editor.load().then(() => {
      if (!closed) stop = rpc().onOpen(() => void editor.connected(adapters));
    });
    const leave = (event: BeforeUnloadEvent) => {
      if (editor.dirty) event.preventDefault();
    };
    addEventListener("beforeunload", leave);
    return () => {
      closed = true;
      stop();
      removeEventListener("beforeunload", leave);
      editor.dispose();
    };
  });
</script>

<div class="flex h-[calc(100vh-3rem)] flex-col overflow-hidden">
  <div class="flex shrink-0 flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
    <Breadcrumb.Root>
      <Breadcrumb.List>
        <Breadcrumb.Item>
          <Breadcrumb.Link href={href({ name: "recipes", dir: dirName(path) })}>Recipes</Breadcrumb.Link>
        </Breadcrumb.Item>
        <Breadcrumb.Separator />
        <Breadcrumb.Item>
          <Tooltip.Root>
            <Tooltip.Trigger>
              {#snippet child({ props })}
                <Breadcrumb.Page class="max-w-xs truncate font-mono font-semibold" {...props}>
                  {baseName(path)}
                </Breadcrumb.Page>
              {/snippet}
            </Tooltip.Trigger>
            <Tooltip.Content class="max-w-md font-mono text-xs break-all">{path}</Tooltip.Content>
          </Tooltip.Root>
        </Breadcrumb.Item>
      </Breadcrumb.List>
    </Breadcrumb.Root>

    {#if editor.dirty}
      <Badge variant="secondary">edited</Badge>
    {/if}

    <button type="button" class="inline-flex cursor-pointer items-center rounded-full" onclick={openProblems}>
      {#if status.tone === "checking"}
        <Badge variant="secondary">
          <Spinner data-icon="inline-start" />
          {status.text}
        </Badge>
      {:else if status.tone === "err"}
        <Badge variant="destructive">{status.text}</Badge>
      {:else}
        <Badge variant="outline">
          <span class={cn("size-1.5 shrink-0 rounded-full", status.tone === "ok" ? "bg-status-ok" : "bg-status-warn")} aria-hidden="true"></span>
          {status.text}
        </Badge>
      {/if}
    </button>

    <Separator orientation="vertical" class="h-4 data-vertical:self-center" />

    <ToggleGroup.Root
      type="single"
      variant="outline"
      size="sm"
      value={view}
      onValueChange={(next) => {
        if (next === "flow" || next === "yaml") view = next;
      }}
    >
      <ToggleGroup.Item value="flow">
        <WorkflowIcon data-icon="inline-start" />
        Flowchart
      </ToggleGroup.Item>
      <ToggleGroup.Item value="yaml">
        <Code2Icon data-icon="inline-start" />
        YAML
      </ToggleGroup.Item>
    </ToggleGroup.Root>

    {#if view === "flow" && !editor.problem}
      <Separator orientation="vertical" class="h-4 data-vertical:self-center" />
      <Tooltip.Root>
        <Tooltip.Trigger>
          {#snippet child({ props })}
            <div class="flex items-center gap-2" {...props}>
              <Switch id="flow-all-links" size="sm" checked={allLinks} onCheckedChange={onAllLinksChange} />
              <Label for="flow-all-links" class="cursor-pointer text-xs text-muted-foreground">All variable links</Label>
            </div>
          {/snippet}
        </Tooltip.Trigger>
        <Tooltip.Content>Otherwise only variable links of hovered or selected nodes are drawn</Tooltip.Content>
      </Tooltip.Root>
    {/if}

    <div class="ml-auto flex items-center gap-1.5">
      {#if !editor.problem}
        {#if view === "flow"}
          <Tooltip.Root>
            <Tooltip.Trigger>
              {#snippet child({ props })}
                <Toggle variant="outline" size="sm" aria-label="Toggle node library" bind:pressed={showLibrary} {...props}>
                  <PanelLeftIcon />
                </Toggle>
              {/snippet}
            </Tooltip.Trigger>
            <Tooltip.Content>{showLibrary ? "Hide library" : "Show library"}</Tooltip.Content>
          </Tooltip.Root>
        {/if}
        <Tooltip.Root>
          <Tooltip.Trigger>
            {#snippet child({ props })}
              <Toggle variant="outline" size="sm" aria-label="Toggle inspector" bind:pressed={showInspector} {...props}>
                <PanelRightIcon />
              </Toggle>
            {/snippet}
          </Tooltip.Trigger>
          <Tooltip.Content>{showInspector ? "Hide inspector" : "Show inspector"}</Tooltip.Content>
        </Tooltip.Root>
        <Separator orientation="vertical" class="h-4 data-vertical:self-center" />
      {/if}

      <Button variant="outline" size="sm" onclick={() => void save()} disabled={!editor.dirty || editor.busy}>
        <SaveIcon data-icon="inline-start" />
        Save
      </Button>

      <Tooltip.Root disabled={runBlockedReason === null}>
        <Tooltip.Trigger>
          {#snippet child({ props })}
            <span class="inline-flex items-center gap-1.5" {...props}>
              <Button
                variant="outline"
                size="sm"
                onclick={() => void editor.start(true)}
                disabled={runBlockedReason !== null}
              >
                <FlaskConicalIcon data-icon="inline-start" />
                Dry run
              </Button>
              <Button size="sm" onclick={() => void editor.start(false)} disabled={runBlockedReason !== null}>
                <PlayIcon data-icon="inline-start" />
                Run
              </Button>
            </span>
          {/snippet}
        </Tooltip.Trigger>
        {#if runBlockedReason}
          <Tooltip.Content>{runBlockedReason}</Tooltip.Content>
        {/if}
      </Tooltip.Root>
    </div>
  </div>

  {#if editor.actionProblem}
    <div class="shrink-0 border-b px-3 py-2">
      <Alert.Root variant="destructive">
        <CircleAlertIcon />
        <Alert.Title>Action failed</Alert.Title>
        <Alert.Description>{editor.actionProblem}</Alert.Description>
      </Alert.Root>
    </div>
  {/if}

  {#if editor.problem}
    <div class="mx-auto w-full max-w-3xl p-6">
      <Card.Root>
        <Card.Header>
          <Card.Title>This recipe cannot be edited here</Card.Title>
          <Card.Description class="font-mono text-xs break-all">{path}</Card.Description>
        </Card.Header>
        <Card.Content>
          <Alert.Root variant="destructive">
            <CircleAlertIcon />
            <Alert.Title>Parse or load error</Alert.Title>
            <Alert.Description class="font-mono text-xs whitespace-pre-wrap">{editor.problem}</Alert.Description>
          </Alert.Root>
        </Card.Content>
      </Card.Root>
    </div>
  {:else if view === "yaml"}
    <Resizable.PaneGroup direction="horizontal" class="min-h-0 flex-1">
      <Resizable.Pane order={1} defaultSize={showInspector ? 72 : 100} minSize={35}>
        <div class="flex h-full min-h-0 flex-col bg-background p-3">
          <CodeBlock.Root size="sm" class="min-h-0 flex-1">
            <CodeBlock.Header class="border-b pb-2">
              <CodeBlock.Title class="font-mono">
                <FileCode2Icon />
                {baseName(path)}
              </CodeBlock.Title>
              <span class="text-xs text-muted-foreground">Live YAML</span>
              <CodeBlock.Actions>
                <CodeBlock.CopyButton value={editor.text} onclick={() => toast.success("YAML copied to clipboard")} />
              </CodeBlock.Actions>
            </CodeBlock.Header>
            <CodeBlock.Content lineNumbers class="min-h-0 flex-1">
              {#each yamlLines.current as line, index (index)}
                <CodeBlock.Line code={line} />
              {/each}
            </CodeBlock.Content>
          </CodeBlock.Root>
        </div>
      </Resizable.Pane>
      {#if showInspector}
        <Resizable.Handle withHandle />
        <Resizable.Pane order={2} defaultSize={28} minSize={18} maxSize={45}>
          <Sidebar bind:tab={inspectorTab} />
        </Resizable.Pane>
      {/if}
    </Resizable.PaneGroup>
  {:else}
    <Resizable.PaneGroup direction="horizontal" class="min-h-0 flex-1">
      {#if showLibrary}
        <Resizable.Pane order={1} defaultSize={18} minSize={13} maxSize={30}>
          <Library />
        </Resizable.Pane>
        <Resizable.Handle withHandle />
      {/if}
      <Resizable.Pane order={2} defaultSize={100 - (showLibrary ? 18 : 0) - (showInspector ? 24 : 0)} minSize={35}>
        <SvelteFlowProvider>
          <Canvas {allLinks} />
        </SvelteFlowProvider>
      </Resizable.Pane>
      {#if showInspector}
        <Resizable.Handle withHandle />
        <Resizable.Pane order={3} defaultSize={24} minSize={18} maxSize={42}>
          <Sidebar bind:tab={inspectorTab} />
        </Resizable.Pane>
      {/if}
    </Resizable.PaneGroup>
  {/if}

  <datalist id={variablesList}>
    {#each editor.variables as name (name)}<option value={name}></option>{/each}
  </datalist>
  <datalist id={scalarVarsList}>
    {#each editor.scalarVars as entry (entry.name)}<option value={entry.name}></option>{/each}
  </datalist>
</div>
