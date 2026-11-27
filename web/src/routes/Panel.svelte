<!-- An instrument's panel (docs/daemon/web-ui-pages.md, 8.3.6): its
     controls, readings and raw commands, laid out as the panel file next to
     the adapter says. While the panel is open it holds the instrument. -->
<script lang="ts">
  import ArrowLeftIcon from "@lucide/svelte/icons/arrow-left";
  import ArrowRightIcon from "@lucide/svelte/icons/arrow-right";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import InfoIcon from "@lucide/svelte/icons/info";
  import LayoutGridIcon from "@lucide/svelte/icons/layout-grid";
  import PlugIcon from "@lucide/svelte/icons/plug";
  import RefreshCwIcon from "@lucide/svelte/icons/refresh-cw";
  import SaveIcon from "@lucide/svelte/icons/save";
  import Trash2Icon from "@lucide/svelte/icons/trash-2";
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import UnplugIcon from "@lucide/svelte/icons/unplug";
  import { mergeProps } from "bits-ui";
  import { onMount } from "svelte";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Button } from "$lib/components/ui/button";
  import * as ButtonGroup from "$lib/components/ui/button-group";
  import * as Card from "$lib/components/ui/card";
  import { Separator } from "$lib/components/ui/separator";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import StatusBadge, { type StatusTone } from "../components/StatusBadge.svelte";
  import AddWidgetSheet from "../components/panel/AddWidgetSheet.svelte";
  import ControlView from "../components/panel/ControlView.svelte";
  import RawConsole from "../components/panel/RawConsole.svelte";
  import ReadingView from "../components/panel/ReadingView.svelte";
  import WidgetSettings from "../components/panel/WidgetSettings.svelte";
  import { InstrumentPanel } from "../lib/panel/panel.svelte";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  let { adapters, adapter, resource }: { adapters: string; adapter: string; resource: string } = $props();

  // The page is recreated for another instrument (App keys it by its route).
  // svelte-ignore state_referenced_locally
  const panel = new InstrumentPanel(adapters, adapter, resource);
  let dragging = $state<number | null>(null);
  let saveProblem = $state<string | null>(null);

  onMount(() => {
    panel.start();
    const warn = (event: BeforeUnloadEvent) => {
      if (panel.dirty) event.preventDefault();
    };
    addEventListener("beforeunload", warn);
    return () => {
      removeEventListener("beforeunload", warn);
      panel.stop();
    };
  });

  const status = $derived.by((): { text: string; tone: StatusTone } => {
    if (panel.connection.status !== "open") return { text: "Not connected", tone: "muted" };
    switch (panel.sessionState) {
      case "open":
        return { text: "In use by this panel", tone: "ok" };
      case "opening":
        return { text: "Opening…", tone: "loading" };
      case "released":
        return { text: "Released", tone: "muted" };
      case "closed":
        return { text: "Not in use", tone: "muted" };
    }
  });

  async function save(): Promise<void> {
    saveProblem = null;
    try {
      await panel.save();
      toast.success("Panel layout saved");
    } catch (error) {
      saveProblem = errorText(error);
    }
  }

  function drop(target: number): void {
    if (dragging === null || dragging === target) return;
    panel.move(dragging, panel.placed.findIndex((entry) => entry.id === target));
    dragging = null;
  }
</script>

<section class="flex flex-col gap-4">
  <div class="flex flex-wrap items-center justify-between gap-2">
    <Breadcrumb.Root>
      <Breadcrumb.List>
        <Breadcrumb.Item>
          <Breadcrumb.Link href={href({ name: "instruments", adapters })}>Instruments</Breadcrumb.Link>
        </Breadcrumb.Item>
        <Breadcrumb.Separator />
        <Breadcrumb.Item>
          <Breadcrumb.Page class="font-mono font-semibold">{adapter}</Breadcrumb.Page>
        </Breadcrumb.Item>
      </Breadcrumb.List>
    </Breadcrumb.Root>
    <Badge variant="outline" class="px-1.5 font-mono text-muted-foreground">{resource}</Badge>
  </div>

  <Card.Root>
    <Card.Content class="flex flex-wrap items-center gap-3">
      <div class="flex min-w-0 flex-col gap-0.5">
        <h1 class="truncate text-base font-semibold tracking-tight">{panel.adapter?.description ?? adapter}</h1>
      </div>

      <Separator orientation="vertical" class="hidden h-5 data-vertical:self-center sm:block" />

      <div class="flex items-center gap-2">
        <StatusBadge tone={status.tone} label={status.text} />
        {#if panel.sessionState === "open"}
          <Tooltip.Root>
            <Tooltip.Trigger>
              {#snippet child({ props })}
                {@const buttonProps = mergeProps(props, { onclick: () => void panel.release() })}
                <Button variant="outline" size="xs" {...buttonProps}>
                  <UnplugIcon data-icon="inline-start" />
                  Release
                </Button>
              {/snippet}
            </Tooltip.Trigger>
            <Tooltip.Content>Close this session so recipe runs can use the instrument</Tooltip.Content>
          </Tooltip.Root>
        {:else if panel.sessionState !== "opening" && panel.connection.status === "open" && panel.adapter}
          <Button variant="outline" size="xs" onclick={() => void panel.use()}>
            <PlugIcon data-icon="inline-start" />
            Use
          </Button>
        {/if}
      </div>

      <div class="ml-auto flex flex-wrap items-center gap-2">
        {#if panel.waiting > 1}
          <Badge variant="outline" class="px-1.5 text-muted-foreground tabular-nums">{panel.waiting} waiting</Badge>
        {/if}
        <Button variant="outline" size="sm" disabled={panel.sessionState !== "open"} onclick={() => panel.readAll()}>
          <RefreshCwIcon data-icon="inline-start" />
          Read all
        </Button>
        <Button
          variant={panel.editing ? "secondary" : "outline"}
          size="sm"
          aria-pressed={panel.editing}
          onclick={() => (panel.editing = !panel.editing)}
        >
          <LayoutGridIcon data-icon="inline-start" />
          {panel.editing ? "Done" : "Edit layout"}
        </Button>
        {#if panel.editing && panel.adapter}
          <AddWidgetSheet {panel} />
        {/if}
        {#if panel.dirty || (panel.editing && !panel.hasFile)}
          <Button size="sm" onclick={() => void save()}>
            <SaveIcon data-icon="inline-start" />
            Save layout
          </Button>
        {/if}
      </div>
    </Card.Content>
  </Card.Root>

  {#if panel.problem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Adapter error</Alert.Title>
      <Alert.Description>{panel.problem}</Alert.Description>
    </Alert.Root>
  {/if}
  {#if panel.sessionProblem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Instrument unavailable</Alert.Title>
      <Alert.Description>{panel.sessionProblem}</Alert.Description>
    </Alert.Root>
  {/if}
  {#if panel.layoutProblem}
    <Alert.Root>
      <TriangleAlertIcon />
      <Alert.Title>Layout fallback</Alert.Title>
      <Alert.Description>{panel.layoutProblem}</Alert.Description>
    </Alert.Root>
  {/if}
  {#if saveProblem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Layout not saved</Alert.Title>
      <Alert.Description>The layout could not be saved: {saveProblem}</Alert.Description>
    </Alert.Root>
  {/if}
  {#if panel.editing}
    <Alert.Root>
      <InfoIcon />
      <Alert.Title>Editing panel layout</Alert.Title>
      <Alert.Description>
        {panel.hasFile ? "Layout is saved in" : "No panel file yet; saving writes"}
        <code class="font-mono text-xs">{panel.layoutPath}</code> for all instruments with this adapter. Drag cards to reorder or click Settings to customize.
      </Alert.Description>
    </Alert.Root>
  {/if}

  <div class="grid grid-cols-[repeat(auto-fill,minmax(260px,1fr))] items-start gap-3">
    {#each panel.placed as entry, index (entry.id)}
      {@const widget = entry.widget}
      {@const command = widget.kind === "raw" ? null : panel.command(widget.command)}
      {@const wide = widget.kind === "raw" || (widget.kind === "reading" && (widget.style === "gauge" || widget.style === "trend"))}
      <Card.Root
        class={cn("min-w-0", wide && "sm:col-span-2", dragging === entry.id && "opacity-40", panel.editing && "cursor-grab")}
        draggable={panel.editing}
        ondragstart={(event) => {
          dragging = entry.id;
          event.dataTransfer?.setData("text/plain", String(entry.id));
        }}
        ondragend={() => (dragging = null)}
        ondragover={(event) => {
          if (dragging !== null) event.preventDefault();
        }}
        ondrop={(event) => {
          event.preventDefault();
          drop(entry.id);
        }}
      >
        {#if widget.kind === "control"}
          <ControlView {panel} id={entry.id} control={widget} />
        {:else if widget.kind === "reading"}
          <ReadingView {panel} id={entry.id} reading={widget} />
        {:else}
          <RawConsole {panel} />
        {/if}

        {#if panel.editing}
          <Card.Footer class="gap-2">
            <ButtonGroup.Root>
              <Tooltip.Root>
                <Tooltip.Trigger>
                  {#snippet child({ props })}
                    {@const buttonProps = mergeProps(props, { onclick: () => panel.move(entry.id, index - 1) })}
                    <Button
                      variant="outline"
                      size="icon-xs"
                      aria-label="Move earlier"
                      {...buttonProps}
                      disabled={index === 0}
                    >
                      <ArrowLeftIcon />
                    </Button>
                  {/snippet}
                </Tooltip.Trigger>
                <Tooltip.Content>Move earlier</Tooltip.Content>
              </Tooltip.Root>
              <Tooltip.Root>
                <Tooltip.Trigger>
                  {#snippet child({ props })}
                    {@const buttonProps = mergeProps(props, { onclick: () => panel.move(entry.id, index + 1) })}
                    <Button
                      variant="outline"
                      size="icon-xs"
                      aria-label="Move later"
                      {...buttonProps}
                      disabled={index === panel.placed.length - 1}
                    >
                      <ArrowRightIcon />
                    </Button>
                  {/snippet}
                </Tooltip.Trigger>
                <Tooltip.Content>Move later</Tooltip.Content>
              </Tooltip.Root>
            </ButtonGroup.Root>
            {#if widget.kind !== "raw" && command}
              <WidgetSettings {widget} {command} />
            {/if}
            <Button variant="destructive" size="xs" class="ml-auto" onclick={() => panel.remove(entry.id)}>
              <Trash2Icon data-icon="inline-start" />
              Remove
            </Button>
          </Card.Footer>
        {/if}
      </Card.Root>
    {/each}
  </div>
</section>
