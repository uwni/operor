<!-- Choosing an instrument for a panel: an adapter from a directory that
     operord describes, and an address, from those VISA finds or typed. -->
<script lang="ts">
  import CheckIcon from "@lucide/svelte/icons/check";
  import ChevronsUpDownIcon from "@lucide/svelte/icons/chevrons-up-down";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CpuIcon from "@lucide/svelte/icons/cpu";
  import FolderIcon from "@lucide/svelte/icons/folder";
  import RefreshCwIcon from "@lucide/svelte/icons/refresh-cw";
  import SlidersHorizontalIcon from "@lucide/svelte/icons/sliders-horizontal";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Command from "$lib/components/ui/command";
  import * as Empty from "$lib/components/ui/empty";
  import * as Field from "$lib/components/ui/field";
  import { Input } from "$lib/components/ui/input";
  import * as InputGroup from "$lib/components/ui/input-group";
  import * as Popover from "$lib/components/ui/popover";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Table from "$lib/components/ui/table";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import DirectoryPicker from "../components/DirectoryPicker.svelte";
  import { app, info, rpc } from "../lib/app.svelte";
  import { joinPath } from "../lib/format";
  import type { AdapterInfo, Resource } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  let { adapters }: { adapters: string | null } = $props();

  /** The adapter directory used last for a panel. */
  const storageKey = "operor-panel-adapters";
  const dir = $derived(adapters ?? remembered() ?? app.info?.adapter_dir ?? (app.info ? joinPath(app.info.cwd, "adapters") : ""));
  let dirInput = $state("");
  let described = $state.raw<AdapterInfo[] | null>(null);
  let describeProblem = $state<string | null>(null);
  let chosen = $state("");
  let adapterMenuOpen = $state(false);
  let resources = $state.raw<Resource[] | null>(null);
  let resourcesProblem = $state<string | null>(null);
  let finding = $state(false);
  let resource = $state("");

  const selectedAdapter = $derived(described?.find((found) => found.name === chosen) ?? null);

  function remembered(): string | null {
    try {
      return localStorage.getItem(storageKey);
    } catch {
      return null;
    }
  }

  $effect(() => {
    dirInput = dir;
  });

  $effect(() => {
    const target = dir;
    if (target === "") return;
    return rpc().onOpen(() => void describe(target));
  });

  $effect(() => rpc().onOpen(() => void find()));

  async function describe(target: string): Promise<void> {
    described = null;
    describeProblem = null;
    try {
      const result = await rpc().call("adapters.describe", { adapter_dir: target });
      if (target !== dir) return;
      described = result.adapters;
      if (!described.some((found) => found.name === chosen)) chosen = described[0]?.name ?? "";
      if (described.length === 0) describeProblem = `There are no adapters ${info().daemon_exe_name} can use in this directory.`;
    } catch (error) {
      if (target === dir) describeProblem = errorText(error);
    }
  }

  async function find(): Promise<void> {
    finding = true;
    resourcesProblem = null;
    try {
      resources = (await rpc().call("resources.list", {})).resources;
      if (resource === "" && resources[0]) resource = resources[0].address;
    } catch (error) {
      resourcesProblem = errorText(error);
    } finally {
      finding = false;
    }
  }

  function useDir(event: SubmitEvent): void {
    event.preventDefault();
    const target = dirInput.trim();
    if (target !== "") location.hash = href({ name: "instruments", adapters: target });
  }

  function openPanel(targetResource: string): void {
    const trimmed = targetResource.trim();
    if (chosen === "" || trimmed === "") return;
    try {
      localStorage.setItem(storageKey, dir);
    } catch {
      // Storage may be off; the address keeps the directory.
    }
    location.hash = href({ name: "panel", adapters: dir, adapter: chosen, resource: trimmed });
  }

  function open(event: SubmitEvent): void {
    event.preventDefault();
    openPanel(resource);
  }
</script>

<div class="flex flex-col gap-4">
  <p class="text-sm text-muted-foreground">
    A panel controls one instrument through its adapter. While the panel is open, runs cannot use that instrument.
  </p>

  <div class="grid grid-cols-1 items-start gap-5 lg:grid-cols-5">
    <Card.Root class="lg:col-span-3">
      <Card.Header>
        <Card.Title>Connect panel</Card.Title>
        <Card.Description>Choose an adapter directory, pick an instrument adapter, and set the VISA address.</Card.Description>
      </Card.Header>
      <Card.Content class="flex flex-col gap-5">
        <form onsubmit={useDir}>
          <Field.FieldGroup>
            <Field.Field>
              <Field.FieldLabel for="adapter-dir">Adapter directory</Field.FieldLabel>
              <InputGroup.Root>
                <InputGroup.Addon>
                  <FolderIcon />
                </InputGroup.Addon>
                <InputGroup.Input id="adapter-dir" class="font-mono text-xs" bind:value={dirInput} placeholder="/path/to/adapters" />
                <InputGroup.Addon align="inline-end">
                  <DirectoryPicker
                    value={dirInput}
                    onselect={(picked) => {
                      dirInput = picked;
                      location.hash = href({ name: "instruments", adapters: picked });
                    }}
                  />
                  <InputGroup.Button type="submit" variant="secondary">Use</InputGroup.Button>
                </InputGroup.Addon>
              </InputGroup.Root>
            </Field.Field>
          </Field.FieldGroup>
        </form>

        <form id="open-panel-form" class="flex flex-col gap-5" onsubmit={open}>
          <Field.FieldGroup>
            <Field.Field>
              <Field.FieldLabel>Adapter</Field.FieldLabel>
              {#if describeProblem}
                <Alert.Root variant="destructive">
                  <CircleAlertIcon />
                  <Alert.Title>Adapters unavailable</Alert.Title>
                  <Alert.Description>{describeProblem}</Alert.Description>
                </Alert.Root>
              {:else if described === null}
                <div class="flex flex-col gap-2">
                  <Skeleton class="h-8 w-full" />
                  <Skeleton class="h-4 w-48" />
                </div>
              {:else}
                <Popover.Root bind:open={adapterMenuOpen}>
                  <Popover.Trigger>
                    {#snippet child({ props })}
                      <Button
                        {...props}
                        variant="outline"
                        role="combobox"
                        aria-expanded={adapterMenuOpen}
                        class="w-full justify-between font-mono text-xs"
                      >
                        {#if selectedAdapter}
                          <span class="truncate">
                            {selectedAdapter.name}{selectedAdapter.description ? ` — ${selectedAdapter.description}` : ""}
                          </span>
                        {:else}
                          <span class="text-muted-foreground">Select an adapter…</span>
                        {/if}
                        <ChevronsUpDownIcon data-icon="inline-end" class="opacity-50" />
                      </Button>
                    {/snippet}
                  </Popover.Trigger>
                  <Popover.Content align="start" class="w-(--bits-popover-anchor-width) p-0">
                    <Command.Root>
                      <Command.Input placeholder="Search by adapter, model, or manufacturer…" />
                      <Command.List>
                        <Command.Empty>No matching adapter found.</Command.Empty>
                        <Command.Group heading="{described.length} adapters">
                          {#each described as found (found.name)}
                            <Command.Item
                              value={`${found.name} ${found.description ?? ""} ${found.manufacturer ?? ""} ${found.models.join(" ")}`}
                              onSelect={() => {
                                chosen = found.name;
                                adapterMenuOpen = false;
                              }}
                            >
                              <CheckIcon class={cn(chosen === found.name ? "opacity-100" : "opacity-0")} />
                              <div class="flex min-w-0 flex-1 flex-col gap-0.5">
                                <div class="flex items-center justify-between gap-2">
                                  <span class="truncate font-mono text-xs font-medium">{found.name}</span>
                                  <Badge variant="outline" class="shrink-0 px-1.5 text-muted-foreground tabular-nums">
                                    {found.commands.length} cmd{found.commands.length === 1 ? "" : "s"}
                                  </Badge>
                                </div>
                                {#if found.description}
                                  <span class="truncate text-xs text-muted-foreground">{found.description}</span>
                                {/if}
                              </div>
                            </Command.Item>
                          {/each}
                        </Command.Group>
                      </Command.List>
                    </Command.Root>
                  </Popover.Content>
                </Popover.Root>

                {#if selectedAdapter}
                  {@const meta = [selectedAdapter.manufacturer, ...selectedAdapter.models].filter(Boolean).join(" · ")}
                  <div class="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                    {#if meta}
                      <span>{meta}</span>
                    {/if}
                    <Badge variant="outline" class="px-1.5 text-muted-foreground tabular-nums">{selectedAdapter.commands.length} commands</Badge>
                  </div>
                {/if}
              {/if}
            </Field.Field>

            <Field.Field>
              <Field.FieldLabel for="visa-address">VISA address</Field.FieldLabel>
              <Input
                id="visa-address"
                class="font-mono text-xs"
                placeholder="TCPIP0::192.168.0.10::INSTR"
                bind:value={resource}
              />
              <Field.FieldDescription>Type any VISA resource string or pick a discovered instrument on the right.</Field.FieldDescription>
            </Field.Field>
          </Field.FieldGroup>
        </form>
      </Card.Content>
      <Card.Footer class="justify-end">
        <Button type="submit" form="open-panel-form" disabled={chosen === "" || resource.trim() === ""}>
          <SlidersHorizontalIcon data-icon="inline-start" />
          Open panel
        </Button>
      </Card.Footer>
    </Card.Root>

    <Card.Root class="lg:col-span-2">
      <Card.Header>
        <Card.Title>Discovered VISA resources</Card.Title>
        <Card.Description>Click an instrument to select it or launch its panel directly.</Card.Description>
        <Card.Action>
          <Button type="button" variant="outline" size="xs" disabled={finding} onclick={() => void find()}>
            {#if finding}
              <Spinner data-icon="inline-start" />
              Scanning…
            {:else}
              <RefreshCwIcon data-icon="inline-start" />
              Refresh
            {/if}
          </Button>
        </Card.Action>
      </Card.Header>
      <Card.Content>
        {#if resourcesProblem}
          <Alert.Root variant="destructive">
            <CircleAlertIcon />
            <Alert.Title>VISA scan failed</Alert.Title>
            <Alert.Description>{resourcesProblem}</Alert.Description>
          </Alert.Root>
        {:else if resources === null}
          <div class="flex flex-col gap-2.5">
            {#each [1, 2, 3] as row (row)}
              <div class="flex items-center justify-between gap-3">
                <Skeleton class="h-4 flex-1" />
                <Skeleton class="h-6 w-16" />
              </div>
            {/each}
          </div>
        {:else if resources.length === 0}
          <Empty.Root>
            <Empty.Header>
              <Empty.Media variant="icon">
                <CpuIcon />
              </Empty.Media>
              <Empty.Title>No VISA instruments found</Empty.Title>
              <Empty.Description>Type the VISA resource address manually on the left.</Empty.Description>
            </Empty.Header>
          </Empty.Root>
        {:else}
          <div class="overflow-hidden rounded-lg border">
            <Table.Root>
              <Table.Header class="sticky top-0 z-10 bg-muted">
                <Table.Row>
                  <Table.Head>Resource</Table.Head>
                  <Table.Head class="text-right">Panel</Table.Head>
                </Table.Row>
              </Table.Header>
              <Table.Body>
                {#each resources as found (found.address)}
                  {@const selected = resource === found.address}
                  <Table.Row
                    data-state={selected ? "selected" : undefined}
                    class="cursor-pointer"
                    onclick={() => (resource = found.address)}
                  >
                    <Table.Cell class="max-w-0">
                      <Tooltip.Root>
                        <Tooltip.Trigger>
                          {#snippet child({ props })}
                            <div class="flex items-center gap-2" {...props}>
                              <CheckIcon class={cn("size-3.5 shrink-0 text-primary", selected ? "opacity-100" : "opacity-0")} />
                              <span class="truncate font-mono">{found.address}</span>
                              {#if found.owner}
                                <Badge variant="outline" class="shrink-0 px-1.5 text-muted-foreground">In use by {found.owner}</Badge>
                              {/if}
                            </div>
                          {/snippet}
                        </Tooltip.Trigger>
                        <Tooltip.Content class="font-mono text-xs">{found.address}</Tooltip.Content>
                      </Tooltip.Root>
                    </Table.Cell>
                    <Table.Cell class="text-right">
                      <Button
                        type="button"
                        variant="outline"
                        disabled={chosen === ""}
                        onclick={(event: MouseEvent) => {
                          event.stopPropagation();
                          openPanel(found.address);
                        }}
                      >
                        Open
                      </Button>
                    </Table.Cell>
                  </Table.Row>
                {/each}
              </Table.Body>
            </Table.Root>
          </div>
        {/if}
      </Card.Content>
    </Card.Root>
  </div>
</div>
