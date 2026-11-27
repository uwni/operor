<script lang="ts">
  import CheckIcon from "@lucide/svelte/icons/check";
  import ChevronsUpDownIcon from "@lucide/svelte/icons/chevrons-up-down";
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import CpuIcon from "@lucide/svelte/icons/cpu";
  import FolderIcon from "@lucide/svelte/icons/folder";
  import PlusIcon from "@lucide/svelte/icons/plus";
  import RefreshCwIcon from "@lucide/svelte/icons/refresh-cw";
  import XIcon from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Command from "$lib/components/ui/command";
  import * as Empty from "$lib/components/ui/empty";
  import * as Field from "$lib/components/ui/field";
  import * as InputGroup from "$lib/components/ui/input-group";
  import * as Popover from "$lib/components/ui/popover";
  import { Separator } from "$lib/components/ui/separator";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import { cn } from "$lib/utils";
  import DirectoryPicker from "../DirectoryPicker.svelte";
  import SerialFields from "./SerialFields.svelte";
  import { rpc } from "../../lib/app.svelte";
  import { getEditor } from "../../lib/recipe/context";
  import { errorText } from "../../lib/rpc";

  const editor = getEditor();
  const recipe = $derived(editor.recipe);

  let dirInput = $state("");
  let resources = $state<string[]>([]);
  let scanning = $state(false);
  let resourcesProblem = $state<string | null>(null);
  let openAdapterFor = $state<string | null>(null);
  let openResourceFor = $state<string | null>(null);

  $effect(() => {
    dirInput = editor.adapterDir;
  });

  async function applyDir(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const target = dirInput.trim();
    if (target === "") return;
    if (await editor.useAdapters(target)) {
      toast.success("Adapter directory updated");
    }
  }

  async function findResources(): Promise<void> {
    scanning = true;
    resourcesProblem = null;
    try {
      resources = (await rpc().call("resources.list", {})).resources.map((found) => found.address);
      if (resources.length === 0) resourcesProblem = "VISA found no instruments.";
      else toast.info(`Found ${resources.length} VISA ${resources.length === 1 ? "instrument" : "instruments"}`);
    } catch (error) {
      resourcesProblem = errorText(error);
    } finally {
      scanning = false;
    }
  }
</script>

<div class="flex flex-col gap-4">
  <form onsubmit={(event) => void applyDir(event)}>
    <Field.FieldGroup class="gap-2">
      <Field.Field>
        <Field.FieldLabel for="sidebar-adapters" class="text-xs">Adapter directory</Field.FieldLabel>
        <InputGroup.Root>
          <InputGroup.Addon>
            <FolderIcon />
          </InputGroup.Addon>
          <InputGroup.Input
            id="sidebar-adapters"
            class="font-mono text-xs"
            placeholder="/path/to/adapters"
            bind:value={dirInput}
          />
          <InputGroup.Addon align="inline-end">
            <DirectoryPicker
              compact
              value={dirInput}
              onselect={(picked) => {
                dirInput = picked;
                void editor.useAdapters(picked).then((ok) => {
                  if (ok) toast.success("Adapter directory updated");
                });
              }}
            />
            <InputGroup.Button type="submit">Use</InputGroup.Button>
          </InputGroup.Addon>
        </InputGroup.Root>
      </Field.Field>
    </Field.FieldGroup>
    {#if editor.adapterProblem}
      <Alert.Root variant="destructive" class="mt-2">
        <CircleAlertIcon />
        <Alert.Description class="text-xs">{editor.adapterProblem}</Alert.Description>
      </Alert.Root>
    {/if}
  </form>

  {#if recipe}
    <Separator />

    <div class="flex flex-col gap-2.5">
      <div class="flex items-center justify-between gap-2">
        <div class="flex items-center gap-1.5">
          <h3 class="text-xs font-semibold tracking-wide text-muted-foreground uppercase">Instruments</h3>
          <Badge variant="secondary" class="font-mono">{recipe.instruments.length}</Badge>
        </div>
        <div class="flex items-center gap-1">
          <Tooltip.Root>
            <Tooltip.Trigger onclick={() => void findResources()} disabled={scanning}>
              {#snippet child({ props })}
                <Button variant="ghost" size="icon-xs" aria-label="Scan VISA instruments" {...props}>
                  {#if scanning}
                    <Spinner />
                  {:else}
                    <RefreshCwIcon />
                  {/if}
                </Button>
              {/snippet}
            </Tooltip.Trigger>
            <Tooltip.Content>Scan VISA instruments</Tooltip.Content>
          </Tooltip.Root>
          <Button variant="outline" size="xs" onclick={() => editor.addInstrument()}>
            <PlusIcon data-icon="inline-start" />
            Add
          </Button>
        </div>
      </div>

      {#if resourcesProblem}
        <p class="text-xs text-muted-foreground">{resourcesProblem}</p>
      {/if}

      {#if recipe.instruments.length === 0}
        <Empty.Root>
          <Empty.Header>
            <Empty.Media variant="icon">
              <CpuIcon />
            </Empty.Media>
            <Empty.Title>No instruments yet</Empty.Title>
            <Empty.Description>Add an instrument to unlock its adapter commands in the library.</Empty.Description>
          </Empty.Header>
          <Empty.Content>
            <Button variant="outline" size="xs" onclick={() => editor.addInstrument()}>
              <PlusIcon data-icon="inline-start" />
              Add instrument
            </Button>
          </Empty.Content>
        </Empty.Root>
      {:else}
        <div class="flex flex-col gap-2">
          {#each recipe.instruments as instrument (instrument.name)}
            {@const currentAdapter = editor.adapters.find((adapter) => adapter.name === instrument.adapter)}
            <div class="flex flex-col gap-2 rounded-lg border bg-background p-2.5">
              <div class="flex items-center justify-between gap-2">
                <code class="truncate font-mono text-xs font-semibold">{instrument.name}</code>
                <Tooltip.Root>
                  <Tooltip.Trigger onclick={() => editor.set(["instruments", instrument.name], null)}>
                    {#snippet child({ props })}
                      <Button
                        variant="ghost"
                        size="icon-xs"
                        aria-label="Remove {instrument.name}"
                        {...props}
                      >
                        <XIcon />
                      </Button>
                    {/snippet}
                  </Tooltip.Trigger>
                  <Tooltip.Content>Remove instrument</Tooltip.Content>
                </Tooltip.Root>
              </div>

              <Popover.Root
                open={openAdapterFor === instrument.name}
                onOpenChange={(open) => (openAdapterFor = open ? instrument.name : null)}
              >
                <Popover.Trigger>
                  {#snippet child({ props })}
                    <Button
                      {...props}
                      variant="outline"
                      size="sm"
                      role="combobox"
                      aria-expanded={openAdapterFor === instrument.name}
                      class="w-full justify-between font-mono text-xs"
                    >
                      <span class="truncate">{currentAdapter ? currentAdapter.name : instrument.adapter || "Select adapter…"}</span>
                      <ChevronsUpDownIcon data-icon="inline-end" class="opacity-50" />
                    </Button>
                  {/snippet}
                </Popover.Trigger>
                <Popover.Content align="start" class="w-72 p-0">
                  <Command.Root>
                    <Command.Input placeholder="Search adapters…" />
                    <Command.List>
                      <Command.Empty>No adapter found.</Command.Empty>
                      <Command.Group>
                        {#each editor.adapters as adapter (adapter.name)}
                          <Command.Item
                            value={`${adapter.name} ${adapter.description ?? ""} ${adapter.manufacturer ?? ""}`}
                            onSelect={() => {
                              editor.set(["instruments", instrument.name, "adapter"], adapter.name);
                              openAdapterFor = null;
                            }}
                          >
                            <CheckIcon class={cn(instrument.adapter === adapter.name ? "opacity-100" : "opacity-0")} />
                            <div class="flex min-w-0 flex-col">
                              <span class="truncate font-mono text-xs">{adapter.name}</span>
                              {#if adapter.description}
                                <span class="truncate text-[11px] text-muted-foreground">{adapter.description}</span>
                              {/if}
                            </div>
                          </Command.Item>
                        {/each}
                      </Command.Group>
                    </Command.List>
                  </Command.Root>
                </Popover.Content>
              </Popover.Root>

              <InputGroup.Root>
                <InputGroup.Input
                  class="font-mono text-xs"
                  value={instrument.resource}
                  placeholder="VISA address"
                  onchange={(event) => editor.set(["instruments", instrument.name, "resource"], event.currentTarget.value.trim())}
                />
                {#if resources.length > 0}
                  <InputGroup.Addon align="inline-end">
                    <Popover.Root
                      open={openResourceFor === instrument.name}
                      onOpenChange={(open) => (openResourceFor = open ? instrument.name : null)}
                    >
                      <Popover.Trigger>
                        {#snippet child({ props })}
                          <InputGroup.Button size="icon-xs" aria-label="Choose VISA resource" {...props}>
                            <ChevronsUpDownIcon />
                          </InputGroup.Button>
                        {/snippet}
                      </Popover.Trigger>
                      <Popover.Content align="end" class="w-72 p-0">
                        <Command.Root>
                          <Command.Input placeholder="Filter VISA addresses…" />
                          <Command.List>
                            <Command.Empty>No VISA resource matches.</Command.Empty>
                            <Command.Group heading="Discovered VISA resources">
                              {#each resources as addr (addr)}
                                <Command.Item
                                  value={addr}
                                  onSelect={() => {
                                    editor.set(["instruments", instrument.name, "resource"], addr);
                                    openResourceFor = null;
                                  }}
                                >
                                  <CheckIcon class={cn(instrument.resource === addr ? "opacity-100" : "opacity-0")} />
                                  <span class="truncate font-mono text-xs">{addr}</span>
                                </Command.Item>
                              {/each}
                            </Command.Group>
                          </Command.List>
                        </Command.Root>
                      </Popover.Content>
                    </Popover.Root>
                  </InputGroup.Addon>
                {/if}
              </InputGroup.Root>

              {#if /^ASRL/i.test(instrument.resource) || instrument.serial !== null}
                <SerialFields instrumentName={instrument.name} serial={instrument.serial} />
              {/if}
            </div>
          {/each}
        </div>
      {/if}
    </div>
  {/if}
</div>
