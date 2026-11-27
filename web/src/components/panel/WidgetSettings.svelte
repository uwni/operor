<!-- The settings of a widget while the layout is edited, presented in a
     side Sheet so multi-field gauge, alarm, polling and argument settings
     never feel cramped or collide with nested pickers. -->
<script lang="ts">
  import SlidersHorizontalIcon from "@lucide/svelte/icons/sliders-horizontal";
  import { Button } from "$lib/components/ui/button";
  import * as Field from "$lib/components/ui/field";
  import { Input } from "$lib/components/ui/input";
  import { ScrollArea } from "$lib/components/ui/scroll-area";
  import * as Select from "$lib/components/ui/select";
  import { Separator } from "$lib/components/ui/separator";
  import * as Sheet from "$lib/components/ui/sheet";
  import { Switch } from "$lib/components/ui/switch";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import { defaultInput, defaultInterval, inputsFor, shownType, stylesFor, type Control, type InputStyle, type Reading, type ReadingStyle } from "../../lib/panel/layout";
  import type { ArgInfo, CommandInfo } from "../../lib/protocol.gen";
  import ArgField from "./ArgField.svelte";

  let { widget, command }: { widget: Control | Reading; command: CommandInfo } = $props();

  const allPartsSentinel = "__all__";

  /** The parts a reading can show, for a `read` that has parts. */
  const parts = $derived.by((): string[] | null => {
    const read = command.read;
    if (read === null || "scalar" in read) return null;
    if ("list" in read) return read.list.map((_, index) => String(index));
    if ("object" in read) return read.object.map((field) => field.name);
    return [];
  });

  function numberOrNull(text: string): number | null {
    const number = Number(text);
    return text.trim() !== "" && Number.isFinite(number) ? number : null;
  }

  function setInput(control: Control, arg: ArgInfo, style: InputStyle): void {
    control.inputs[arg.name] = style;
    if (style === "slider" && !control.ranges[arg.name]) control.ranges[arg.name] = { min: 0, max: 10, step: arg.type === "int" ? 1 : 0.1 };
  }
</script>

<Sheet.Root>
  <Sheet.Trigger>
    {#snippet child({ props })}
      <Button variant="outline" size="xs" {...props}>
        <SlidersHorizontalIcon data-icon="inline-start" />
        Settings
      </Button>
    {/snippet}
  </Sheet.Trigger>
  <Sheet.Content side="right" class="flex flex-col data-[side=right]:sm:max-w-md">
    <Sheet.Header>
      <Sheet.Title>Widget settings</Sheet.Title>
      <Sheet.Description class="font-mono text-xs">
        {widget.command}{command.description ? ` — ${command.description}` : ""}
      </Sheet.Description>
    </Sheet.Header>

    <ScrollArea class="min-h-0 flex-1 px-4">
      <div class="flex flex-col gap-5 pb-6">
        <Field.FieldGroup class="gap-3">
          <Field.Field>
            <Field.FieldLabel class="text-xs">Display label</Field.FieldLabel>
            <Input class="h-8 text-xs" placeholder={widget.command} bind:value={widget.label} />
          </Field.Field>
        </Field.FieldGroup>

        {#if widget.kind === "reading"}
          {@const reading = widget}
          {@const type = shownType(command, reading.part)}
          {@const styles = stylesFor(type)}

          <Separator />

          <Field.FieldSet>
            <Field.FieldLegend variant="label" class="text-xs text-muted-foreground uppercase">Presentation</Field.FieldLegend>
            <Field.FieldGroup class="gap-3">
              {#if parts !== null}
                <Field.Field>
                  <Field.FieldLabel class="text-xs">Shows</Field.FieldLabel>
                  {#if parts.length > 0}
                    <Select.Root
                      type="single"
                      value={reading.part ?? allPartsSentinel}
                      onValueChange={(value) => (reading.part = value === allPartsSentinel ? null : value)}
                    >
                      <Select.Trigger size="sm" class="w-full font-mono text-xs">
                        {reading.part ?? "all parts"}
                      </Select.Trigger>
                      <Select.Content>
                        <Select.Group>
                          <Select.Item value={allPartsSentinel} label="all parts" />
                          {#each parts as part (part)}
                            <Select.Item value={part} label={part} />
                          {/each}
                        </Select.Group>
                      </Select.Content>
                    </Select.Root>
                  {:else}
                    <Input
                      class="h-8 font-mono text-xs"
                      inputmode="numeric"
                      placeholder="all items"
                      value={reading.part ?? ""}
                      onchange={(event) => (reading.part = event.currentTarget.value.trim() === "" ? null : event.currentTarget.value.trim())}
                    />
                  {/if}
                </Field.Field>
              {/if}

              <Field.Field>
                <Field.FieldTitle class="text-xs">Display style</Field.FieldTitle>
                <ToggleGroup.Root
                  type="single"
                  variant="outline"
                  size="sm"
                  spacing={1}
                  class="flex-wrap"
                  value={reading.style}
                  onValueChange={(value) => {
                    if (value) reading.style = value as ReadingStyle;
                  }}
                >
                  {#each styles as style (style)}
                    <ToggleGroup.Item value={style} class="font-mono text-xs">{style}</ToggleGroup.Item>
                  {/each}
                </ToggleGroup.Root>
              </Field.Field>

              {#if type === "float" || type === "int"}
                <div class="grid grid-cols-2 gap-2.5">
                  <Field.Field>
                    <Field.FieldLabel class="text-xs">Unit</Field.FieldLabel>
                    <Input class="h-8 font-mono text-xs" placeholder="V" bind:value={reading.unit} />
                  </Field.Field>
                  <Field.Field>
                    <Field.FieldLabel class="text-xs">Decimals</Field.FieldLabel>
                    <Input
                      class="h-8 font-mono text-xs"
                      inputmode="numeric"
                      placeholder="as read"
                      value={reading.digits ?? ""}
                      onchange={(event) => (reading.digits = numberOrNull(event.currentTarget.value))}
                    />
                  </Field.Field>
                </div>
              {/if}
            </Field.FieldGroup>
          </Field.FieldSet>

          {#if type === "float" || type === "int"}
            <Separator />

            <Field.FieldSet>
              <Field.FieldLegend variant="label" class="text-xs text-muted-foreground uppercase">Scale &amp; Alarms</Field.FieldLegend>
              <Field.FieldGroup class="gap-3">
                <div class="grid grid-cols-2 gap-2.5">
                  <Field.Field>
                    <Field.FieldLabel class="text-xs">Scale min</Field.FieldLabel>
                    <Input
                      class="h-8 font-mono text-xs"
                      inputmode="decimal"
                      placeholder="auto"
                      value={reading.min ?? ""}
                      onchange={(event) => (reading.min = numberOrNull(event.currentTarget.value))}
                    />
                  </Field.Field>
                  <Field.Field>
                    <Field.FieldLabel class="text-xs">Scale max</Field.FieldLabel>
                    <Input
                      class="h-8 font-mono text-xs"
                      inputmode="decimal"
                      placeholder="auto"
                      value={reading.max ?? ""}
                      onchange={(event) => (reading.max = numberOrNull(event.currentTarget.value))}
                    />
                  </Field.Field>
                </div>
                <div class="grid grid-cols-2 gap-2.5">
                  <Field.Field>
                    <Field.FieldLabel class="text-xs">Alarm below</Field.FieldLabel>
                    <Input
                      class="h-8 font-mono text-xs"
                      inputmode="decimal"
                      placeholder="none"
                      value={reading.low ?? ""}
                      onchange={(event) => (reading.low = numberOrNull(event.currentTarget.value))}
                    />
                  </Field.Field>
                  <Field.Field>
                    <Field.FieldLabel class="text-xs">Alarm above</Field.FieldLabel>
                    <Input
                      class="h-8 font-mono text-xs"
                      inputmode="decimal"
                      placeholder="none"
                      value={reading.high ?? ""}
                      onchange={(event) => (reading.high = numberOrNull(event.currentTarget.value))}
                    />
                  </Field.Field>
                </div>
              </Field.FieldGroup>
            </Field.FieldSet>
          {/if}

          <Separator />

          <Field.FieldSet>
            <Field.FieldLegend variant="label" class="text-xs text-muted-foreground uppercase">Polling</Field.FieldLegend>
            <Field.FieldGroup class="gap-2.5">
              <Field.Field orientation="horizontal">
                <Switch
                  size="sm"
                  checked={reading.interval > 0}
                  onCheckedChange={(checked) => (reading.interval = checked ? defaultInterval : 0)}
                />
                <Field.FieldLabel class="text-xs font-normal">Read automatically on a timer</Field.FieldLabel>
              </Field.Field>
              {#if reading.interval > 0}
                <Field.Field orientation="horizontal">
                  <Field.FieldLabel class="shrink-0 text-xs text-muted-foreground">Interval (s)</Field.FieldLabel>
                  <Input
                    class="h-8 font-mono text-xs"
                    inputmode="decimal"
                    value={reading.interval / 1000}
                    onchange={(event) => (reading.interval = Math.max(100, Math.round((numberOrNull(event.currentTarget.value) ?? 1) * 1000)))}
                  />
                </Field.Field>
              {/if}
            </Field.FieldGroup>
          </Field.FieldSet>

          {#if command.args.length > 0}
            <Separator />
            <Field.FieldSet>
              <Field.FieldLegend variant="label" class="text-xs text-muted-foreground uppercase">Fixed Arguments</Field.FieldLegend>
              <Field.FieldGroup class="gap-2.5">
                {#each command.args as arg (arg.name)}
                  <ArgField {arg} bind:value={reading.values[arg.name]} style={defaultInput(arg)} />
                {/each}
              </Field.FieldGroup>
            </Field.FieldSet>
          {/if}
        {:else}
          {@const control = widget}
          <Separator />
          <Field.FieldSet>
            <Field.FieldLegend variant="label" class="text-xs text-muted-foreground uppercase">Input Controls</Field.FieldLegend>
            <Field.FieldGroup class="gap-4">
              {#each command.args as arg (arg.name)}
                {@const choices = inputsFor(arg.type)}
                {#if choices.length > 1}
                  {@const currentStyle = control.inputs[arg.name] ?? defaultInput(arg)}
                  <Field.Field>
                    <Field.FieldTitle class="font-mono text-xs">{arg.name}</Field.FieldTitle>
                    <ToggleGroup.Root
                      type="single"
                      variant="outline"
                      size="sm"
                      spacing={1}
                      value={currentStyle}
                      onValueChange={(value) => {
                        if (value) setInput(control, arg, value as InputStyle);
                      }}
                    >
                      {#each choices as choice (choice)}
                        <ToggleGroup.Item value={choice} class="font-mono text-xs">{choice}</ToggleGroup.Item>
                      {/each}
                    </ToggleGroup.Root>
                  </Field.Field>
                {/if}
                {#if control.inputs[arg.name] === "slider" && control.ranges[arg.name]}
                  {@const range = control.ranges[arg.name]!}
                  <div class="grid grid-cols-3 gap-2">
                    <Field.Field>
                      <Field.FieldLabel class="text-xs">From</Field.FieldLabel>
                      <Input
                        class="h-8 font-mono text-xs"
                        inputmode="decimal"
                        value={range.min}
                        onchange={(event) => (range.min = numberOrNull(event.currentTarget.value) ?? range.min)}
                      />
                    </Field.Field>
                    <Field.Field>
                      <Field.FieldLabel class="text-xs">To</Field.FieldLabel>
                      <Input
                        class="h-8 font-mono text-xs"
                        inputmode="decimal"
                        value={range.max}
                        onchange={(event) => (range.max = numberOrNull(event.currentTarget.value) ?? range.max)}
                      />
                    </Field.Field>
                    <Field.Field>
                      <Field.FieldLabel class="text-xs">Step</Field.FieldLabel>
                      <Input
                        class="h-8 font-mono text-xs"
                        inputmode="decimal"
                        value={range.step}
                        onchange={(event) => (range.step = numberOrNull(event.currentTarget.value) ?? range.step)}
                      />
                    </Field.Field>
                  </div>
                {/if}
              {/each}
            </Field.FieldGroup>
          </Field.FieldSet>
        {/if}
      </div>
    </ScrollArea>
  </Sheet.Content>
</Sheet.Root>
