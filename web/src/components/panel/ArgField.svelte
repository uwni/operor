<!-- One argument of a command, entered as its control says: a switch,
     segmented buttons or a list for options, a slider, or a text field.
     Choosing a value calls `oncommit`; text fields do on Enter. -->
<script lang="ts">
  import { Input } from "$lib/components/ui/input";
  import * as Select from "$lib/components/ui/select";
  import { Slider } from "$lib/components/ui/slider";
  import { Switch } from "$lib/components/ui/switch";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import { argText } from "../../lib/args";
  import type { InputStyle } from "../../lib/panel/layout";
  import type { ArgInput } from "../../lib/panel/values";
  import type { ArgInfo } from "../../lib/protocol.gen";

  let {
    arg,
    value = $bindable(),
    style,
    range,
    disabled = false,
    oncommit = () => {},
  }: {
    arg: ArgInfo;
    value: ArgInput | undefined;
    style: InputStyle;
    range?: { min: number; max: number; step: number } | undefined;
    disabled?: boolean;
    oncommit?: () => void;
  } = $props();

  const defaultSentinel = "__default__";
  const placeholder = $derived(arg.default !== null ? `${argText(arg.default)} by default` : arg.type === "list" ? "1, 2, 3" : arg.optional ? "optional" : arg.type);
  const selectValue = $derived(value === undefined || value === "" ? defaultSentinel : String(value));
  const sliderValue = $derived.by(() => {
    if (!range) return 0;
    const n = Number(value);
    return Number.isFinite(n) ? Math.min(range.max, Math.max(range.min, n)) : range.min;
  });

  function choose(chosen: ArgInput): void {
    value = chosen;
    oncommit();
  }
</script>

<div class="grid grid-cols-[minmax(64px,auto)_1fr] items-center gap-2">
  <span class="truncate font-mono text-xs text-muted-foreground" title={arg.name}>{arg.name}</span>
  {#if style === "switch"}
    <div class="flex items-center gap-2">
      <Switch
        size="sm"
        aria-label={arg.name}
        checked={value === true}
        {disabled}
        onCheckedChange={(checked) => choose(checked)}
      />
      <span class="font-mono text-xs text-muted-foreground">{value === true ? "on" : "off"}</span>
    </div>
  {:else if style === "segments"}
    <ToggleGroup.Root
      type="single"
      variant="outline"
      size="sm"
      spacing={1}
      class="flex-wrap"
      aria-label={arg.name}
      {disabled}
      value={String(value ?? "")}
      onValueChange={(next) => {
        if (next) choose(next);
      }}
    >
      {#each arg.options as option (option)}
        <ToggleGroup.Item value={option} class="font-mono text-xs">{option}</ToggleGroup.Item>
      {/each}
    </ToggleGroup.Root>
  {:else if style === "select"}
    <Select.Root
      type="single"
      {disabled}
      value={selectValue}
      onValueChange={(next) => choose(next === defaultSentinel ? "" : next)}
    >
      <Select.Trigger size="sm" aria-label={arg.name} class="w-full font-mono text-xs">
        {value === undefined || value === "" ? (arg.optional ? "default" : "Select…") : String(value)}
      </Select.Trigger>
      <Select.Content>
        <Select.Group>
          {#if arg.optional}
            <Select.Item value={defaultSentinel} label="default" />
          {/if}
          {#each arg.options as option (option)}
            <Select.Item value={option} label={option} />
          {/each}
        </Select.Group>
      </Select.Content>
    </Select.Root>
  {:else if style === "slider" && range}
    <div class="flex items-center gap-3">
      <Slider
        type="single"
        class="min-w-0 flex-1"
        aria-label={arg.name}
        min={range.min}
        max={range.max}
        step={range.step}
        value={sliderValue}
        {disabled}
        onValueChange={(next) => (value = String(next))}
        onValueCommit={(next) => {
          value = String(next);
          oncommit();
        }}
      />
      <output class="min-w-[4.5ch] text-right font-mono text-xs tabular-nums">{value ?? range.min}</output>
    </div>
  {:else}
    <Input
      type="text"
      class="h-7 font-mono text-xs"
      aria-label={arg.name}
      inputmode={arg.type === "int" || arg.type === "float" ? "decimal" : "text"}
      {placeholder}
      value={String(value ?? "")}
      {disabled}
      oninput={(event) => (value = event.currentTarget.value)}
      onkeydown={(event) => {
        if (event.key === "Enter") oncommit();
      }}
    />
  {/if}
</div>
