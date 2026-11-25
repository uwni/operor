<!-- The settings of a widget while the layout is edited: its label; for a
     reading its style, the part it shows, unit, scale, alarm limits,
     decimals, how often it reads and its fixed arguments; for a control
     how each argument is entered. -->
<script lang="ts">
  import { defaultInput, defaultInterval, type Control, type InputStyle, type Reading, type ReadingStyle } from "../../lib/panel/layout";
  import type { ArgInfo, CommandInfo, ValueType } from "../../lib/protocol.gen";
  import ArgField from "./ArgField.svelte";

  let { widget, command }: { widget: Control | Reading; command: CommandInfo } = $props();

  const numberStyles: ReadingStyle[] = ["digital", "segments", "gauge", "bar", "trend", "light", "text"];

  /** The type of what the reading shows; null when it shows all parts of a list or object. */
  function shownType(reading: Reading): ValueType | null {
    const read = command.read;
    if (read === null) return null;
    if ("scalar" in read) return read.scalar;
    if (reading.part === null) return null;
    if ("list" in read) return read.list[Number(reading.part)] ?? null;
    if ("spread" in read) return read.spread;
    return read.object.find((field) => field.name === reading.part)?.type ?? null;
  }

  function stylesFor(type: ValueType | null): ReadingStyle[] {
    if (type === "float" || type === "int") return numberStyles;
    if (type === "bool") return ["light", "text"];
    return ["text"];
  }

  /** The parts a reading can show, for a `read` that has parts. */
  const parts = $derived.by((): string[] | null => {
    const read = command.read;
    if (read === null || "scalar" in read) return null;
    if ("list" in read) return read.list.map((_, index) => String(index));
    if ("object" in read) return read.object.map((field) => field.name);
    return [];
  });

  function inputsFor(arg: ArgInfo): InputStyle[] {
    if (arg.type === "option") return ["segments", "select"];
    if (arg.type === "int" || arg.type === "float") return ["number", "slider"];
    return [defaultInput(arg)];
  }

  function numberOrNull(text: string): number | null {
    const number = Number(text);
    return text.trim() !== "" && Number.isFinite(number) ? number : null;
  }

  function setInput(control: Control, arg: ArgInfo, style: InputStyle): void {
    control.inputs[arg.name] = style;
    if (style === "slider" && !control.ranges[arg.name]) control.ranges[arg.name] = { min: 0, max: 10, step: arg.type === "int" ? 1 : 0.1 };
  }
</script>

<div class="settings">
  <label>Label <input type="text" placeholder={widget.command} bind:value={widget.label} /></label>
  {#if widget.kind === "reading"}
    {@const reading = widget}
    {@const type = shownType(reading)}
    {#if parts !== null}
      <label>
        Shows
        {#if parts.length > 0}
          <select value={reading.part ?? ""} onchange={(event) => (reading.part = event.currentTarget.value === "" ? null : event.currentTarget.value)}>
            <option value="">all parts</option>
            {#each parts as part (part)}<option value={part}>{part}</option>{/each}
          </select>
        {:else}
          <input type="text" inputmode="numeric" placeholder="all items" value={reading.part ?? ""} onchange={(event) => (reading.part = event.currentTarget.value.trim() === "" ? null : event.currentTarget.value.trim())} />
        {/if}
      </label>
    {/if}
    <label>
      Style
      <select bind:value={reading.style}>
        {#each stylesFor(type) as style (style)}<option value={style}>{style}</option>{/each}
      </select>
    </label>
    {#if type === "float" || type === "int"}
      <label>Unit <input type="text" placeholder="V" bind:value={reading.unit} /></label>
      <div class="pair">
        <label>Min <input type="text" inputmode="decimal" value={reading.min ?? ""} onchange={(event) => (reading.min = numberOrNull(event.currentTarget.value))} /></label>
        <label>Max <input type="text" inputmode="decimal" value={reading.max ?? ""} onchange={(event) => (reading.max = numberOrNull(event.currentTarget.value))} /></label>
      </div>
      <div class="pair">
        <label>Alarm below <input type="text" inputmode="decimal" value={reading.low ?? ""} onchange={(event) => (reading.low = numberOrNull(event.currentTarget.value))} /></label>
        <label>Alarm above <input type="text" inputmode="decimal" value={reading.high ?? ""} onchange={(event) => (reading.high = numberOrNull(event.currentTarget.value))} /></label>
      </div>
      <label>Decimals <input type="text" inputmode="numeric" placeholder="as read" value={reading.digits ?? ""} onchange={(event) => (reading.digits = numberOrNull(event.currentTarget.value))} /></label>
    {/if}
    <div class="pair">
      <label class="check">
        <input type="checkbox" checked={reading.interval > 0} onchange={(event) => (reading.interval = event.currentTarget.checked ? defaultInterval : 0)} />
        Read by itself
      </label>
      {#if reading.interval > 0}
        <label>
          Every (s)
          <input type="text" inputmode="decimal" value={reading.interval / 1000} onchange={(event) => (reading.interval = Math.max(100, Math.round((numberOrNull(event.currentTarget.value) ?? 1) * 1000)))} />
        </label>
      {/if}
    </div>
    {#each command.args as arg (arg.name)}
      <ArgField {arg} bind:value={reading.values[arg.name]} style={defaultInput(arg)} />
    {/each}
  {:else}
    {@const control = widget}
    {#each command.args as arg (arg.name)}
      {@const choices = inputsFor(arg)}
      {#if choices.length > 1}
        <label>
          {arg.name} as
          <select value={control.inputs[arg.name] ?? defaultInput(arg)} onchange={(event) => setInput(control, arg, event.currentTarget.value as InputStyle)}>
            {#each choices as choice (choice)}<option value={choice}>{choice}</option>{/each}
          </select>
        </label>
      {/if}
      {#if control.inputs[arg.name] === "slider" && control.ranges[arg.name]}
        {@const range = control.ranges[arg.name]!}
        <div class="triple">
          <label>From <input type="text" inputmode="decimal" value={range.min} onchange={(event) => (range.min = numberOrNull(event.currentTarget.value) ?? range.min)} /></label>
          <label>To <input type="text" inputmode="decimal" value={range.max} onchange={(event) => (range.max = numberOrNull(event.currentTarget.value) ?? range.max)} /></label>
          <label>Step <input type="text" inputmode="decimal" value={range.step} onchange={(event) => (range.step = numberOrNull(event.currentTarget.value) ?? range.step)} /></label>
        </div>
      {/if}
    {/each}
  {/if}
</div>

<style>
  .settings {
    display: grid;
    gap: 6px;
    padding: 8px;
    border: 1px dashed var(--border);
    border-radius: 6px;
    font-size: 12px;
  }

  label {
    display: grid;
    gap: 2px;
    color: var(--muted);
  }

  label.check {
    display: flex;
    align-items: center;
    gap: 6px;
    color: var(--fg);
  }

  .pair,
  .triple {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 6px;
    align-items: end;
  }

  .triple {
    grid-template-columns: 1fr 1fr 1fr;
  }

  input[type="text"],
  select {
    font: inherit;
    min-width: 0;
    padding: 3px 6px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--bg);
    color: var(--fg);
  }
</style>
