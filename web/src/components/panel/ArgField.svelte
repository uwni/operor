<!-- One argument of a command, entered as its control says: a switch,
     segmented buttons or a list for options, a slider, or a text field.
     Choosing a value calls `oncommit`; text fields do on Enter. -->
<script lang="ts">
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

  const placeholder = $derived(arg.default !== null ? `${argText(arg.default)} by default` : arg.type === "list" ? "1, 2, 3" : arg.optional ? "optional" : arg.type);

  function choose(chosen: ArgInput): void {
    value = chosen;
    oncommit();
  }
</script>

<div class="arg">
  <span class="name">{arg.name}</span>
  {#if style === "switch"}
    <label class="switch">
      <input type="checkbox" role="switch" aria-label={arg.name} checked={value === true} {disabled} onchange={(event) => choose(event.currentTarget.checked)} />
      <span>{value === true ? "on" : "off"}</span>
    </label>
  {:else if style === "segments"}
    <div class="choices" role="group" aria-label={arg.name}>
      {#each arg.options as option (option)}
        <button type="button" class:chosen={value === option} aria-pressed={value === option} {disabled} onclick={() => choose(option)}>{option}</button>
      {/each}
    </div>
  {:else if style === "select"}
    <select aria-label={arg.name} value={String(value ?? "")} {disabled} onchange={(event) => choose(event.currentTarget.value)}>
      {#if arg.optional}<option value="">default</option>{/if}
      {#each arg.options as option (option)}
        <option value={option}>{option}</option>
      {/each}
    </select>
  {:else if style === "slider" && range}
    <span class="slider">
      <input type="range" aria-label={arg.name} min={range.min} max={range.max} step={range.step} value={Number(value) || range.min} {disabled} oninput={(event) => (value = event.currentTarget.value)} onchange={() => oncommit()} />
      <output>{value}</output>
    </span>
  {:else}
    <input
      type="text"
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

<style>
  .arg {
    display: grid;
    grid-template-columns: minmax(64px, auto) 1fr;
    align-items: center;
    gap: 8px;
  }

  .name {
    color: var(--muted);
    font-family: var(--mono);
    font-size: 12px;
  }

  input[type="text"],
  select {
    font: inherit;
    width: 100%;
    min-width: 0;
    padding: 4px 8px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--bg);
    color: var(--fg);
  }

  .switch {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }

  .choices {
    display: flex;
    flex-wrap: wrap;
  }

  .choices button {
    border-radius: 0;
    margin-left: -1px;
  }

  .choices button:first-child {
    border-radius: 6px 0 0 6px;
    margin-left: 0;
  }

  .choices button:last-child {
    border-radius: 0 6px 6px 0;
  }

  .choices button.chosen {
    background: var(--accent);
    border-color: var(--accent);
    color: var(--bg);
  }

  .slider {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .slider input {
    flex: 1;
    min-width: 0;
  }

  output {
    font-family: var(--mono);
    min-width: 4ch;
    text-align: right;
  }
</style>
