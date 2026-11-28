<script lang="ts">
  import XIcon from "@lucide/svelte/icons/x";
  import type { Snippet } from "svelte";
  import type { HTMLInputAttributes } from "svelte/elements";
  import * as InputGroup from "$lib/components/ui/input-group";

  let {
    id,
    value,
    type = "text",
    placeholder,
    list,
    inputmode,
    clearLabel = "Clear",
    live = false,
    trailing,
    oncommit,
  }: {
    id?: string;
    value: string;
    type?: "text" | "password";
    placeholder?: string;
    list?: string;
    inputmode?: HTMLInputAttributes["inputmode"];
    clearLabel?: string;
    /** Emit `oncommit` on every input event instead of only on change/blur. */
    live?: boolean;
    trailing?: Snippet;
    oncommit: (value: string) => void;
  } = $props();
</script>

<InputGroup.Root>
  <InputGroup.Input
    {id}
    {type}
    class="font-mono"
    {value}
    {placeholder}
    {list}
    {inputmode}
    oninput={live ? (event) => oncommit(event.currentTarget.value) : undefined}
    onchange={!live ? (event) => oncommit(event.currentTarget.value) : undefined}
  />
  {#if value !== "" || trailing}
    <InputGroup.Addon align="inline-end">
      {#if trailing}
        {@render trailing()}
      {/if}
      {#if value !== ""}
        <InputGroup.Button
          type="button"
          size="icon-xs"
          aria-label={clearLabel}
          title="Clear (omit from file)"
          onclick={() => oncommit("")}
        >
          <XIcon />
        </InputGroup.Button>
      {/if}
    </InputGroup.Addon>
  {/if}
</InputGroup.Root>
