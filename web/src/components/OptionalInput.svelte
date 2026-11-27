<script lang="ts">
  import XIcon from "@lucide/svelte/icons/x";
  import type { HTMLInputAttributes } from "svelte/elements";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { cn } from "$lib/utils";

  let {
    id,
    value,
    placeholder,
    list,
    inputmode,
    clearLabel = "Clear",
    class: className,
    oncommit,
  }: {
    id?: string;
    value: string;
    placeholder?: string;
    list?: string;
    inputmode?: HTMLInputAttributes["inputmode"];
    clearLabel?: string;
    class?: string;
    oncommit: (value: string) => void;
  } = $props();
</script>

<InputGroup.Root>
  <InputGroup.Input
    {id}
    class={cn("font-mono", className)}
    {value}
    {placeholder}
    {list}
    {inputmode}
    onchange={(event) => oncommit(event.currentTarget.value)}
  />
  {#if value !== ""}
    <InputGroup.Addon align="inline-end">
      <InputGroup.Button
        type="button"
        size="icon-xs"
        aria-label={clearLabel}
        title="Clear (omit from YAML)"
        onclick={() => oncommit("")}
      >
        <XIcon />
      </InputGroup.Button>
    </InputGroup.Addon>
  {/if}
</InputGroup.Root>
