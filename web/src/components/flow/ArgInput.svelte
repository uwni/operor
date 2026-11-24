<!-- The box for one argument of a call, by the type of its placeholder: a
     list for options and booleans, a text box otherwise, where `${name}`
     refers to a variable. Changes are written when the box is left. -->
<script lang="ts">
  import type { ArgInfo } from "../../lib/protocol.gen";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import { formatInput } from "../../lib/recipe/edit";
  import type { Path, Value } from "../../lib/recipe/model";

  let { path, name, info, value }: { path: Path; name: string; info: ArgInfo | null; value: Value | undefined } = $props();
  const editor = getEditor();

  const type = $derived(info?.type ?? "string");
  const text = $derived(formatInput(value));
  const hint = $derived(info === null ? "not an argument of this command" : info.default !== null ? `default: ${info.default}` : info.optional ? "optional" : "required");
  const choices = $derived(type === "bool" ? ["true", "false"] : type === "option" ? (info?.options ?? []) : null);
  const missing = $derived(value === undefined && info !== null && !info.optional);

  function commit(input: string): void {
    editor.setArg(path, name, input, type);
  }
</script>

{#if choices !== null}
  <select class="nodrag flow-input" class:flow-missing={missing} value={text} title={hint} onchange={(event) => commit(event.currentTarget.value)}>
    <option value="">{info?.default != null ? `(${info.default})` : "—"}</option>
    {#each choices as choice (choice)}
      <option value={choice}>{choice}</option>
    {/each}
    {#if text !== "" && !choices.includes(text)}
      <option value={text}>{text}</option>
    {/if}
  </select>
{:else}
  <input
    class="nodrag flow-input"
    class:flow-missing={missing}
    value={text}
    placeholder={hint}
    title={type === "list" ? "items separated by commas" : hint}
    list={variablesList}
    inputmode={type === "int" || type === "float" ? "decimal" : undefined}
    onchange={(event) => commit(event.currentTarget.value)}
  />
{/if}
