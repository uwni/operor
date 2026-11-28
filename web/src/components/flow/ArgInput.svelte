<!-- The box for one argument of a call, by the type of its placeholder: a
     list for options and booleans, a text box otherwise, where `${name}`
     refers to a variable. Changes are written when the box is left; text
     that does not fit the type is not, and the box says why. -->
<script lang="ts">
  import { argText, parseArg } from "../../lib/args";
  import type { ArgInfo, ArgValue } from "../../lib/protocol.gen";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import type { Path } from "../../lib/recipe/model";
  import { errorText } from "../../lib/rpc";

  let { path, name, info, value }: { path: Path; name: string; info: ArgInfo | null; value: ArgValue | undefined } = $props();
  const editor = getEditor();

  const type = $derived(info?.type ?? "string");
  const text = $derived(value === undefined ? "" : argText(value));
  const hint = $derived(info === null ? "not an argument of this command" : info.default !== null ? `default: ${argText(info.default)}` : info.optional ? "optional" : "required");
  const choices = $derived(type === "bool" ? ["true", "false"] : type === "option" ? (info?.options ?? []) : null);
  const missing = $derived(value === undefined && info !== null && !info.optional);
  /** Why the text typed last was not written. */
  let problem = $state<string | null>(null);

  function commit(input: string): void {
    try {
      editor.setArg(path, name, parseArg(input, { name, type }));
      problem = null;
    } catch (error) {
      problem = errorText(error);
    }
  }
</script>

{#if choices !== null}
  <select class="nodrag flow-input" class:flow-missing={missing} value={text} title={hint} onchange={(event) => commit(event.currentTarget.value)}>
    <option value="">{info?.default != null ? `(${argText(info.default)})` : "—"}</option>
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
    class:flow-missing={missing || problem !== null}
    value={text}
    placeholder={hint}
    title={problem ?? (type === "list" ? "items separated by commas; text in double quotes may hold commas" : hint)}
    list={variablesList}
    inputmode={type === "int" || type === "float" ? "decimal" : undefined}
    onchange={(event) => commit(event.currentTarget.value)}
  />
{/if}
