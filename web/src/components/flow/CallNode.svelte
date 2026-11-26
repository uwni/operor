<!-- A `call` step: a row for each argument of the command, with a handle that
     a result can be connected to, and the result's variable when the
     command reads one back. -->
<script lang="ts">
  import { Handle, Position, type Node, type NodeProps } from "@xyflow/svelte";
  import { getEditor } from "../../lib/recipe/context";
  import { resultRows, sizes, type StepData } from "../../lib/recipe/layout";
  import type { Step } from "../../lib/recipe/model";
  import ArgInput from "./ArgInput.svelte";
  import GuardRow from "./GuardRow.svelte";
  import StepHandles from "./StepHandles.svelte";
  import StepHeader from "./StepHeader.svelte";

  let { data }: NodeProps<Node<StepData>> = $props();
  const editor = getEditor();
  const step = $derived(data.step as Extract<Step, { kind: "call" }>);
  const results = $derived(resultRows(step, data.command));
  const fieldTypes = $derived.by(() => {
    const read = data.command?.read;
    return read && "object" in read ? new Map(read.object.map((field) => [field.name, field.type])) : new Map<string, string>();
  });
  const assignedByField = $derived(new Map((data.outline?.assigns ?? []).filter((output) => output.field !== null).map((output) => [output.field!, output.reference])));
  const rowTop = (index: number) => sizes.header + (data.args.length + index) * sizes.row + sizes.row / 2;
</script>

<div class="flow-node" class:flow-has-problem={data.problems.length > 0}>
  <StepHandles />
  <StepHeader kind="call" title={step.call} path={step.path} guard={step.if} problems={data.problems} />
  {#each data.args as name, index (name)}
    <div class="flow-row" title={data.command?.args.find((arg) => arg.name === name)?.type ?? ""}>
      <Handle type="target" position={Position.Left} id={`arg:${name}`} class="flow-arg" style={`top: ${sizes.header + index * sizes.row + sizes.row / 2}px`} />
      <span class="flow-label" title={name}>{name}</span>
      <ArgInput path={step.path} {name} info={data.command?.args.find((arg) => arg.name === name) ?? null} value={step.args[name]} />
    </div>
  {/each}
  {#each results as field, index (field)}
    {#if field === ""}
      <div class="flow-row" title={data.command?.description ?? ""}>
        <span class="flow-label">result</span>
        <input
          class="nodrag flow-input"
          value={step.assign ?? ""}
          placeholder="variable"
          onchange={(event) => editor.set([...step.path, "assign"], event.currentTarget.value.trim())}
        />
        {#if results.length === 1}
          <Handle type="source" position={Position.Right} id="result" class="flow-result" style={`top: ${rowTop(index)}px`} />
        {/if}
      </div>
    {:else}
      <div class="flow-row flow-field">
        <span class="flow-label" title={fieldTypes.get(field)}>.{field}</span>
        <span class="flow-note">{step.assign ? (assignedByField.get(field) ?? fieldTypes.get(field)) : fieldTypes.get(field)}</span>
        <Handle type="source" position={Position.Right} id={`result:${field}`} class="flow-result" style={`top: ${rowTop(index)}px`} />
      </div>
    {/if}
  {/each}
  {#if results.length === 0 && data.args.length === 0}
    <div class="flow-row flow-note">{data.command ? "no arguments" : "unknown command"}</div>
  {/if}
  {#if step.if !== null}
    <GuardRow path={step.path} guard={step.if} />
  {/if}
</div>
