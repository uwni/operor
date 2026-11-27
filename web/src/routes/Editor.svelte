<!-- Editing a recipe as a flowchart (8.3.5): the node library, the
     flowchart and the side panel, with saving and starting runs. -->
<script lang="ts">
  import { SvelteFlowProvider } from "@xyflow/svelte";
  import { onMount } from "svelte";
  import Library from "../components/editor/Library.svelte";
  import Sidebar from "../components/editor/Sidebar.svelte";
  import Canvas from "../components/flow/Canvas.svelte";
  import { rpc } from "../lib/app.svelte";
  import { baseName, dirName } from "../lib/format";
  import { scalarVarsList, setEditor, variablesList } from "../lib/recipe/context";
  import { RecipeEditor } from "../lib/recipe/editor.svelte";
  import { href } from "../lib/route.svelte";

  let { path, adapters }: { path: string; adapters: string | null } = $props();
  // The page is recreated for another recipe (App keys it by path).
  // svelte-ignore state_referenced_locally
  const editor = new RecipeEditor(path);
  setEditor(editor);

  const problemCount = $derived(editor.events.filter((event) => event.type === "setup_error" || event.type === "diagnostic").length);
  const status = $derived.by(() => {
    if (editor.checkProblem !== null) return "not checked";
    if (editor.checking) return "checking…";
    const plural = problemCount === 1 ? "" : "s";
    if (!editor.valid) return `${problemCount} problem${plural}`;
    return problemCount > 0 ? `${problemCount} warning${plural}` : "no problems";
  });

  onMount(() => {
    let stop = () => {};
    let closed = false;
    void editor.load().then(() => {
      if (!closed) stop = rpc().onOpen(() => void editor.connected(adapters));
    });
    const leave = (event: BeforeUnloadEvent) => {
      if (editor.dirty) event.preventDefault();
    };
    addEventListener("beforeunload", leave);
    return () => {
      closed = true;
      stop();
      removeEventListener("beforeunload", leave);
      editor.dispose();
    };
  });
</script>

<div class="editor">
  <div class="toolbar">
    <a href={href({ name: "recipes", dir: dirName(path) })}>Recipes</a>
    <span class="muted">/</span>
    <strong title={path}>{baseName(path)}</strong>
    {#if editor.dirty}<span class="muted">(edited)</span>{/if}
    <span class="status" class:bad={!editor.valid}>{status}</span>
    <span class="spacer"></span>
    <button onclick={() => void editor.save()} disabled={!editor.dirty || editor.busy}>Save</button>
    <button onclick={() => void editor.start(true)} disabled={editor.busy || !editor.valid || editor.adapterDir === "" || editor.checking}>Dry run</button>
    <button onclick={() => void editor.start(false)} disabled={editor.busy || !editor.valid || editor.adapterDir === "" || editor.checking}>Run</button>
  </div>
  {#if editor.actionProblem}<p class="error">{editor.actionProblem}</p>{/if}

  {#if editor.problem}
    <section class="panel">
      <h2>This recipe cannot be edited here</h2>
      <pre>{editor.problem}</pre>
    </section>
  {:else}
    <div class="workspace">
      <Library />
      <SvelteFlowProvider>
        <Canvas />
      </SvelteFlowProvider>
      <Sidebar />
    </div>
  {/if}
  <datalist id={variablesList}>
    {#each editor.variables as name (name)}<option value={name}></option>{/each}
  </datalist>
  <datalist id={scalarVarsList}>
    {#each editor.scalarVars as entry (entry.name)}<option value={entry.name}></option>{/each}
  </datalist>
</div>

<style>
  .editor {
    display: flex;
    flex-direction: column;
    height: calc(100vh - 56px);
  }

  .toolbar {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 12px;
    border-bottom: 1px solid var(--border);
  }

  .status {
    margin-left: 12px;
    color: var(--ok);
    font-size: 13px;
  }

  .status.bad {
    color: var(--err);
  }

  .spacer {
    flex: 1;
  }

  .workspace {
    display: grid;
    grid-template-columns: 210px minmax(0, 1fr) 320px;
    flex: 1;
    min-height: 0;
  }

  .error {
    margin: 6px 12px;
    color: var(--err);
  }

  .panel {
    margin: 24px;
  }

  pre {
    white-space: pre-wrap;
  }
</style>
