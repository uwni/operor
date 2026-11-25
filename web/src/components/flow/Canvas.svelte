<!-- The flowchart. Its nodes and edges come from the layout of the recipe;
     what the user does on it changes the recipe instead of the nodes: a
     dropped or moved step is inserted or moved in the document, a result
     connected to an argument becomes a variable reference, deleted nodes
     are removed from it. The layout then places everything anew. The links
     of variables are drawn for the node under the pointer and the selected
     ones, so that many of them do not cover the flowchart, or all of them
     when asked. -->
<script lang="ts">
  import { Background, Controls, MiniMap, Panel, SvelteFlow, useSvelteFlow, type Connection, type Edge, type Node } from "@xyflow/svelte";
  import "@xyflow/svelte/dist/style.css";
  import { onMount } from "svelte";
  import { getEditor, stepDragType } from "../../lib/recipe/context";
  import type { NewStep } from "../../lib/recipe/edit";
  import { visibleEdges } from "../../lib/recipe/layout";
  import CallNode from "./CallNode.svelte";
  import ComputeNode from "./ComputeNode.svelte";
  import GroupNode from "./GroupNode.svelte";
  import InvalidNode from "./InvalidNode.svelte";
  import ParallelNode from "./ParallelNode.svelte";
  import SleepNode from "./SleepNode.svelte";
  import "./flow.css";

  const editor = getEditor();
  const flow = useSvelteFlow();
  const nodeTypes = {
    call: CallNode,
    compute: ComputeNode,
    sleep: SleepNode,
    parallel: ParallelNode,
    invalid: InvalidNode,
    task: GroupNode,
    teardown: GroupNode,
  };

  let nodes = $state.raw<Node[]>([]);
  let edges = $state.raw<Edge[]>([]);
  let fitted = false;
  /** Whether the user moved or zoomed the view, which stops it fitting the flowchart. */
  let userMoved = false;
  let element: HTMLDivElement;
  /** The node under the pointer. */
  let hovered = $state<string | null>(null);
  /** Kept for this viewer only, as a convenience. */
  const allLinksKey = "operor-flow-all-links";
  let allLinks = $state(readAllLinks());
  /** The selected nodes; a string, which stays the same while Svelte Flow writes `nodes` during a drag. */
  const selected = $derived(
    nodes
      .filter((node) => node.selected)
      .map((node) => node.id)
      .join("\n"),
  );

  // Depends on the layout only: Svelte Flow writes `nodes` back while the
  // user drags, which must not put them back mid-drag.
  $effect(() => {
    const layout = editor.layout;
    nodes = layout?.nodes ?? [];
    if (!fitted && layout !== null && layout.nodes.length > 0) {
      fitted = true;
      requestAnimationFrame(() => void flow.fitView({ maxZoom: 1 }));
    }
  });

  $effect(() => {
    const focused = new Set(selected === "" ? [] : selected.split("\n"));
    if (hovered !== null) focused.add(hovered);
    edges = visibleEdges(editor.layout?.edges ?? [], focused, allLinks);
  });

  // The canvas takes its size once the side panels are filled in, and the
  // window can change; the view fits the flowchart again until the user
  // moves it.
  onMount(() => {
    const observer = new ResizeObserver(() => {
      if (fitted && !userMoved) void flow.fitView({ maxZoom: 1 });
    });
    observer.observe(element);
    return () => observer.disconnect();
  });

  function readAllLinks(): boolean {
    try {
      return localStorage.getItem(allLinksKey) === "true";
    } catch {
      return false;
    }
  }

  function keepAllLinks(): void {
    try {
      localStorage.setItem(allLinksKey, String(allLinks));
    } catch {
      // Storage may be off; the choice lasts while the page is open.
    }
  }

  function putBack(): void {
    nodes = editor.layout?.nodes.slice() ?? [];
  }

  function onnodedragstop({ targetNode }: { targetNode: Node | null }): void {
    if (!targetNode) return;
    const at = flow.getInternalNode(targetNode.id)?.internals.positionAbsolute ?? targetNode.position;
    const middle = { x: at.x + (targetNode.width ?? 0) / 2, y: at.y + (targetNode.height ?? 0) / 2 };
    if (!editor.moveNode(targetNode.id, middle)) putBack();
  }

  /** From a result, or a field of one ("result:<field>"), to an argument of another step. */
  function isValidConnection(connection: Edge | Connection): boolean {
    const source = connection.sourceHandle ?? "";
    return (source === "result" || source.startsWith("result:")) && (connection.targetHandle ?? "").startsWith("arg:") && connection.source !== connection.target;
  }

  function onbeforeconnect(connection: Connection): false {
    if (!isValidConnection(connection)) return false;
    const field = connection.sourceHandle!.startsWith("result:") ? connection.sourceHandle!.slice("result:".length) : null;
    editor.connect(connection.source, connection.target, connection.targetHandle!.slice("arg:".length), field);
    return false;
  }

  async function onbeforedelete({ nodes: deleted }: { nodes: Node[]; edges: Edge[] }): Promise<boolean> {
    editor.removeNodes(deleted.map((node) => node.id));
    return false;
  }

  function ondragover(event: DragEvent): void {
    if (!event.dataTransfer?.types.includes(stepDragType)) return;
    event.preventDefault();
    event.dataTransfer.dropEffect = "copy";
  }

  function ondrop(event: DragEvent): void {
    const data = event.dataTransfer?.getData(stepDragType);
    if (!data) return;
    event.preventDefault();
    editor.dropStep(JSON.parse(data) as NewStep, flow.screenToFlowPosition({ x: event.clientX, y: event.clientY }));
  }
</script>

<div class="canvas" role="application" aria-label="Flowchart of the recipe" bind:this={element} {ondragover} {ondrop}>
  <SvelteFlow
    bind:nodes
    bind:edges
    {nodeTypes}
    colorMode="system"
    minZoom={0.2}
    deleteKey={["Delete", "Backspace"]}
    {isValidConnection}
    {onbeforeconnect}
    {onbeforedelete}
    {onnodedragstop}
    onmovestart={(event) => {
      if (event !== null) userMoved = true;
    }}
    onnodepointerenter={({ node }) => (hovered = node.id)}
    onnodepointerleave={({ node }) => {
      if (hovered === node.id) hovered = null;
    }}
  >
    <Background />
    <Controls showLock={false} />
    <MiniMap pannable zoomable />
    <Panel position="top-right">
      <label class="flow-links" title="Otherwise only the links of the node under the pointer and the selected nodes are drawn">
        <input type="checkbox" bind:checked={allLinks} onchange={keepAllLinks} />
        All variable links
      </label>
    </Panel>
  </SvelteFlow>
</div>

<style>
  .canvas {
    height: 100%;
    min-width: 0;
  }
</style>
