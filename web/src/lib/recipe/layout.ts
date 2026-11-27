// Where the flowchart puts each task and step. The structure decides it
// (docs/daemon/web-ui-pages.md, 8.3.5): tasks from left to right, the
// teardown after them, a task's steps from top to bottom, a parallel group's
// steps side by side. Nothing
// is placed by hand, so no positions need saving; moving a node changes the
// order instead. A folded task or parallel group shows only its header.
import { MarkerType, type Edge, type Node } from "@xyflow/svelte";
import type { CommandInfo, RecipeOutline, StepOutline, TaskOutline } from "../protocol.gen";
import { diagnosticNode, nodeId, type Path, type Recipe, type Step, type Task } from "./model";

export const sizes = {
  stepWidth: 280,
  header: 34,
  row: 30,
  padding: 10,
  stepGap: 28,
  groupPadding: 16,
  /** Two lines: the name, then the conditions. */
  groupHeader: 64,
  taskGap: 56,
  /** Room in an empty task or group to drop its first step. */
  empty: 56,
} as const;

export interface StepData extends Record<string, unknown> {
  step: Step;
  /** Precompile's outline for this step; null before preview or for an invalid step. */
  outline: StepOutline | null;
  /** The adapter's command a `call` step calls, when the adapter has it. */
  command: CommandInfo | null;
  /** The arguments shown, in order: the command's, then any the command lacks. */
  args: string[];
  problems: string[];
  /** What a folded parallel group hides; null for other steps. */
  folded: Folded | null;
}

export interface GroupData extends Record<string, unknown> {
  /** Null for the teardown. */
  task: Task | null;
  /** Precompile's outline for this task; null for teardown or before preview. */
  outline: TaskOutline | null;
  /** Precompile's default `iter` when a task omits `iter`; null before preview. */
  defaultIter: boolean | null;
  /** What folds it: the task, or the teardown's list. */
  path: Path;
  /** The step list inside, e.g. ["tasks", 0, "steps"]. */
  list: Path;
  problems: string[];
  folded: Folded | null;
}

/** What a folded group hides: how many steps, with how many problems. */
export interface Folded {
  steps: number;
  problems: number;
}

/** A step list with its place on the canvas, to find where a dropped step goes. */
interface DropList {
  list: Path;
  x: number;
  y: number;
  width: number;
  height: number;
  /** Side by side, as a parallel group's steps are. */
  horizontal: boolean;
  /** Where each step's middle is, along the list's direction. */
  middles: number[];
  /** For a folded group, whose steps are not shown: where a dropped step goes, after them. */
  end: number | null;
  /** Whether precompile allows a `parallel` step in this list. */
  allowsParallel: boolean;
}

interface Layout {
  nodes: Node[];
  edges: Edge[];
  lists: DropList[];
}

/** The command on `instrument` named `command`, found through the instrument's adapter. */
type CommandLookup = (instrument: string, command: string) => CommandInfo | null;

interface Box {
  width: number;
  height: number;
}

/** Height of a group's header: two lines, plus one row per cross-join axis and an add row when expanded. */
export function groupHeaderHeight(task: Task | null, isFolded: boolean): number {
  if (task === null || task.crossJoin === null || isFolded) return sizes.groupHeader;
  return sizes.groupHeader + (task.crossJoin.length + 1) * sizes.row + sizes.padding;
}

/** Lays out the recipe; `folded` says which tasks and parallel groups show only their header. */
export function layoutRecipe(
  recipe: Recipe,
  outline: RecipeOutline | null,
  lookup: CommandLookup,
  problems: Map<string, string[]>,
  folded: (path: Path) => boolean = () => false,
): Layout {
  const nodes: Node[] = [];
  const edges: Edge[] = [];
  const lists: DropList[] = [];
  const tasksByIndex = new Map((outline?.tasks ?? []).map((task) => [task.index, task]));
  const stepsByNode = new Map<string, StepOutline>();
  for (const step of outline?.steps ?? []) {
    const id = diagnosticNode(step.path);
    if (id !== null) stepsByNode.set(id, step);
  }
  const stepOutlineOf = (step: Step): StepOutline | null => {
    const found = stepsByNode.get(nodeId(step.path));
    return found !== undefined && found.kind === step.kind ? found : null;
  };
  const problemsOf = (path: Path) => problems.get(nodeId(path)) ?? [];
  // What the folded group `id` hides: its steps, and the problems of all of them.
  const hidden = (id: string, steps: Step[]): Folded => {
    let count = 0;
    for (const [key, list] of problems) if (key.startsWith(`${id}.`)) count += list.length;
    return { steps: steps.length, problems: count };
  };
  // A folded group's box, which takes drops at the end of its list.
  const foldedBox = (list: Path, steps: Step[], wide: boolean, absX: number, absY: number, allowsParallel: boolean): Box => {
    const minWidth = sizes.stepWidth + 2 * sizes.groupPadding;
    const box = { width: wide ? minWidth + 40 : minWidth, height: sizes.groupHeader + sizes.row + sizes.groupPadding };
    lists.push({ list, x: absX, y: absY, ...box, horizontal: false, middles: [], end: steps.length, allowsParallel });
    return box;
  };

  // Measures a step and adds its nodes, at `x`, `y` within its parent.
  const addStep = (step: Step, parent: string, x: number, y: number, absX: number, absY: number): Box => {
    const id = nodeId(step.path);
    const stepOutline = stepOutlineOf(step);
    if (step.kind === "parallel") {
      const list = [...step.path, "parallel"];
      const isFolded = folded(step.path);
      const allowsParallel = stepOutline?.allows_parallel ?? outline?.allows_nested_parallel ?? true;
      const firstNode = nodes.length;
      const box = isFolded
        ? foldedBox(list, step.steps, false, absX, absY, allowsParallel)
        : groupBox(layoutList(step.steps, list, id, true, absX, absY, allowsParallel), false);
      nodes.splice(firstNode, 0, {
        id,
        type: "parallel",
        parentId: parent,
        position: { x, y },
        width: box.width,
        height: box.height,
        data: { step, outline: stepOutline, command: null, args: [], problems: problemsOf(step.path), folded: isFolded ? hidden(id, step.steps) : null } satisfies StepData,
      });
      return box;
    }
    const command = step.kind === "call" && stepOutline?.instrument != null && stepOutline.command != null ? lookup(stepOutline.instrument, stepOutline.command) : null;
    const args = step.kind === "call" ? argNames(step, command) : [];
    const box = { width: sizes.stepWidth, height: stepHeight(step, command, args) };
    nodes.push({
      id,
      type: step.kind,
      parentId: parent,
      position: { x, y },
      width: box.width,
      height: box.height,
      data: { step, outline: stepOutline, command, args, problems: problemsOf(step.path), folded: null } satisfies StepData,
    });
    return box;
  };

  // Lays out a step list inside the group `parent`, whose top left corner is
  // at `absX`, `absY` on the canvas.
  const layoutList = (
    steps: Step[],
    list: Path,
    parent: string,
    horizontal: boolean,
    absX: number,
    absY: number,
    allowsParallel: boolean,
    headerHeight: number = sizes.groupHeader,
  ) => {
    let along = 0;
    let across = 0;
    const middles: number[] = [];
    steps.forEach((step, index) => {
      if (index > 0) along += sizes.stepGap;
      const x = sizes.groupPadding + (horizontal ? along : 0);
      const y = headerHeight + (horizontal ? 0 : along);
      const box = addStep(step, parent, x, y, absX + x, absY + y);
      middles.push(horizontal ? absX + x + box.width / 2 : absY + y + box.height / 2);
      along += horizontal ? box.width : box.height;
      across = Math.max(across, horizontal ? box.height : box.width);
      if (index > 0 && !horizontal) {
        const previous = steps[index - 1]!;
        edges.push({ id: `order:${nodeId(previous.path)}`, source: nodeId(previous.path), sourceHandle: "out", target: nodeId(step.path), targetHandle: "in", class: "order", selectable: false, deletable: false });
      }
    });
    const content = horizontal ? { width: along, height: across } : { width: across, height: along };
    lists.push({ list, x: absX, y: absY, width: 0, height: 0, horizontal, middles, end: null, allowsParallel });
    return { content, listIndex: lists.length - 1 };
  };

  const groupBox = (inner: { content: Box; listIndex: number }, wide: boolean, headerHeight: number = sizes.groupHeader): Box => {
    const minWidth = sizes.stepWidth + 2 * sizes.groupPadding;
    const width = Math.max(inner.content.width + 2 * sizes.groupPadding, wide ? minWidth + 40 : minWidth);
    const height = headerHeight + (inner.content.height || sizes.empty) + sizes.groupPadding;
    const drop = lists[inner.listIndex]!;
    drop.width = width;
    drop.height = height;
    return { width, height };
  };

  let x = 0;
  const renderedAxes = new Set<string>();
  const groups: { id: string; path: Path; list: Path; task: Task | null }[] = recipe.tasks.map((task) => ({ id: nodeId(task.path), path: task.path, list: [...task.path, "steps"], task }));
  if (recipe.teardown.length > 0) groups.push({ id: "teardown", path: ["teardown"], list: ["teardown"], task: null });
  groups.forEach((group, index) => {
    const steps = group.task ? group.task.steps : recipe.teardown;
    const taskOutline = group.task ? (tasksByIndex.get(group.task.path[1] as number) ?? null) : null;
    const allowsParallel = group.task ? (taskOutline?.allows_parallel ?? true) : (outline?.teardown_allows_parallel ?? true);
    const firstNode = nodes.length;
    const isFolded = folded(group.path);
    const headerHeight = groupHeaderHeight(group.task, isFolded);
    if (group.task !== null && !isFolded && group.task.crossJoin !== null) {
      for (const axis of group.task.crossJoin) if (axis.name !== "") renderedAxes.add(`${group.id}:axis:${axis.name}`);
    }
    const box = isFolded
      ? foldedBox(group.list, steps, true, x, 0, allowsParallel)
      : groupBox(layoutList(steps, group.list, group.id, false, x, 0, allowsParallel, headerHeight), true, headerHeight);
    nodes.splice(firstNode, 0, {
      id: group.id,
      type: group.task ? "task" : "teardown",
      position: { x, y: 0 },
      width: box.width,
      height: box.height,
      draggable: group.task !== null,
      data: {
        task: group.task,
        outline: taskOutline,
        defaultIter: outline?.default_iter ?? null,
        path: group.path,
        list: group.list,
        problems: group.task ? problemsOf(group.task.path) : [],
        folded: isFolded ? hidden(group.id, steps) : null,
      } satisfies GroupData,
    });
    if (index > 0) {
      // Side by side, tasks could look as if they ran at the same time: an
      // arrow says that one follows the other.
      const previous = groups[index - 1]!;
      edges.push({
        id: `order:${previous.id}`,
        source: previous.id,
        sourceHandle: "out",
        target: group.id,
        targetHandle: "in",
        class: "order next-task",
        markerEnd: { type: MarkerType.ArrowClosed, width: 16, height: 16 },
        selectable: false,
        deletable: false,
      });
    }
    x += box.width + sizes.taskGap;
  });

  // Links to and from hidden steps or hidden cross-join axes (when folded) are not drawn.
  const shown = new Set(nodes.map((node) => node.id));
  edges.push(
    ...variableEdges(outline).filter(
      (edge) => shown.has(edge.source) && shown.has(edge.target) && (!edge.sourceHandle?.startsWith("axis:") || renderedAxes.has(`${edge.source}:${edge.sourceHandle}`)),
    ),
  );
  return { nodes, edges, lists };
}

/**
 * The edges to draw: the order of the steps, and the variable links of the
 * `focused` nodes and the steps inside them, or all links.
 */
export function visibleEdges(edges: Edge[], focused: ReadonlySet<string>, all: boolean): Edge[] {
  const covered = (id: string) => [...focused].some((focus) => id === focus || id.startsWith(`${focus}.`));
  return edges.filter((edge) => edge.class !== "variable" || all || covered(edge.source) || covered(edge.target));
}

/** The arguments a call step shows: the command's, in order, then those the recipe gives that the command lacks. */
function argNames(step: Extract<Step, { kind: "call" }>, command: CommandInfo | null): string[] {
  const names = command ? command.args.map((arg) => arg.name) : [];
  for (const name of Object.keys(step.args)) if (!names.includes(name)) names.push(name);
  return names;
}

/**
 * The fields of a call's result that get rows of their own: none when the
 * command reads nothing (and the step assigns nothing), "" for a whole
 * result, and a row for the variable plus one per field for an object.
 */
export function resultRows(step: Extract<Step, { kind: "call" }>, command: CommandInfo | null): string[] {
  const read = command?.read ?? null;
  if (read !== null && "object" in read) return ["", ...read.object.map((field) => field.name)];
  return read !== null || step.assign !== null ? [""] : [];
}

function stepHeight(step: Step, command: CommandInfo | null, args: string[]): number {
  let rows = 1;
  if (step.kind === "call") rows = Math.max(1, args.length + resultRows(step, command).length);
  if (step.kind === "compute") rows = 2;
  if (step.kind !== "invalid" && step.kind !== "parallel" && step.if !== null) rows += 1;
  return sizes.header + rows * sizes.row + sizes.padding;
}

/**
 * Dashed edges from each cross-join axis or step that produces a variable to
 * the steps that read it, straight from precompile's outline: to the
 * argument's handle, or to the step's handle for expressions.
 */
function variableEdges(outline: RecipeOutline | null): Edge[] {
  if (outline === null) return [];
  const assigners = new Map<string, { id: string; handle: string }[]>();
  for (const task of outline.tasks) {
    if (task.cross_join === null) continue;
    const id = nodeId(["tasks", task.index]);
    for (const axis of task.cross_join.axes) {
      if (axis.name === "") continue;
      assigners.set(axis.name, [...(assigners.get(axis.name) ?? []), { id, handle: `axis:${axis.name}` }]);
    }
  }
  for (const step of outline.steps) {
    const id = diagnosticNode(step.path);
    if (id === null) continue;
    for (const output of step.assigns) {
      const handle = output.field === null ? "result" : `result:${output.field}`;
      assigners.set(output.variable, [...(assigners.get(output.variable) ?? []), { id, handle }]);
    }
  }

  const edges: Edge[] = [];
  const seen = new Set<string>();
  for (const step of outline.steps) {
    const target = diagnosticNode(step.path);
    if (target === null) continue;
    for (const read of step.reads) {
      for (const source of assigners.get(read.variable) ?? []) {
        if (source.id === target) continue;
        const targetHandle = read.arg === null ? "refs" : `arg:${read.arg}`;
        const id = `var:${source.id}:${source.handle}>${target}:${targetHandle}`;
        if (seen.has(id)) continue;
        seen.add(id);
        edges.push({
          id,
          source: source.id,
          sourceHandle: source.handle,
          target,
          targetHandle,
          class: "variable",
          label: read.variable,
          selectable: false,
          deletable: false,
          interactionWidth: 0,
        });
      }
    }
  }
  return edges;
}

/**
 * Where a step dropped at `point` (canvas coordinates) goes: the innermost
 * step list under it, the index within it, and whether precompile allows a
 * `parallel` step there; or null when it is under no list. `exclude` leaves
 * out a list, such as the one inside the parallel group being moved.
 */
export function dropTarget(layout: Layout, point: { x: number; y: number }, exclude?: Path): { list: Path; index: number; allowsParallel: boolean } | null {
  let best: DropList | null = null;
  for (const list of layout.lists) {
    if (exclude && startsWith(list.list, exclude)) continue;
    const inside = point.x >= list.x && point.x <= list.x + list.width && point.y >= list.y && point.y <= list.y + list.height;
    // A list inside another is smaller than it.
    if (inside && (best === null || list.width * list.height < best.width * best.height)) best = list;
  }
  if (best === null) return null;
  if (best.end !== null) return { list: best.list, index: best.end, allowsParallel: best.allowsParallel };
  const along = best.horizontal ? point.x : point.y;
  return { list: best.list, index: best.middles.filter((middle) => middle < along).length, allowsParallel: best.allowsParallel };
}

/**
 * Where the task `id`, dropped with its middle at `point`, goes among the
 * tasks, which go from left to right: before the first task whose middle is
 * right of it.
 */
export function taskIndexAt(layout: Layout, id: string, point: { x: number; y: number }): number {
  return layout.nodes.filter((node) => node.type === "task" && node.id !== id && node.position.x + (node.width ?? 0) / 2 < point.x).length;
}

function startsWith(path: Path, prefix: Path): boolean {
  return prefix.length <= path.length && prefix.every((key, i) => key === path[i]);
}
