import { describe, expect, test } from "vitest";
import type { CommandInfo, RecipeOutline } from "../protocol.gen";
import { dropTarget, layoutRecipe, sizes, taskIndexAt, visibleEdges } from "./layout";
import { nodeId, parseRecipe, readRecipe } from "./model";

const commented = `# Sweeps the supply.
instruments:
  psu:
    adapter: psu.yaml # the bench supply
    resource: "USB0::1::INSTR"
pipeline:
  record: all
vars:
  v: 0
tasks:
  # Configure first.
  - name: Setup
    iter: false
    steps:
      - call: psu.set_voltage
        args:
          voltage: 1.5
          channels: [1, 2]
  - name: Loop
    while: true
    steps:
      - call: psu.measure
        assign: v
      - parallel:
          - sleep_ms: 10
          - compute: "\${v} * 2"
            assign: v
`;

const setVoltage: CommandInfo = {
  name: "set_voltage",
  description: null,
  args: [
    { name: "voltage", type: "float", optional: false, default: null, options: [] },
    { name: "channels", type: "list", optional: false, default: null, options: [] },
  ],
  read: null,
};
const measure: CommandInfo = { name: "measure", description: null, args: [], read: { scalar: "float" } };
const lookup = (instrument: string, command: string) =>
  instrument === "psu" && command === "set_voltage" ? setVoltage : instrument === "psu" && command === "measure" ? measure : null;

const commentedOutline: RecipeOutline = {
  default_iter: true,
  allows_nested_parallel: false,
  teardown_allows_parallel: true,
  variables: ["${v}", "$ITER", "$TASK_IDX", "$ELAPSED_MS"],
  instruments: [
    {
      name: "psu",
      commands: [
        { name: "set_voltage", call: "psu.set_voltage" },
        { name: "measure", call: "psu.measure" },
      ],
    },
  ],
  tasks: [
    { index: 0, iter: false, allows_parallel: true, cross_join: null },
    { index: 1, iter: true, allows_parallel: true, cross_join: null },
  ],
  steps: [
    { path: { task_idx: 0, step_idx: 0 }, kind: "call", instrument: "psu", command: "set_voltage", allows_parallel: false, assigns: [], connect: null, reads: [] },
    {
      path: { task_idx: 1, step_idx: 0 },
      kind: "call",
      instrument: "psu",
      command: "measure",
      allows_parallel: false,
      assigns: [{ field: null, variable: "v", reference: "${v}" }],
      connect: { assign: "v", outputs: [{ field: null, variable: "v", reference: "${v}" }] },
      reads: [],
    },
    { path: { task_idx: 1, step_idx: 1 }, kind: "parallel", instrument: null, command: null, allows_parallel: false, assigns: [], connect: null, reads: [] },
    { path: { task_idx: 1, group_idx: 1, step_idx: 0 }, kind: "sleep", instrument: null, command: null, allows_parallel: false, assigns: [], connect: null, reads: [] },
    {
      path: { task_idx: 1, group_idx: 1, step_idx: 1 },
      kind: "compute",
      instrument: null,
      command: null,
      allows_parallel: false,
      assigns: [{ field: null, variable: "v", reference: "${v}" }],
      connect: { assign: "v", outputs: [{ field: null, variable: "v", reference: "${v}" }] },
      reads: [{ arg: null, variable: "v" }],
    },
  ],
};

describe("the layout", () => {
  test("tasks go left to right, their steps top to bottom, parallel steps side by side, and nothing overlaps", () => {
    const recipe = readRecipe(parseRecipe(commented));
    const layout = layoutRecipe(recipe, commentedOutline, lookup, new Map([["tasks.1.steps.0", ["problem"]]]));
    const node = (id: string) => layout.nodes.find((n) => n.id === id)!;

    const first = node("tasks.1.steps.0");
    const parallel = node("tasks.1.steps.1");
    expect(parallel.position.y).toBeGreaterThanOrEqual(first.position.y + first.height! + sizes.stepGap);
    const left = node("tasks.1.steps.1.parallel.0");
    const right = node("tasks.1.steps.1.parallel.1");
    expect(left.parentId).toBe("tasks.1.steps.1");
    expect(right.position.y).toBe(left.position.y);
    expect(right.position.x).toBeGreaterThanOrEqual(left.position.x + left.width! + sizes.stepGap);
    // Tasks side by side, their headers in a line, with an arrow from one to the next.
    expect(node("tasks.1").position.x).toBeGreaterThanOrEqual(node("tasks.0").width! + sizes.taskGap);
    expect(node("tasks.1").position.y).toBe(node("tasks.0").position.y);
    expect(layout.edges.find((edge) => edge.id === "order:tasks.0")).toMatchObject({ source: "tasks.0", target: "tasks.1", markerEnd: { type: "arrowclosed" } });
    expect(first.data.problems).toEqual(["problem"]);
    // Parents come before their children, as Svelte Flow needs.
    for (const [index, n] of layout.nodes.entries()) {
      if (n.parentId) expect(layout.nodes.findIndex((p) => p.id === n.parentId)).toBeLessThan(index);
    }

    // The call shows a row for each of its command's arguments.
    expect(node("tasks.0.steps.0").height).toBe(sizes.header + 2 * sizes.row + sizes.padding);
    expect(layout.edges.map((edge) => edge.id)).toContain("order:tasks.0");
    expect(layout.edges.find((edge) => edge.class === "variable")).toMatchObject({
      source: "tasks.1.steps.0",
      target: "tasks.1.steps.1.parallel.1",
      targetHandle: "refs",
      label: "v",
    });
  });

  test("a dropped step goes into the innermost list under it, before the steps below it", () => {
    const recipe = readRecipe(parseRecipe(commented));
    const layout = layoutRecipe(recipe, commentedOutline, lookup, new Map());
    const loop = layout.nodes.find((n) => n.id === "tasks.1")!;
    const parallel = layout.nodes.find((n) => n.id === "tasks.1.steps.1")!;
    // Into the loop, above its first step.
    expect(dropTarget(layout, { x: loop.position.x + 30, y: loop.position.y + sizes.groupHeader + 2 })).toEqual({
      list: ["tasks", 1, "steps"],
      index: 0,
      allowsParallel: true,
    });
    // Into the parallel group, after both of its steps.
    const groupX = loop.position.x + parallel.position.x;
    const groupY = loop.position.y + parallel.position.y;
    expect(dropTarget(layout, { x: groupX + parallel.width! - 5, y: groupY + 50 })).toEqual({
      list: ["tasks", 1, "steps", 1, "parallel"],
      index: 2,
      allowsParallel: false,
    });
    // The group itself cannot be dropped into itself.
    expect(dropTarget(layout, { x: groupX + 20, y: groupY + 50 }, ["tasks", 1, "steps", 1])).toEqual({
      list: ["tasks", 1, "steps"],
      index: 1,
      allowsParallel: true,
    });
    expect(dropTarget(layout, { x: -500, y: -500 })).toBeNull();
  });

  test("a task goes among the others by where it is dropped, from left to right", () => {
    const layout = layoutRecipe(readRecipe(parseRecipe(commented)), commentedOutline, lookup, new Map());
    const setup = layout.nodes.find((n) => n.id === "tasks.0")!;
    const loop = layout.nodes.find((n) => n.id === "tasks.1")!;
    // The loop dropped left of the middle of the setup goes first.
    expect(taskIndexAt(layout, "tasks.1", { x: setup.position.x + setup.width! / 2 - 1, y: 500 })).toBe(0);
    expect(taskIndexAt(layout, "tasks.1", { x: setup.position.x + setup.width! / 2 + 1, y: 0 })).toBe(1);
    // The setup dropped right of the middle of the loop goes last.
    expect(taskIndexAt(layout, "tasks.0", { x: loop.position.x + loop.width! / 2 + 1, y: 0 })).toBe(1);
  });

  test("a folded group shows its header and what it hides, not its steps or their links, and takes drops at its end", () => {
    const recipe = readRecipe(parseRecipe(commented));
    const problems = new Map([["tasks.1.steps.1.parallel.1", ["problem"]]]);
    const foldedIds = new Set(["tasks.1.steps.1"]);
    const layout = layoutRecipe(recipe, commentedOutline, lookup, problems, (path) => foldedIds.has(nodeId(path)));
    const ids = layout.nodes.map((n) => n.id);
    expect(ids).toContain("tasks.1.steps.1");
    expect(ids).not.toContain("tasks.1.steps.1.parallel.0");
    const parallel = layout.nodes.find((n) => n.id === "tasks.1.steps.1")!;
    expect(parallel.data.folded).toEqual({ steps: 2, problems: 1 });
    expect(parallel.height).toBe(sizes.groupHeader + sizes.row + sizes.groupPadding);
    // The link went to a step inside the group.
    expect(layout.edges.filter((edge) => edge.class === "variable")).toEqual([]);
    const loop = layout.nodes.find((n) => n.id === "tasks.1")!;
    const inside = { x: loop.position.x + parallel.position.x + 20, y: loop.position.y + parallel.position.y + 20 };
    expect(dropTarget(layout, inside)).toEqual({ list: ["tasks", 1, "steps", 1, "parallel"], index: 2, allowsParallel: false });

    foldedIds.add("tasks.1");
    const loopFolded = layoutRecipe(recipe, commentedOutline, lookup, problems, (path) => foldedIds.has(nodeId(path)));
    expect(loopFolded.nodes.filter((n) => n.parentId === "tasks.1")).toEqual([]);
    expect(loopFolded.nodes.find((n) => n.id === "tasks.1")!.data.folded).toEqual({ steps: 2, problems: 1 });
    // The tasks are still in order.
    expect(loopFolded.edges.map((edge) => edge.id)).toContain("order:tasks.0");
  });

  test("variable links are drawn for the focused nodes and the steps inside them, or all of them", () => {
    const layout = layoutRecipe(readRecipe(parseRecipe(commented)), commentedOutline, lookup, new Map());
    const links = (focused: string[], all = false) => visibleEdges(layout.edges, new Set(focused), all).filter((edge) => edge.class === "variable").length;
    expect(links([])).toBe(0);
    expect(links(["tasks.1.steps.0"])).toBe(1);
    expect(links(["tasks.1.steps.1.parallel.1"])).toBe(1);
    // A group covers its steps.
    expect(links(["tasks.1.steps.1"])).toBe(1);
    expect(links(["tasks.0"])).toBe(0);
    expect(links([], true)).toBe(1);
    // The order is always drawn.
    const order = layout.edges.filter((edge) => edge.class === "order");
    expect(visibleEdges(layout.edges, new Set(), false).filter((edge) => edge.class === "order")).toEqual(order);
  });
});
