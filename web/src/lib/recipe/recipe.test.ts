import { describe, expect, test } from "vitest";
import eventLines from "../../../../src/executor/event_lines.json?raw";
import parallelProblem from "../../../../src/executor/parallel_problem.yaml?raw";
import typedArgs from "../../../../src/executor/typed_args.json?raw";
import example from "../../../../test-data/recipes/phase_power.yaml?raw";
import { parseArg } from "../args";
import type { ArgType, ArgValue, CommandInfo, Event } from "../protocol.gen";
import { connectResult, conditionValue, insertStep, insertTask, moveStep, remove, setValue, valueNode } from "./edit";
import { dropTarget, layoutRecipe, sizes, taskIndexAt, visibleEdges } from "./layout";
import { allSteps, diagnosticNode, nodeId, parseRecipe, printRecipe, readRecipe, variableOf, variableRefs } from "./model";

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
const lookup = (call: string) => (call === "psu.set_voltage" ? setVoltage : call === "psu.measure" ? measure : null);

describe("the document", () => {
  test("the example recipe comes back unchanged", () => {
    const doc = parseRecipe(example);
    expect(doc.errors).toEqual([]);
    expect(printRecipe(doc)).toBe(example);
  });

  test("edits change only what they are about, comments stay", () => {
    const doc = parseRecipe(commented);
    setValue(doc, ["tasks", 0, "steps", 0, "args", "voltage"], 2.5);
    insertStep(doc, ["tasks", 0, "steps"], 1, { kind: "sleep" });
    const out = printRecipe(doc);
    expect(out).toContain("# Sweeps the supply.\n");
    expect(out).toContain("adapter: psu.yaml # the bench supply\n");
    expect(out).toContain("  # Configure first.\n");
    expect(out).toContain("          voltage: 2.5\n          channels: [1, 2]\n      - sleep_ms: 100\n");
    // Everything after the edits is as it was.
    expect(out.slice(out.indexOf("  - name: Loop"))).toBe(commented.slice(commented.indexOf("  - name: Loop")));
  });

  test("removing the last argument removes `args`, and lists are written as flow lists", () => {
    const doc = parseRecipe(commented);
    setValue(doc, ["tasks", 0, "steps", 0, "args", "voltage"], null);
    setValue(doc, ["tasks", 0, "steps", 0, "args", "channels"], [3]);
    expect(printRecipe(doc)).toContain("args:\n          channels: [3]\n");
    setValue(doc, ["tasks", 0, "steps", 0, "args", "channels"], "");
    expect(printRecipe(doc)).toContain("      - call: psu.set_voltage\n  - name: Loop");
  });

  test("steps move within a list and between lists, tasks are inserted and removed", () => {
    const doc = parseRecipe(commented);
    moveStep(doc, ["tasks", 1, "steps", 0], ["tasks", 1, "steps"], 2);
    expect(readRecipe(doc).tasks[1]!.steps.map((step) => step.kind)).toEqual(["parallel", "call"]);
    moveStep(doc, ["tasks", 1, "steps", 1], ["tasks", 0, "steps"], 0);
    expect(readRecipe(doc).tasks[0]!.steps.map((step) => step.kind === "call" && step.call)).toEqual(["psu.measure", "psu.set_voltage"]);
    insertTask(doc, 2, "Cool down");
    remove(doc, ["tasks", 0]);
    expect(readRecipe(doc).tasks.map((task) => task.name)).toEqual(["Loop", "Cool down"]);
    expect(printRecipe(doc)).toContain("  - name: Cool down\n    steps: []\n");
  });

  test("connecting a result declares a variable for it and refers to it", () => {
    const doc = parseRecipe(commented);
    insertStep(doc, ["tasks", 1, "steps"], 2, { kind: "call", call: "psu.measure" });
    const recipe = readRecipe(doc);
    const source = recipe.tasks[1]!.steps[2]!;
    const name = connectResult(doc, recipe, source, measure.read, null, ["tasks", 0, "steps", 0], "voltage");
    expect(name).toBe("measure");
    const after = readRecipe(doc);
    expect(after.vars).toContainEqual({ name: "measure", value: { scalar: { int: 0 } } });
    expect(after.tasks[0]!.steps[0]).toMatchObject({ args: { voltage: { scalar: { string: "${measure}" } } } });
    expect(after.tasks[1]!.steps[2]).toMatchObject({ assign: "measure" });
    // References are quoted, as hand-written recipes quote them.
    expect(printRecipe(doc)).toContain('          voltage: "${measure}"\n');
  });
});

describe("the model", () => {
  test("reads tasks, steps and the sections the side panel edits", () => {
    const recipe = readRecipe(parseRecipe(commented));
    expect(recipe.instruments).toEqual([{ name: "psu", adapter: "psu.yaml", resource: "USB0::1::INSTR" }]);
    expect(recipe.tasks.map((task) => [task.name, task.iter, task.while])).toEqual([
      ["Setup", false, null],
      ["Loop", true, "true"],
    ]);
    const parallel = recipe.tasks[1]!.steps[1]!;
    expect(parallel.kind).toBe("parallel");
    expect(allSteps(recipe).map((step) => step.path.join("."))).toEqual([
      "tasks.0.steps.0",
      "tasks.1.steps.0",
      "tasks.1.steps.1",
      "tasks.1.steps.1.parallel.0",
      "tasks.1.steps.1.parallel.1",
    ]);
  });

  test("reads a task's cross join in its order", () => {
    const recipe = readRecipe(parseRecipe("tasks:\n  - name: Sweep\n    cross_join:\n      voltage: [1.0, 2.5]\n      channel: [1, 2, 3]\n    steps: []\n"));
    expect(recipe.tasks[0]!.crossJoin).toEqual([
      { name: "voltage", values: [1, 2.5] },
      { name: "channel", values: [1, 2, 3] },
    ]);
    expect(readRecipe(parseRecipe(commented)).tasks[0]!.crossJoin).toBeNull();
  });

  test("variable references and conditions", () => {
    expect(variableRefs("${a} + ${b} - ${a}")).toEqual(["a", "b"]);
    expect(variableOf("${v}")).toBe("v");
    expect(variableOf("x${v}")).toBeNull();
    expect(conditionValue(" true ")).toBe(true);
    expect(conditionValue("$ITER < 3")).toBe("$ITER < 3");
  });

  test("arguments are written as the panel sends what was typed, and read back with their types", () => {
    // src/executor/InstrumentSession.zig checks that precompile reads `yaml` as session.call reads `value`.
    const cases = JSON.parse(typedArgs) as { type: ArgType; text: string; value: ArgValue; yaml: string }[];
    for (const { type, text, value, yaml } of cases) {
      expect(parseArg(text, { name: "x", type })).toEqual(value);
      const doc = parseRecipe("tasks:\n  - name: t\n    steps:\n      - call: psu.x\n");
      setValue(doc, ["tasks", 0, "steps", 0, "args", "x"], valueNode(doc, value));
      expect(printRecipe(doc)).toContain(`args:\n          x: ${yaml}\n`);
      const step = (written: string) => readRecipe(parseRecipe(written)).tasks[0]!.steps[0]!;
      expect(readRecipe(doc).tasks[0]!.steps[0]).toMatchObject({ args: { x: value } });
      expect(step(printRecipe(doc))).toMatchObject({ args: { x: value } });
    }
  });
});

describe("problems", () => {
  test("are put on the node of the task, the teardown or the step they are in", () => {
    expect(diagnosticNode(undefined)).toBeNull();
    expect(diagnosticNode({ instrument_name: "psu" })).toBeNull();
    expect(diagnosticNode({ task_idx: 1 })).toBe("tasks.1");
    expect(diagnosticNode({ task_idx: 1, step_idx: 2 })).toBe("tasks.1.steps.2");
    expect(diagnosticNode({ teardown: true })).toBe("teardown");
    expect(diagnosticNode({ teardown: true, step_idx: 0 })).toBe("teardown.0");
    expect(diagnosticNode({ teardown: true, step_idx: 0, group_idx: 1 })).toBe("teardown.1.parallel.0");
  });

  test("inside a parallel step are put on the step inside it", () => {
    // The problem precompile reports for the recipe, as src/executor/setup_test.zig checks.
    const events = (JSON.parse(eventLines) as { event: Event }[]).map(({ event }) => event);
    const problem = events.find((event) => event.type === "diagnostic" && event.data.file_path === "parallel_problem.yaml");
    if (problem?.type !== "diagnostic") throw new Error("event_lines.json has no problem of parallel_problem.yaml");
    const node = diagnosticNode(problem.data.item.context);
    expect(node).toBe("tasks.1.steps.2.parallel.1");
    const step = allSteps(readRecipe(parseRecipe(parallelProblem))).find((candidate) => nodeId(candidate.path) === node);
    expect(step).toMatchObject({ kind: "compute", compute: "1 / 0" });
  });
});

describe("the layout", () => {
  test("tasks go left to right, their steps top to bottom, parallel steps side by side, and nothing overlaps", () => {
    const recipe = readRecipe(parseRecipe(commented));
    const layout = layoutRecipe(recipe, lookup, new Map([["tasks.1.steps.0", ["problem"]]]));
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
    const layout = layoutRecipe(recipe, lookup, new Map());
    const loop = layout.nodes.find((n) => n.id === "tasks.1")!;
    const parallel = layout.nodes.find((n) => n.id === "tasks.1.steps.1")!;
    // Into the loop, above its first step.
    expect(dropTarget(layout, { x: loop.position.x + 30, y: loop.position.y + sizes.groupHeader + 2 })).toEqual({ list: ["tasks", 1, "steps"], index: 0 });
    // Into the parallel group, after both of its steps.
    const groupX = loop.position.x + parallel.position.x;
    const groupY = loop.position.y + parallel.position.y;
    expect(dropTarget(layout, { x: groupX + parallel.width! - 5, y: groupY + 50 })).toEqual({ list: ["tasks", 1, "steps", 1, "parallel"], index: 2 });
    // The group itself cannot be dropped into itself.
    expect(dropTarget(layout, { x: groupX + 20, y: groupY + 50 }, ["tasks", 1, "steps", 1])).toEqual({ list: ["tasks", 1, "steps"], index: 1 });
    expect(dropTarget(layout, { x: -500, y: -500 })).toBeNull();
  });

  test("a task goes among the others by where it is dropped, from left to right", () => {
    const layout = layoutRecipe(readRecipe(parseRecipe(commented)), lookup, new Map());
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
    const layout = layoutRecipe(recipe, lookup, problems, (path) => foldedIds.has(nodeId(path)));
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
    expect(dropTarget(layout, inside)).toEqual({ list: ["tasks", 1, "steps", 1, "parallel"], index: 2 });

    foldedIds.add("tasks.1");
    const loopFolded = layoutRecipe(recipe, lookup, problems, (path) => foldedIds.has(nodeId(path)));
    expect(loopFolded.nodes.filter((n) => n.parentId === "tasks.1")).toEqual([]);
    expect(loopFolded.nodes.find((n) => n.id === "tasks.1")!.data.folded).toEqual({ steps: 2, problems: 1 });
    // The tasks are still in order.
    expect(loopFolded.edges.map((edge) => edge.id)).toContain("order:tasks.0");
  });

  test("variable links are drawn for the focused nodes and the steps inside them, or all of them", () => {
    const layout = layoutRecipe(readRecipe(parseRecipe(commented)), lookup, new Map());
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

describe("a new recipe", () => {
  test("empty sections become blocks when they get their first item", () => {
    const doc = parseRecipe("instruments: {}\npipeline:\n  record: all\ntasks: []\n");
    setValue(doc, ["instruments", "psu"], { adapter: "psu.yaml", resource: "" });
    insertTask(doc, 0, "Task 1");
    insertStep(doc, ["tasks", 0, "steps"], 0, { kind: "call", call: "psu.set_voltage" });
    setValue(doc, ["tasks", 0, "steps", 0, "args", "channels"], [1, 2]);
    expect(printRecipe(doc)).toBe(
      'instruments:\n  psu:\n    adapter: psu.yaml\n    resource: ""\npipeline:\n  record: all\ntasks:\n  - name: Task 1\n    steps:\n      - call: psu.set_voltage\n        args:\n          channels: [1, 2]\n',
    );
  });
});

describe("object results", () => {
  const getError: CommandInfo = {
    name: "get_error",
    description: null,
    args: [],
    read: { object: [{ name: "code", type: "int" }, { name: "message", type: "string" }] },
  };

  test("connecting a field declares a variable for each field, not for the result", () => {
    const doc = parseRecipe(commented);
    insertStep(doc, ["tasks", 1, "steps"], 2, { kind: "call", call: "psu.get_error" });
    const recipe = readRecipe(doc);
    connectResult(doc, recipe, recipe.tasks[1]!.steps[2]!, getError.read, "code", ["tasks", 0, "steps", 0], "voltage");
    const after = readRecipe(doc);
    expect(after.vars.map((v) => [v.name, v.value])).toEqual([
      ["v", { scalar: { int: 0 } }],
      ["get_error.code", { scalar: { int: 0 } }],
      ["get_error.message", { scalar: { string: "" } }],
    ]);
    expect(after.tasks[0]!.steps[0]).toMatchObject({ args: { voltage: { scalar: { string: "${get_error.code}" } } } });
    expect(variableRefs("${get_error.code} + 1")).toEqual(["get_error.code"]);

    // The field's edge leaves from the field's handle, and the node has a row for each field.
    const layout = layoutRecipe(after, (call) => (call === "psu.get_error" ? getError : lookup(call)), new Map());
    expect(layout.edges.find((edge) => edge.label === "get_error.code")).toMatchObject({ source: "tasks.1.steps.2", sourceHandle: "result:code", targetHandle: "arg:voltage" });
    expect(layout.nodes.find((node) => node.id === "tasks.1.steps.2")!.height).toBe(sizes.header + 3 * sizes.row + sizes.padding);
  });
});
