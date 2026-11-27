import { describe, expect, test } from "vitest";
import eventLines from "../../../../src/executor/event_lines.json?raw";
import parallelProblem from "../../../../src/executor/parallel_problem.yaml?raw";
import typedArgs from "../../../../src/executor/typed_args.json?raw";
import example from "../../../../test-data/recipes/phase_power.yaml?raw";
import { parseArg } from "../args";
import type { ArgType, ArgValue, CommandInfo, ConnectOutline, Event, RecipeOutline } from "../protocol.gen";
import {
  addCrossJoinAxis,
  columnListValue,
  conditionValue,
  connectAxis,
  connectResult,
  insertStep,
  insertTask,
  moveStep,
  nextCrossJoinAxis,
  remove,
  removeCrossJoinAxis,
  renameCrossJoinAxis,
  setCrossJoin,
  setCrossJoinValues,
  setPipelineDatabase,
  setValue,
  valueNode,
} from "./edit";
import { layoutRecipe, sizes } from "./layout";
import { allSteps, diagnosticNode, formatColumnList, nodeId, parseRecipe, printRecipe, readPipelineDatabase, readRecipe } from "./model";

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
    const connect: ConnectOutline = { assign: "measure", outputs: [{ field: null, variable: "measure", reference: "${measure}" }] };
    const name = connectResult(doc, recipe, source, connect, measure.read, null, ["tasks", 0, "steps", 0], "voltage");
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
    expect(recipe.instruments).toEqual([{ name: "psu", adapter: "psu.yaml", resource: "USB0::1::INSTR", serial: null }]);
    expect(recipe.tasks.map((task) => [task.name, task.iter, task.while])).toEqual([
      ["Setup", false, null],
      ["Loop", null, "true"],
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

  test("reads a task's cross join in its order with typed scalars", () => {
    const recipe = readRecipe(
      parseRecipe("tasks:\n  - name: Sweep\n    cross_join:\n      voltage: [1.0, 2.5]\n      channel: [1, 2, 3]\n    steps: []\n"),
    );
    expect(recipe.tasks[0]!.crossJoin).toEqual([
      { name: "voltage", values: [{ float: 1 }, { float: 2.5 }] },
      { name: "channel", values: [{ int: 1 }, { int: 2 }, { int: 3 }] },
    ]);
    expect(readRecipe(parseRecipe(commented)).tasks[0]!.crossJoin).toBeNull();
  });

  test("reads and updates instrument serial overrides cleanly", () => {
    const doc = parseRecipe("instruments:\n  tc:\n    adapter: tc.yaml\n    resource: \"ASRL1::INSTR\"\n");
    expect(readRecipe(doc).instruments[0]!.serial).toBeNull();

    setValue(doc, ["instruments", "tc", "serial", "baud_rate"], 115200);
    setValue(doc, ["instruments", "tc", "serial", "stop_bits"], 1.5);
    setValue(doc, ["instruments", "tc", "serial", "parity"], "even");
    expect(readRecipe(doc).instruments[0]!.serial).toEqual({
      baudRate: "115200",
      dataBits: "",
      parity: "even",
      stopBits: "1.5",
      flowControl: "",
    });

    setValue(doc, ["instruments", "tc", "serial", "baud_rate"], null);
    setValue(doc, ["instruments", "tc", "serial", "stop_bits"], null);
    setValue(doc, ["instruments", "tc", "serial", "parity"], null);
    expect(readRecipe(doc).instruments[0]!.serial).toBeNull();
    expect(printRecipe(doc)).not.toContain("serial:");
  });

  test("switches task loop mode and edits cross-join axes while keeping order, types and comments", () => {
    const doc = parseRecipe(commented);
    // Switch Loop from while to cross_join: removes while and writes typed flow list before steps.
    setCrossJoin(doc, ["tasks", 1], true, { name: "v", values: [{ float: 0 }] });
    expect(readRecipe(doc).tasks[1]!.while).toBeNull();
    expect(readRecipe(doc).tasks[1]!.crossJoin).toEqual([{ name: "v", values: [{ float: 0 }] }]);
    expect(printRecipe(doc)).toContain("  - name: Loop\n    cross_join:\n      v: [0.0]\n    steps:\n");
    expect(printRecipe(doc)).toContain("# Sweeps the supply.\n");

    // Add a second axis, reject duplicates, rename in place keeping order and values, update values.
    expect(addCrossJoinAxis(doc, ["tasks", 1], "v", [{ int: 1 }])).toBe(false);
    expect(addCrossJoinAxis(doc, ["tasks", 1], "", [])).toBe(true);
    expect(renameCrossJoinAxis(doc, ["tasks", 1], 1, "v")).toBe(false);
    expect(renameCrossJoinAxis(doc, ["tasks", 1], 1, "ch")).toBe(true);
    expect(renameCrossJoinAxis(doc, ["tasks", 1], 0, "voltage")).toBe(true);
    setCrossJoinValues(doc, ["tasks", 1], 0, [{ float: 1 }, { float: 2 }]);
    setCrossJoinValues(doc, ["tasks", 1], 1, [{ int: 1 }, { int: 2 }]);
    expect(readRecipe(doc).tasks[1]!.crossJoin).toEqual([
      { name: "voltage", values: [{ float: 1 }, { float: 2 }] },
      { name: "ch", values: [{ int: 1 }, { int: 2 }] },
    ]);
    expect(printRecipe(doc)).toContain("    cross_join:\n      voltage: [1.0, 2.0]\n      ch: [1, 2]\n");

    // Connect an axis handle to a call step's argument.
    connectAxis(doc, { name: "voltage", count: 2, reference: "${voltage}" }, ["tasks", 0, "steps", 0], "voltage");
    expect(printRecipe(doc)).toContain('          voltage: "${voltage}"\n');

    // Removing every axis keeps cross_join in place; switching back to while deletes cross_join.
    removeCrossJoinAxis(doc, ["tasks", 1], 1);
    removeCrossJoinAxis(doc, ["tasks", 1], 0);
    expect(readRecipe(doc).tasks[1]!.crossJoin).toEqual([]);
    setCrossJoin(doc, ["tasks", 1], false);
    expect(readRecipe(doc).tasks[1]!.crossJoin).toBeNull();
    expect(printRecipe(doc)).not.toContain("cross_join:");

    // nextCrossJoinAxis skips list variables and already-used axes.
    const varsDoc = parseRecipe("vars:\n  xs: [1, 2]\n  v: 0.0\n  ch: 1\ntasks:\n  - name: Sweep\n    cross_join:\n      v: [1.0]\n    steps: []\n");
    expect(nextCrossJoinAxis(readRecipe(varsDoc), ["tasks", 0])).toEqual({ name: "ch", values: [{ int: 1 }] });
    addCrossJoinAxis(varsDoc, ["tasks", 0], "ch", [{ int: 1 }]);
    expect(nextCrossJoinAxis(readRecipe(varsDoc), ["tasks", 0])).toBeNull();
  });

  test("conditions", () => {
    expect(conditionValue(" true ")).toBe(true);
    expect(conditionValue("$ITER < 3")).toBe("$ITER < 3");
  });

  test("pipeline database and column lists toggle cleanly and omit empty fields", () => {
    const doc = parseRecipe(commented);
    expect(readPipelineDatabase(readRecipe(doc).pipeline.database)).toEqual({ enabled: false, schema: "", prefix: "" });

    setPipelineDatabase(doc, { enabled: true });
    expect(printRecipe(doc)).toContain("pipeline:\n  record: all\n  database: true\n");
    expect(readPipelineDatabase(readRecipe(doc).pipeline.database)).toEqual({ enabled: true, schema: "", prefix: "" });

    setPipelineDatabase(doc, { enabled: true, schema: "optical", prefix: "phase_power" });
    expect(printRecipe(doc)).toContain("  database:\n    schema: optical\n    prefix: phase_power\n");
    expect(readPipelineDatabase(readRecipe(doc).pipeline.database)).toEqual({ enabled: true, schema: "optical", prefix: "phase_power" });

    setPipelineDatabase(doc, { enabled: true, schema: "", prefix: "phase_power" });
    expect(printRecipe(doc)).toContain("  database:\n    prefix: phase_power\n");
    expect(printRecipe(doc)).not.toContain("schema:");

    setPipelineDatabase(doc, { enabled: true, schema: "", prefix: "" });
    expect(printRecipe(doc)).toContain("  database: true\n");

    setPipelineDatabase(doc, { enabled: false, schema: "optical" });
    expect(printRecipe(doc)).not.toContain("database:");

    setValue(doc, ["pipeline", "echo"], columnListValue("v, $ITER"));
    expect(formatColumnList(readRecipe(doc).pipeline.echo)).toBe("v, $ITER");
    expect(printRecipe(doc)).toContain("  echo: [v, $ITER]\n");
    setValue(doc, ["pipeline", "echo"], columnListValue(" , "));
    expect(printRecipe(doc)).not.toContain("echo:");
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
    const connect: ConnectOutline = {
      assign: "get_error",
      outputs: [
        { field: "code", variable: "get_error.code", reference: "${get_error.code}" },
        { field: "message", variable: "get_error.message", reference: "${get_error.message}" },
      ],
    };
    connectResult(doc, recipe, recipe.tasks[1]!.steps[2]!, connect, getError.read, "code", ["tasks", 0, "steps", 0], "voltage");
    const after = readRecipe(doc);
    expect(after.vars.map((v) => [v.name, v.value])).toEqual([
      ["v", { scalar: { int: 0 } }],
      ["get_error.code", { scalar: { int: 0 } }],
      ["get_error.message", { scalar: { string: "" } }],
    ]);
    expect(after.tasks[0]!.steps[0]).toMatchObject({ args: { voltage: { scalar: { string: "${get_error.code}" } } } });

    // The field's edge leaves from the field's handle, and the node has a row for each field.
    const afterOutline: RecipeOutline = {
      ...commentedOutline,
      steps: [
        { ...commentedOutline.steps[0]!, reads: [{ arg: "voltage", variable: "get_error.code" }] },
        ...commentedOutline.steps.slice(1),
        {
          path: { task_idx: 1, step_idx: 2 },
          kind: "call",
          instrument: "psu",
          command: "get_error",
          allows_parallel: false,
          assigns: connect.outputs,
          connect,
          reads: [],
        },
      ],
    };
    const layout = layoutRecipe(
      after,
      afterOutline,
      (instrument, command) => (instrument === "psu" && command === "get_error" ? getError : lookup(instrument, command)),
      new Map(),
    );
    expect(layout.edges.find((edge) => edge.label === "get_error.code")).toMatchObject({
      source: "tasks.1.steps.2",
      sourceHandle: "result:code",
      targetHandle: "arg:voltage",
    });
    expect(layout.nodes.find((node) => node.id === "tasks.1.steps.2")!.height).toBe(sizes.header + 3 * sizes.row + sizes.padding);
  });
});
