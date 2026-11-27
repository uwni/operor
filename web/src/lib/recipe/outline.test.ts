// Verifies the flowchart editor against `outline_fixture.json`, whose outlines
// `src/recipe/precompile/outline_test.zig` checks against `precompilePreview`.
// If precompile and the editor ever disagree on any of the six recipe rules,
// one of the two sides fails.
import { describe, expect, test } from "vitest";
import outlineFixture from "../../../../src/recipe/precompile/outline_fixture.json?raw";
import type { CommandInfo, RecipeOutline } from "../protocol.gen";
import { connectAxis, connectResult } from "./edit";
import { dropTarget, groupHeaderHeight, layoutRecipe, sizes, type GroupData, type StepData } from "./layout";
import { diagnosticNode, parseRecipe, readRecipe } from "./model";

interface Fixture {
  recipes: { name: string; valid: boolean; recipe: string; outline: RecipeOutline }[];
}

const fixture = JSON.parse(outlineFixture) as Fixture;

const commands: Record<string, Record<string, CommandInfo>> = {
  psu: {
    set_voltage: {
      name: "set_voltage",
      description: null,
      args: [
        { name: "voltage", type: "float", optional: false, default: null, options: [] },
        { name: "channels", type: "list", optional: false, default: null, options: [] },
      ],
      read: null,
    },
    off: { name: "off", description: null, args: [], read: null },
  },
  dmm: {
    "meas.volt": { name: "meas.volt", description: null, args: [], read: { scalar: "float" } },
    get_error: {
      name: "get_error",
      description: null,
      args: [],
      read: {
        object: [
          { name: "code", type: "int" },
          { name: "message", type: "string" },
        ],
      },
    },
  },
};

const lookup = (instrument: string, command: string) => commands[instrument]?.[command] ?? null;
const caseNamed = (name: string) => fixture.recipes.find((entry) => entry.name === name)!;

describe("shared precompile outline fixture", () => {
  test("all six recipe rules flow from precompile's outline into layout and editing", () => {
    const entry = caseNamed("all_rules");
    const doc = parseRecipe(entry.recipe);
    const recipe = readRecipe(doc);
    const outline = entry.outline;

    // Rule 5: model.ts leaves omitted `iter` null; outline supplies precompile's default.
    expect(recipe.tasks.map((task) => task.iter)).toEqual([false, null]);
    const layout = layoutRecipe(recipe, outline, lookup, new Map());
    const task0 = layout.nodes.find((n) => n.id === "tasks.0")!.data as GroupData;
    const task1 = layout.nodes.find((n) => n.id === "tasks.1")!.data as GroupData;
    expect(task0.outline?.iter).toBe(false);
    expect(task1.outline?.iter).toBe(true);
    expect(task1.defaultIter).toBe(true);

    // Rule 6: cross-join combination count and axis references come from precompile's outline.
    expect(task1.outline?.cross_join).toEqual({
      axes: [
        { name: "voltage", count: 3, reference: "${voltage}" },
        { name: "channel", count: 2, reference: "${channel}" },
      ],
      combinations: 6,
    });

    // Rule 2: dotted command `dmm.meas.volt` resolves through outline's split instrument/command,
    // and library call strings come from outline.instruments.
    const dottedNode = layout.nodes.find((n) => n.id === "tasks.0.steps.0")!.data as StepData;
    expect(dottedNode.command?.name).toBe("meas.volt");
    expect(outline.instruments.find((i) => i.name === "dmm")?.commands.find((c) => c.name === "meas.volt")?.call).toBe("dmm.meas.volt");

    // Rules 1 & 3: object field assigns (`err.code`, `err.message`) and cross-join axes wire to
    // readers parsed by expr (ignoring string literal `"${not_a_var}"` and builtin `$ITER`).
    const varEdges = layout.edges.filter((edge) => edge.class === "variable");
    expect(varEdges).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ source: "tasks.1", sourceHandle: "axis:voltage", target: "tasks.1.steps.2.parallel.1", targetHandle: "arg:voltage", label: "voltage" }),
        expect.objectContaining({ source: "tasks.1", sourceHandle: "axis:channel", target: "tasks.1.steps.2.parallel.1", targetHandle: "arg:channels", label: "channel" }),
        expect.objectContaining({ source: "tasks.1.steps.0", sourceHandle: "result:code", target: "tasks.1.steps.2.parallel.0", targetHandle: "refs", label: "err.code" }),
        expect.objectContaining({ source: "tasks.1.steps.0", sourceHandle: "result:message", target: "tasks.1.steps.2.parallel.0", targetHandle: "refs", label: "err.message" }),
        expect.objectContaining({ source: "tasks.1.steps.0", sourceHandle: "result:code", target: "tasks.1.steps.2.parallel.1", targetHandle: "refs", label: "err.code" }),
      ]),
    );
    expect(varEdges.some((edge) => edge.label === "not_a_var" || edge.label === "$ITER")).toBe(false);

    // Rule 4: parallel nesting permission comes from outline on each drop target,
    // and expanded cross-join tasks offset their steps below the full axis header.
    const sweep = layout.nodes.find((n) => n.id === "tasks.1")!;
    const sweepStep0 = layout.nodes.find((n) => n.id === "tasks.1.steps.0")!;
    const parallel = layout.nodes.find((n) => n.id === "tasks.1.steps.2")!;
    expect(sweepStep0.position.y).toBe(groupHeaderHeight(recipe.tasks[1]!, false));
    expect(dropTarget(layout, { x: sweep.position.x + 20, y: sweep.position.y + sizes.groupHeader + 2 })?.allowsParallel).toBe(true);
    expect(dropTarget(layout, { x: sweep.position.x + parallel.position.x + 20, y: sweep.position.y + parallel.position.y + 40 })?.allowsParallel).toBe(false);

    // Connecting a cross-join axis writes its `${name}` reference from outline.
    connectAxis(doc, task1.outline!.cross_join!.axes[0]!, ["tasks", 0, "steps", 0], "voltage");
    expect(readRecipe(doc).tasks[0]!.steps[0]).toMatchObject({ args: { voltage: { scalar: { string: "${voltage}" } } } });

    // Connecting an unassigned dotted command preserves the full dotted command name (`meas.volt`, not `meas`).
    const dottedConnect = outline.steps.find((s) => diagnosticNode(s.path) === "tasks.0.steps.0")!.connect;
    const assigned = connectResult(doc, recipe, recipe.tasks[0]!.steps[0]!, dottedConnect, commands.dmm!["meas.volt"]!.read, null, ["tasks", 1, "steps", 2, "parallel", 1], "voltage");
    expect(assigned).toBe("meas.volt");
    const afterDotted = readRecipe(doc);
    expect(afterDotted.tasks[0]!.steps[0]).toMatchObject({ assign: "meas.volt" });
    expect(afterDotted.vars).toContainEqual({ name: "meas.volt", value: { scalar: { int: 0 } } });
    expect(afterDotted.tasks[1]!.steps[2]).toMatchObject({
      steps: [expect.anything(), expect.objectContaining({ args: expect.objectContaining({ voltage: { scalar: { string: "${meas.volt}" } } }) })],
    });

    // Connecting an unassigned object command declares `<assign>.<field>` variables from outline.
    const objConnect = outline.steps.find((s) => diagnosticNode(s.path) === "tasks.1.steps.1")!.connect;
    const objVar = connectResult(doc, afterDotted, afterDotted.tasks[1]!.steps[1]!, objConnect, commands.dmm!.get_error!.read, "message", ["tasks", 1, "steps", 2, "parallel", 1], "voltage");
    expect(objVar).toBe("get_error.message");
    const afterObj = readRecipe(doc);
    expect(afterObj.vars).toContainEqual({ name: "get_error.code", value: { scalar: { int: 0 } } });
    expect(afterObj.vars).toContainEqual({ name: "get_error.message", value: { scalar: { string: "" } } });
  });

  test("partial outline from a recipe with fatal diagnostics still lays out commands, edges and nesting rules", () => {
    const entry = caseNamed("partial_with_diagnostics");
    expect(entry.valid).toBe(false);
    const recipe = readRecipe(parseRecipe(entry.recipe));
    const layout = layoutRecipe(recipe, entry.outline, lookup, new Map());

    const call0 = layout.nodes.find((n) => n.id === "tasks.0.steps.0")!.data as StepData;
    expect(call0.command?.name).toBe("get_error");
    expect(call0.outline?.assigns.map((o) => o.reference)).toEqual(["${err.code}", "${err.message}"]);

    const call1 = layout.nodes.find((n) => n.id === "tasks.0.steps.1")!.data as StepData;
    expect(call1.command?.name).toBe("set_voltage");

    // Variable edge from `err.code` still renders even though `err.code` and `missing` are undeclared.
    expect(layout.edges.find((e) => e.class === "variable")).toMatchObject({
      source: "tasks.0.steps.0",
      sourceHandle: "result:code",
      target: "tasks.0.steps.2.parallel.1",
      targetHandle: "refs",
      label: "err.code",
    });

    // Layout degrades cleanly before any preview outline has arrived.
    const beforePreview = layoutRecipe(recipe, null, lookup, new Map());
    expect(beforePreview.nodes.length).toBe(layout.nodes.length);
    expect(beforePreview.edges.filter((e) => e.class === "variable")).toEqual([]);
    expect((beforePreview.nodes.find((n) => n.id === "tasks.0")!.data as GroupData).defaultIter).toBeNull();
  });
});
