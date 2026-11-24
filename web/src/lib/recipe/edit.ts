// Changes the editor makes to a recipe's YAML document. Each changes only
// the nodes it is about, so the rest keeps its comments and formatting.
import { isMap, isScalar as isYamlScalar, isSeq, Scalar, visit, type Document, type Node, YAMLSeq } from "yaml";
import type { ReadShape } from "../protocol.gen";
import { allSteps, type Path, type Recipe, type Step, type Value } from "./model";

/** A new step, as the node library makes it. */
export type NewStep =
  | { kind: "call"; call: string }
  | { kind: "compute" }
  | { kind: "sleep" }
  | { kind: "parallel" };

/**
 * Sets the value at `path`, or removes it when `value` is null or "". A
 * mapping that removing leaves empty, such as `args`, is removed too.
 */
export function setValue(doc: Document, path: Path, value: unknown): void {
  if (value === null || value === undefined || value === "") {
    doc.deleteIn(path);
    const parent = path.slice(0, -1);
    const node = doc.getIn(parent, true);
    if (parent.length > 0 && isMap(node) && node.items.length === 0 && typeof parent.at(-1) === "string") doc.deleteIn(parent);
    return;
  }
  openUp(doc.getIn(path.slice(0, -1), true));
  doc.setIn(path, createValue(doc, value));
}

/**
 * Writes an empty `{}` or `[]` as a block once it gets its first item, as
 * recipes are written by hand; lists of scalars stay flow lists.
 */
function openUp(node: unknown): void {
  if ((isMap(node) || isSeq(node)) && node.flow && node.items.length === 0) node.flow = false;
}

/**
 * The text of a guard or loop condition as YAML: `true` and `false` become
 * booleans, which recipes write for conditions that always or never hold.
 */
export function conditionValue(text: string): string | boolean {
  const trimmed = text.trim();
  if (trimmed === "true") return true;
  if (trimmed === "false") return false;
  return trimmed;
}

/** Inserts `step` at `index` of the step list at `listPath`, which is created when missing. */
export function insertStep(doc: Document, listPath: Path, index: number, step: NewStep): void {
  insertNode(doc, listPath, index, createValue(doc, newStepValue(step)));
}

function newStepValue(step: NewStep): Record<string, unknown> {
  switch (step.kind) {
    case "call":
      return { call: step.call };
    case "compute":
      return { compute: "", assign: "" };
    case "sleep":
      return { sleep_ms: 100 };
    case "parallel":
      return { parallel: [] };
  }
}

/** Moves the step at `from` to `index` of the step list at `toList`, counted before the move. */
export function moveStep(doc: Document, from: Path, toList: Path, index: number): void {
  const fromList = from.slice(0, -1);
  const fromIndex = from.at(-1) as number;
  const source = doc.getIn(fromList, true);
  if (!isSeq(source)) return;
  const [node] = source.items.splice(fromIndex, 1);
  if (node === undefined) return;
  const sameList = fromList.length === toList.length && fromList.every((key, i) => key === toList[i]);
  insertNode(doc, toList, sameList && fromIndex < index ? index - 1 : index, node as Node);
}

/** Removes the step or task at `path`. */
export function remove(doc: Document, path: Path): void {
  doc.deleteIn(path);
}

/** Inserts a task named `name` with no steps at `index`. */
export function insertTask(doc: Document, index: number, name: string): void {
  insertNode(doc, ["tasks"], index, createValue(doc, { name, steps: [] }));
}

export function moveTask(doc: Document, from: number, index: number): void {
  moveStep(doc, ["tasks", from], ["tasks"], index);
}

function insertNode(doc: Document, listPath: Path, index: number, node: Node): void {
  const list = doc.getIn(listPath, true);
  if (isSeq(list)) {
    openUp(list);
    list.items.splice(Math.min(index, list.items.length), 0, node);
    return;
  }
  openUp(doc.getIn(listPath.slice(0, -1), true));
  const seq = new YAMLSeq();
  seq.items.push(node);
  doc.setIn(listPath, seq);
}

/**
 * Makes `arg` of the step at `target` refer to the result of the step at
 * `source`, or to its `field` when the result is an object. A result
 * without a variable gets one, which is declared in `vars` with a value of
 * the result's shape; an object's fields are variables of their own, named
 * `<assign>.<field>` as precompile expects. Returns the variable referred to.
 */
export function connectResult(doc: Document, recipe: Recipe, source: Step, read: ReadShape | null, field: string | null, target: Path, arg: string): string | null {
  if (source.kind !== "call" && source.kind !== "compute") return null;
  let name = source.assign;
  if (!name) {
    name = uniqueName(recipe, source.kind === "call" ? (source.call.split(".")[1] ?? "result") : "result");
    doc.setIn([...source.path, "assign"], name);
  }
  const declared = (variable: string) => recipe.vars.some((v) => v.name === variable) || recipe.consts.some((c) => c.name === variable);
  let variable = name;
  if (read !== null && "object" in read) {
    for (const item of read.object) {
      if (!declared(`${name}.${item.name}`)) declare(doc, `${name}.${item.name}`, zero(item.type));
    }
    const chosen = read.object.find((item) => item.name === field) ?? read.object[0];
    if (!chosen) return null;
    variable = `${name}.${chosen.name}`;
  } else if (!declared(name)) {
    declare(doc, name, initialValue(read));
  }
  setValue(doc, [...target, "args", arg], `\${${variable}}`);
  return variable;
}

/** Declares variable `name` in `vars` with `value`, which may be empty text. */
function declare(doc: Document, name: string, value: Value): void {
  openUp(doc.getIn(["vars"], true));
  doc.setIn(["vars", name], createValue(doc, value));
}

/** A value of the shape of what a command reads, for its variable's declaration. */
function initialValue(read: ReadShape | null): Value {
  if (read === null) return 0;
  if ("list" in read) return read.list.map((type) => zero(type));
  if ("spread" in read) return [zero(read.spread)];
  if ("scalar" in read) return zero(read.scalar);
  return 0;
}

function zero(type: string): string | number | boolean {
  if (type === "string" || type === "raw") return "";
  if (type === "bool") return false;
  return 0;
}

/** `base`, or `base_2`, `base_3`, …: a name no constant, variable or assignment uses yet. */
export function uniqueName(recipe: Recipe, base: string): string {
  const used = new Set([...recipe.consts.map((c) => c.name), ...recipe.vars.map((v) => v.name)]);
  for (const step of allSteps(recipe)) if ((step.kind === "call" || step.kind === "compute") && step.assign) used.add(step.assign);
  if (!used.has(base)) return base;
  for (let n = 2; ; n++) if (!used.has(`${base}_${n}`)) return `${base}_${n}`;
}

/**
 * A YAML node for `value`, written as recipes are written by hand: lists of
 * scalars as flow lists, `[1, 2]`, and variable references in double quotes,
 * `"${v}"`.
 */
function createValue(doc: Document, value: unknown): Node {
  const node = doc.createNode(value) as Node;
  const quote = (scalar: Scalar) => {
    if (typeof scalar.value === "string" && scalar.value.includes("${")) scalar.type = Scalar.QUOTE_DOUBLE;
  };
  const flow = (seq: YAMLSeq) => {
    if (seq.items.every((item) => isYamlScalar(item))) seq.flow = true;
  };
  if (isYamlScalar(node)) quote(node);
  else if (isSeq(node)) flow(node);
  visit(node, { Scalar: (_, scalar) => quote(scalar), Seq: (_, seq) => flow(seq) });
  return node;
}

/** Parses what the user typed into an argument's box as the value the recipe gets. */
export function parseInput(text: string, type: string): Value | null {
  const trimmed = text.trim();
  if (trimmed === "") return null;
  if (type === "list") {
    const items = trimmed.split(",").map((item) => item.trim()).filter((item) => item !== "");
    return items.map((item) => scalarInput(item));
  }
  if (type === "int" || type === "float") return scalarInput(trimmed);
  if (type === "bool" && (trimmed === "true" || trimmed === "false")) return trimmed === "true";
  return trimmed;
}

function scalarInput(text: string): string | number {
  if (/^\$\{/.test(text)) return text;
  const number = Number(text);
  return text !== "" && Number.isFinite(number) ? number : text;
}

/** How a value shows in an argument's box: list items joined with ", ". */
export function formatInput(value: Value | undefined): string {
  if (value === undefined) return "";
  if (Array.isArray(value)) return value.map(String).join(", ");
  return String(value);
}

