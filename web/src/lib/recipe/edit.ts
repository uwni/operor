// Changes the editor makes to a recipe's YAML document. Each changes only
// the nodes it is about, so the rest keeps its comments and formatting.
import { isMap, isNode, isScalar as isYamlScalar, isSeq, Scalar, visit, type Document, type Node, YAMLMap, YAMLSeq } from "yaml";
import { plainScalar } from "../args";
import type { ArgScalar, ArgValue, ConnectOutline, CrossJoinAxisOutline, ReadShape } from "../protocol.gen";
import { allSteps, nodeId, type Path, type Recipe, type Step, type Value } from "./model";

/** A new step, as the node library makes it. */
export type NewStep =
  | { kind: "call"; call: string }
  | { kind: "compute" }
  | { kind: "sleep" }
  | { kind: "parallel" };

/**
 * Sets the value at `path`, a node or a value to make one of, or removes it
 * when `value` is null or "". A mapping that removing leaves empty, such as
 * `args`, is removed too.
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
  doc.setIn(path, isNode(value) ? value : createValue(doc, value));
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

/**
 * Parses `pipeline.record` or `pipeline.echo` input: empty removes the key,
 * `"all"` stays a string, and anything else becomes a trimmed list of names.
 */
export function columnListValue(input: string): string | string[] {
  const text = input.trim();
  if (text === "" || text === "all") return text;
  const names = text
    .split(",")
    .map((name) => name.trim())
    .filter((name) => name !== "");
  return names.length === 0 ? "" : names;
}

/**
 * Updates `pipeline.database`: disabled deletes the key; enabled writes
 * `true` when both `schema` and `prefix` are empty, or `{ schema?, prefix? }`
 * otherwise, keeping comments on untouched sibling keys.
 */
export function setPipelineDatabase(doc: Document, next: { enabled: boolean; schema?: string; prefix?: string }): void {
  if (!next.enabled) {
    setValue(doc, ["pipeline", "database"], null);
    return;
  }
  const schema = (next.schema ?? "").trim();
  const prefix = (next.prefix ?? "").trim();
  if (schema === "" && prefix === "") {
    setValue(doc, ["pipeline", "database"], true);
    return;
  }
  const current = doc.getIn(["pipeline", "database"], true);
  if (!isMap(current)) {
    openUp(doc.getIn(["pipeline"], true));
    const map = new YAMLMap();
    if (schema !== "") map.items.push(doc.createPair("schema", createValue(doc, schema)));
    if (prefix !== "") map.items.push(doc.createPair("prefix", createValue(doc, prefix)));
    doc.setIn(["pipeline", "database"], map);
    return;
  }
  openUp(current);
  if (schema === "") doc.deleteIn(["pipeline", "database", "schema"]);
  else doc.setIn(["pipeline", "database", "schema"], createValue(doc, schema));
  if (prefix === "") doc.deleteIn(["pipeline", "database", "prefix"]);
  else doc.setIn(["pipeline", "database", "prefix"], createValue(doc, prefix));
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

/** Switches a task between `while` and `cross_join` mode (which are mutually exclusive). */
export function setCrossJoin(doc: Document, taskPath: Path, enabled: boolean, initial?: { name: string; values: ArgScalar[] }): void {
  if (!enabled) {
    doc.deleteIn([...taskPath, "cross_join"]);
    return;
  }
  const task = doc.getIn(taskPath, true);
  if (!isMap(task)) return;
  const whileIdx = task.items.findIndex((pair) => pairKey(pair.key) === "while");
  if (whileIdx !== -1) task.items.splice(whileIdx, 1);
  if (isMap(doc.getIn([...taskPath, "cross_join"], true))) return;
  const map = new YAMLMap();
  if (initial) map.items.push(doc.createPair(initial.name, valueNode(doc, { list: initial.values })));
  const stepsIdx = task.items.findIndex((pair) => pairKey(pair.key) === "steps");
  const insertAt = whileIdx !== -1 ? whileIdx : stepsIdx !== -1 ? stepsIdx : task.items.length;
  task.items.splice(insertAt, 0, doc.createPair("cross_join", map));
}

/** Appends a cross-join axis unless one with `name` already exists. */
export function addCrossJoinAxis(doc: Document, taskPath: Path, name: string, values: ArgScalar[]): boolean {
  const cj = doc.getIn([...taskPath, "cross_join"], true);
  if (!isMap(cj)) {
    setCrossJoin(doc, taskPath, true, { name, values });
    return true;
  }
  if (cj.items.some((pair) => pairKey(pair.key) === name)) return false;
  openUp(cj);
  cj.items.push(doc.createPair(name, valueNode(doc, { list: values })));
  return true;
}

/** Renames the axis at `index` in place, preserving its order and values; refuses duplicates. */
export function renameCrossJoinAxis(doc: Document, taskPath: Path, index: number, name: string): boolean {
  const cj = doc.getIn([...taskPath, "cross_join"], true);
  if (!isMap(cj)) return false;
  const pair = cj.items[index];
  if (!pair) return false;
  const trimmed = name.trim();
  if (cj.items.some((other, i) => i !== index && pairKey(other.key) === trimmed)) return false;
  if (isYamlScalar(pair.key)) {
    pair.key.value = trimmed;
    pair.key.type = trimmed === "" || mayReadAsOther(trimmed) ? Scalar.QUOTE_DOUBLE : Scalar.PLAIN;
  } else {
    pair.key = doc.createNode(trimmed);
  }
  return true;
}

/** Replaces the value list of the cross-join axis at `index` as a flow list. */
export function setCrossJoinValues(doc: Document, taskPath: Path, index: number, values: ArgScalar[]): void {
  const cj = doc.getIn([...taskPath, "cross_join"], true);
  if (!isMap(cj) || !cj.items[index]) return;
  cj.items[index]!.value = valueNode(doc, { list: values });
}

/** Removes the cross-join axis at `index`, keeping `cross_join` in place so the task stays in cross-join mode. */
export function removeCrossJoinAxis(doc: Document, taskPath: Path, index: number): void {
  const cj = doc.getIn([...taskPath, "cross_join"], true);
  if (!isMap(cj) || index < 0 || index >= cj.items.length) return;
  cj.items.splice(index, 1);
}

/** First declared scalar variable not yet used as an axis of the task at `taskPath`, or null. */
export function nextCrossJoinAxis(recipe: Recipe | null, taskPath: Path): { name: string; values: ArgScalar[] } | null {
  if (recipe === null) return null;
  const task = recipe.tasks.find((candidate) => nodeId(candidate.path) === nodeId(taskPath));
  const used = new Set((task?.crossJoin ?? []).map((axis) => axis.name));
  const next = recipe.vars.find((entry) => "scalar" in entry.value && !used.has(entry.name));
  return next && "scalar" in next.value ? { name: next.name, values: [next.value.scalar] } : null;
}

/** Makes `arg` of the step at `target` refer to a cross-join `axis`, using its `${...}` reference from precompile's outline. */
export function connectAxis(doc: Document, axis: CrossJoinAxisOutline, target: Path, arg: string): void {
  setValue(doc, [...target, "args", arg], axis.reference);
}

function pairKey(key: unknown): string {
  return String(isYamlScalar(key) ? key.value : key);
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
 * `source`, or to its `field` when the result is an object, using the assign
 * name, variable names and `${...}` references from precompile's outline.
 * Undeclared output variables are declared in `vars` with values of the
 * result's shape. Returns the variable referred to.
 */
export function connectResult(
  doc: Document,
  recipe: Recipe,
  source: Step,
  connect: ConnectOutline | null,
  read: ReadShape | null,
  field: string | null,
  target: Path,
  arg: string,
): string | null {
  if (connect === null || (source.kind !== "call" && source.kind !== "compute")) return null;
  if (!source.assign) doc.setIn([...source.path, "assign"], connect.assign);
  const declared = (variable: string) => recipe.vars.some((v) => v.name === variable) || recipe.consts.some((c) => c.name === variable);
  for (const output of connect.outputs) {
    if (!declared(output.variable)) declare(doc, output.variable, initialValue(read, output.field));
  }
  const chosen = (field === null ? connect.outputs[0] : connect.outputs.find((output) => output.field === field)) ?? connect.outputs[0];
  if (!chosen) return null;
  setValue(doc, [...target, "args", arg], chosen.reference);
  return chosen.variable;
}

/** Declares variable `name` in `vars` with `value`, which may be empty text. */
function declare(doc: Document, name: string, value: Value): void {
  openUp(doc.getIn(["vars"], true));
  doc.setIn(["vars", name], createValue(doc, value));
}

/** A value of the shape of what a command reads, for its variable's declaration. */
function initialValue(read: ReadShape | null, field: string | null): Value {
  if (read === null) return 0;
  if ("object" in read) {
    const item = read.object.find((entry) => entry.name === field);
    return item ? zero(item.type) : 0;
  }
  if ("list" in read) return read.list.map((type) => zero(type));
  if ("spread" in read) return [zero(read.spread)];
  return zero(read.scalar);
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

/**
 * A YAML node for an argument's or variable's value, which a recipe reads
 * back as the same value: a float has a decimal point, and text that could
 * read as something else is in double quotes.
 */
export function valueNode(doc: Document, value: ArgValue): Node {
  const scalars = "list" in value ? value.list : [value.scalar];
  const node = createValue(doc, "list" in value ? scalars.map(jsValue) : jsValue(value.scalar));
  const nodes = isSeq(node) ? node.items : [node];
  scalars.forEach((scalar, index) => {
    const item = nodes[index];
    if (!isYamlScalar(item)) return;
    if ("float" in scalar) item.minFractionDigits = 1;
    if ("string" in scalar && mayReadAsOther(scalar.string)) item.type = Scalar.QUOTE_DOUBLE;
  });
  return node;
}

function jsValue(scalar: ArgScalar): string | number | boolean {
  if ("string" in scalar) return scalar.string;
  if ("int" in scalar) return scalar.int;
  if ("float" in scalar) return scalar.float;
  return scalar.bool;
}

/**
 * Whether precompile could read `text`, written without quotes, as other
 * than text: what YAML's core schema reads as another type, and anything
 * that starts like a number, as precompile also reads forms such as `1_000`
 * as numbers.
 */
function mayReadAsOther(text: string): boolean {
  const read = plainScalar(text);
  return read === null || !("string" in read) || /^[-+.]?[0-9]/.test(text);
}

