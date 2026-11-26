// A recipe as the flowchart shows it, read from its YAML document. The
// document stays the only source (docs/daemon/web-ui-pages.md, 8.3.5): edits
// change the document (edit.ts) and the model is read anew from it, so what
// the editor does not touch keeps its comments, order and formatting.
import { isMap, isScalar as isYamlScalar, isSeq, parseDocument, type Document, type Scalar as YamlScalar } from "yaml";
import { plainScalar } from "../args";
import type { ArgScalar, ArgValue, Context } from "../protocol.gen";

/** Where a value is in the document, as `Document.getIn` takes it. */
export type Path = readonly (string | number)[];

type Scalar = string | number | boolean;
/** A value as JavaScript has it, without telling ints from floats. */
export type Value = Scalar | Scalar[];

export type Step =
  | { kind: "call"; path: Path; call: string; args: Record<string, ArgValue>; assign: string | null; if: string | null }
  | { kind: "compute"; path: Path; compute: string; assign: string; if: string | null }
  | { kind: "sleep"; path: Path; ms: number; if: string | null }
  | { kind: "parallel"; path: Path; steps: Step[]; if: string | null }
  /** A step the editor cannot show; precompile says what is wrong with it. */
  | { kind: "invalid"; path: Path };

export interface Task {
  path: Path;
  name: string;
  while: string | null;
  if: string | null;
  /** False for setup tasks, which do not count as iterations. */
  iter: boolean;
  /** The variables of its `cross_join` and their values, in order; null without one. */
  crossJoin: { name: string; values: Scalar[] }[] | null;
  steps: Step[];
}

interface Instrument {
  name: string;
  adapter: string;
  resource: string;
}

interface Named {
  name: string;
  value: ArgValue;
}

export interface Recipe {
  instruments: Instrument[];
  consts: Named[];
  vars: Named[];
  tasks: Task[];
  teardown: Step[];
  /** The fields of `pipeline` as written. */
  pipeline: Record<string, unknown>;
  stopWhen: string | null;
  expectedIterations: number | null;
  floatPrecision: number | null;
}

/**
 * How the document is written back: flow lists like `[1, 2]` without the
 * padding the library adds by default, as recipes are written by hand.
 */
const printOptions = { flowCollectionPadding: false } as const;

export function parseRecipe(text: string): Document {
  return parseDocument(text);
}

export function printRecipe(doc: Document): string {
  return doc.toString(printOptions);
}

/** The recipe in `doc`, which must have no errors. */
export function readRecipe(doc: Document): Recipe {
  const root = asRecord(doc.toJS());
  return {
    instruments: Object.entries(asRecord(root.instruments)).map(([name, value]) => {
      const fields = asRecord(value);
      return { name, adapter: text(fields.adapter), resource: text(fields.resource) };
    }),
    consts: readNamed(doc.get("consts", true)),
    vars: readNamed(doc.get("vars", true)),
    tasks: asList(root.tasks).map((value, index) => readTask(doc, value, ["tasks", index])),
    teardown: readSteps(doc, root.teardown, ["teardown"]),
    pipeline: asRecord(root.pipeline),
    stopWhen: condition(root.stop_when),
    expectedIterations: typeof root.expected_iterations === "number" ? root.expected_iterations : null,
    floatPrecision: typeof root.float_precision === "number" ? root.float_precision : null,
  };
}

function readTask(doc: Document, value: unknown, path: Path): Task {
  const fields = asRecord(value);
  return {
    path,
    name: text(fields.name),
    while: condition(fields.while),
    if: condition(fields.if),
    iter: fields.iter !== false,
    crossJoin: crossJoin(fields.cross_join),
    steps: readSteps(doc, fields.steps, [...path, "steps"]),
  };
}

function crossJoin(value: unknown): Task["crossJoin"] {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  return Object.entries(value).map(([name, values]) => ({ name, values: asList(values).filter(isScalar) }));
}

function readSteps(doc: Document, value: unknown, path: Path): Step[] {
  return asList(value).map((step, index) => readStep(doc, step, [...path, index]));
}

function readStep(doc: Document, value: unknown, path: Path): Step {
  const fields = asRecord(value);
  const guard = condition(fields.if);
  if ("call" in fields) {
    return {
      kind: "call",
      path,
      call: text(fields.call),
      args: Object.fromEntries(readNamed(doc.getIn([...path, "args"], true)).map((arg) => [arg.name, arg.value])),
      assign: typeof fields.assign === "string" ? fields.assign : null,
      if: guard,
    };
  }
  if ("compute" in fields) return { kind: "compute", path, compute: text(fields.compute), assign: text(fields.assign), if: guard };
  if ("sleep_ms" in fields) return { kind: "sleep", path, ms: Number(fields.sleep_ms), if: guard };
  if ("parallel" in fields) return { kind: "parallel", path, steps: readSteps(doc, fields.parallel, [...path, "parallel"]), if: guard };
  return { kind: "invalid", path };
}

/** The values of the mapping `node`, by name, as a recipe reads them; other values are left out. */
function readNamed(node: unknown): Named[] {
  const named: Named[] = [];
  if (!isMap(node)) return named;
  for (const pair of node.items) {
    const value = readValue(pair.value);
    if (value !== null) named.push({ name: String(isYamlScalar(pair.key) ? pair.key.value : pair.key), value });
  }
  return named;
}

/** A scalar or a list of scalars, with its types as a recipe reads them. */
function readValue(node: unknown): ArgValue | null {
  if (isYamlScalar(node)) {
    const scalar = readScalar(node);
    return scalar === null ? null : { scalar };
  }
  if (!isSeq(node)) return null;
  const items: ArgScalar[] = [];
  for (const item of node.items) {
    const scalar = isYamlScalar(item) ? readScalar(item) : null;
    if (scalar === null) return null;
    items.push(scalar);
  }
  return { list: items };
}

function readScalar(node: YamlScalar): ArgScalar | null {
  const value: unknown = node.value;
  if (typeof value === "string") return { string: value };
  if (typeof value === "boolean") return { bool: value };
  if (typeof value !== "number") return null;
  // An int or a float as it is written. The nodes the editor makes have no
  // source, but its floats have fraction digits (edit.ts, `valueNode`).
  const read = node.source === undefined ? null : plainScalar(node.source);
  const float = read !== null ? !("int" in read) : (node.minFractionDigits ?? 0) > 0 || !Number.isInteger(value);
  return float ? { float: value } : { int: value };
}

/**
 * An expression as text. `while: true` is a boolean in YAML, which recipes
 * may write instead of an expression.
 */
function condition(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  return String(value);
}

function isScalar(value: unknown): value is Scalar {
  return typeof value === "string" || typeof value === "number" || typeof value === "boolean";
}

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : {};
}

function asList(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function text(value: unknown): string {
  return value === undefined || value === null ? "" : String(value);
}

/**
 * Names of the variables `text` refers to as `${name}`, in order, once each.
 * A name is everything up to the brace, as expressions read it, so the
 * fields of an object result, `${error.code}`, are names too.
 */
export function variableRefs(text: string): string[] {
  const names = new Set<string>();
  for (const match of text.matchAll(/\$\{([^}]+)\}/g)) names.add(match[1]!);
  return [...names];
}

/** The variable a value refers to when it is exactly `${name}`, which recipes take as a reference, not text. */
export function variableOf(value: Value | undefined): string | null {
  if (typeof value !== "string") return null;
  return /^\$\{([^}]+)\}$/.exec(value)?.[1] ?? null;
}

/** Every step of the recipe, the steps inside `parallel` included, in the order they run. */
export function allSteps(recipe: Recipe): Step[] {
  const steps: Step[] = [];
  const add = (list: Step[]) => {
    for (const step of list) {
      steps.push(step);
      if (step.kind === "parallel") add(step.steps);
    }
  };
  for (const task of recipe.tasks) add(task.steps);
  add(recipe.teardown);
  return steps;
}

/** The variables a step reads: in its arguments, expression and guard. */
export function stepRefs(step: Step): { arg: string | null; name: string }[] {
  const refs: { arg: string | null; name: string }[] = [];
  if (step.kind === "call") {
    for (const [arg, value] of Object.entries(step.args)) {
      for (const item of "list" in value ? value.list : [value.scalar]) {
        if ("string" in item) for (const name of variableRefs(item.string)) refs.push({ arg, name });
      }
    }
  }
  if (step.kind === "compute") for (const name of variableRefs(step.compute)) refs.push({ arg: null, name });
  if (step.kind !== "invalid" && step.if !== null) for (const name of variableRefs(step.if)) refs.push({ arg: null, name });
  return refs;
}

/** The node ID of what is at `path`, e.g. "tasks.0.steps.2". */
export function nodeId(path: Path): string {
  return path.join(".");
}

/**
 * The node a diagnostic is about, by where in the recipe its context says
 * it is: a task or the teardown, or a step of it, which may be inside a
 * parallel step ("tasks.1.steps.2.parallel.0"). Null when it is about none.
 */
export function diagnosticNode(context: Context | undefined): string | null {
  let owner: Path;
  let steps: Path;
  if (context?.teardown) {
    owner = steps = ["teardown"];
  } else if (context?.task_idx != null) {
    owner = ["tasks", context.task_idx];
    steps = [...owner, "steps"];
  } else return null;
  if (context.step_idx == null) return nodeId(owner);
  if (context.group_idx != null) steps = [...steps, context.group_idx, "parallel"];
  return nodeId([...steps, context.step_idx]);
}
