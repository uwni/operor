// A recipe as the flowchart shows it, read from its YAML document. The
// document stays the only source (docs/daemon/web-ui-pages.md, 8.3.5): edits
// change the document (edit.ts) and the model is read anew from it, so what
// the editor does not touch keeps its comments, order and formatting.
import { parseDocument, type Document } from "yaml";

/** Where a value is in the document, as `Document.getIn` takes it. */
export type Path = readonly (string | number)[];

export type Scalar = string | number | boolean;
/** An argument's, constant's or variable's value. */
export type Value = Scalar | Scalar[];

export type Step =
  | { kind: "call"; path: Path; call: string; args: Record<string, Value>; assign: string | null; if: string | null }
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

export interface Instrument {
  name: string;
  adapter: string;
  resource: string;
}

export interface Named {
  name: string;
  value: Value;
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
export const printOptions = { flowCollectionPadding: false } as const;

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
    consts: readNamed(root.consts),
    vars: readNamed(root.vars),
    tasks: asList(root.tasks).map((value, index) => readTask(value, ["tasks", index])),
    teardown: readSteps(root.teardown, ["teardown"]),
    pipeline: asRecord(root.pipeline),
    stopWhen: condition(root.stop_when),
    expectedIterations: typeof root.expected_iterations === "number" ? root.expected_iterations : null,
    floatPrecision: typeof root.float_precision === "number" ? root.float_precision : null,
  };
}

function readTask(value: unknown, path: Path): Task {
  const fields = asRecord(value);
  return {
    path,
    name: text(fields.name),
    while: condition(fields.while),
    if: condition(fields.if),
    iter: fields.iter !== false,
    crossJoin: crossJoin(fields.cross_join),
    steps: readSteps(fields.steps, [...path, "steps"]),
  };
}

function crossJoin(value: unknown): Task["crossJoin"] {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  return Object.entries(value).map(([name, values]) => ({ name, values: asList(values).filter(isScalar) }));
}

function readSteps(value: unknown, path: Path): Step[] {
  return asList(value).map((step, index) => readStep(step, [...path, index]));
}

function readStep(value: unknown, path: Path): Step {
  const fields = asRecord(value);
  const guard = condition(fields.if);
  if ("call" in fields) {
    return {
      kind: "call",
      path,
      call: text(fields.call),
      args: readArgs(fields.args),
      assign: typeof fields.assign === "string" ? fields.assign : null,
      if: guard,
    };
  }
  if ("compute" in fields) return { kind: "compute", path, compute: text(fields.compute), assign: text(fields.assign), if: guard };
  if ("sleep_ms" in fields) return { kind: "sleep", path, ms: Number(fields.sleep_ms), if: guard };
  if ("parallel" in fields) return { kind: "parallel", path, steps: readSteps(fields.parallel, [...path, "parallel"]), if: guard };
  return { kind: "invalid", path };
}

function readArgs(value: unknown): Record<string, Value> {
  const args: Record<string, Value> = {};
  for (const [name, arg] of Object.entries(asRecord(value))) {
    const read = readValue(arg);
    if (read !== null) args[name] = read;
  }
  return args;
}

function readNamed(value: unknown): Named[] {
  const named: Named[] = [];
  for (const [name, item] of Object.entries(asRecord(value))) {
    const read = readValue(item);
    if (read !== null) named.push({ name, value: read });
  }
  return named;
}

function readValue(value: unknown): Value | null {
  if (isScalar(value)) return value;
  if (Array.isArray(value) && value.every(isScalar)) return value;
  return null;
}

/**
 * An expression as text. `while: true` is a boolean in YAML, which recipes
 * may write instead of an expression.
 */
function condition(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  return String(value);
}

export function isScalar(value: unknown): value is Scalar {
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
      for (const item of Array.isArray(value) ? value : [value]) {
        if (typeof item === "string") for (const name of variableRefs(item)) refs.push({ arg, name });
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
