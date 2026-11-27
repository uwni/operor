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

export interface CrossJoinAxis {
  name: string;
  values: ArgScalar[];
}

export interface Task {
  path: Path;
  name: string;
  while: string | null;
  if: string | null;
  /** Written value of `iter`, or null when omitted (precompile supplies the default). */
  iter: boolean | null;
  /** The variables of its `cross_join` and their typed values, in order; null without one. */
  crossJoin: CrossJoinAxis[] | null;
  steps: Step[];
}

export interface InstrumentSerial {
  baudRate: string;
  dataBits: string;
  parity: string;
  stopBits: string;
  flowControl: string;
}

interface Instrument {
  name: string;
  adapter: string;
  resource: string;
  serial: InstrumentSerial | null;
}

interface Named {
  name: string;
  value: ArgValue;
}

export interface PipelineDatabase {
  enabled: boolean;
  schema: string;
  prefix: string;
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

/** Reads `pipeline.database` (`true`, `false`, `{ schema?, prefix? }`, or omitted). */
export function readPipelineDatabase(value: unknown): PipelineDatabase {
  if (value === true) return { enabled: true, schema: "", prefix: "" };
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    const rec = value as Record<string, unknown>;
    return { enabled: true, schema: text(rec.schema), prefix: text(rec.prefix) };
  }
  return { enabled: false, schema: "", prefix: "" };
}

/** Formats `pipeline.record` or `pipeline.echo` (`"all"`, list of names, or omitted) for text editing. */
export function formatColumnList(value: unknown): string {
  return Array.isArray(value) ? value.join(", ") : value === undefined || value === null ? "" : String(value);
}

/** The recipe in `doc`, which must have no errors. */
export function readRecipe(doc: Document): Recipe {
  const root = asRecord(doc.toJS());
  return {
    instruments: Object.entries(asRecord(root.instruments)).map(([name, value]) => {
      const fields = asRecord(value);
      return { name, adapter: text(fields.adapter), resource: text(fields.resource), serial: readInstrumentSerial(fields.serial) };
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

function readInstrumentSerial(value: unknown): InstrumentSerial | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  const rec = value as Record<string, unknown>;
  return {
    baudRate: text(rec.baud_rate),
    dataBits: text(rec.data_bits),
    parity: text(rec.parity),
    stopBits: text(rec.stop_bits),
    flowControl: text(rec.flow_control),
  };
}

function readTask(doc: Document, value: unknown, path: Path): Task {
  const fields = asRecord(value);
  return {
    path,
    name: text(fields.name),
    while: condition(fields.while),
    if: condition(fields.if),
    iter: typeof fields.iter === "boolean" ? fields.iter : null,
    crossJoin: readCrossJoin(doc.getIn([...path, "cross_join"], true)),
    steps: readSteps(doc, fields.steps, [...path, "steps"]),
  };
}

function readCrossJoin(node: unknown): CrossJoinAxis[] | null {
  if (!isMap(node)) return null;
  const axes: CrossJoinAxis[] = [];
  for (const pair of node.items) {
    const values: ArgScalar[] = [];
    if (isSeq(pair.value)) {
      for (const item of pair.value.items) {
        const scalar = isYamlScalar(item) ? readScalar(item) : null;
        if (scalar !== null) values.push(scalar);
      }
    }
    axes.push({ name: mapKey(pair.key), values });
  }
  return axes;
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
    if (value !== null) named.push({ name: mapKey(pair.key), value });
  }
  return named;
}

function mapKey(key: unknown): string {
  return String(isYamlScalar(key) ? key.value : key);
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

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : {};
}

function asList(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function text(value: unknown): string {
  return value === undefined || value === null ? "" : String(value);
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

/** The node ID of what is at `path`, e.g. "tasks.0.steps.2". */
export function nodeId(path: Path): string {
  return path.join(".");
}

/** The path of node `id`, e.g. "tasks.0.steps.2" → ["tasks", 0, "steps", 2]. */
export function pathOf(id: string): Path {
  return id.split(".").map((key) => (/^\d+$/.test(key) ? Number(key) : key));
}

export function comparePaths(a: Path, b: Path): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const x = a[i]!;
    const y = b[i]!;
    if (x === y) continue;
    if (typeof x === "number" && typeof y === "number") return x - y;
    return String(x) < String(y) ? -1 : 1;
  }
  return a.length - b.length;
}

/**
 * The node a diagnostic or outline step path is about, by where in the recipe
 * its indices say it is: a task or the teardown, or a step of it, which may be
 * inside a parallel step ("tasks.1.steps.2.parallel.0"). Null when about none.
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
