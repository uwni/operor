// A panel's layout (docs/daemon/web-ui-pages.md, 8.3.6): which commands of
// the adapter it shows, in which order and how. It is kept next to the
// adapter in `<adapter>.panel.json`, which instruments of the same model
// share; without one, the layout comes from the adapter.
import type { AdapterInfo, ArgInfo, ArgType, CommandInfo, ValueType } from "../protocol.gen";
import { initialInput, type ArgInput } from "./values";

/** How a reading shows its value. */
const readingStyles = ["digital", "segments", "gauge", "bar", "trend", "light", "text"] as const;
export type ReadingStyle = (typeof readingStyles)[number];

/** How a control's argument is entered. */
const inputStyles = ["number", "slider", "switch", "select", "segments", "text"] as const;
export type InputStyle = (typeof inputStyles)[number];

/**
 * Sends a command that reads nothing, with the arguments its inputs hold.
 * What they hold is not part of the layout: they start with the adapter's
 * defaults.
 */
export interface Control {
  kind: "control";
  command: string;
  /** Shown instead of the command's name. */
  label: string;
  /** How each argument is entered; left out: as its type suggests. */
  inputs: Record<string, InputStyle>;
  /** The range of each slider, by argument. */
  ranges: Record<string, { min: number; max: number; step: number }>;
}

/** Shows what a command reads. */
export interface Reading {
  kind: "reading";
  command: string;
  label: string;
  /** The arguments that every read sends, e.g. a channel. */
  values: Record<string, ArgInput>;
  style: ReadingStyle;
  /** The part of a list or object it shows (`partsOf`); null shows all. */
  part: string | null;
  unit: string;
  /** The scale of gauges, bars and trends. */
  min: number | null;
  max: number | null;
  /** Values below `low` or above `high` are alarms. */
  low: number | null;
  high: number | null;
  /** Decimals; null shows up to 6 significant digits. */
  digits: number | null;
  /** Milliseconds between reads; 0 reads only when asked. */
  interval: number;
}

/** Commands the adapter does not have: `session.write`, `read` and `query`. */
interface RawConsole {
  kind: "raw";
}

export type Widget = Control | Reading | RawConsole;

interface PanelLayout {
  widgets: Widget[];
}

/** How often a reading reads once it is set to read by itself. */
export const defaultInterval = 1000;

/**
 * The file that keeps the layout for instruments with `adapter`, named with
 * `suffix`, the one `operor web` gives (`panel_suffix` in /api/info): e.g.
 * `psu.panel.json` for `psu.yaml`.
 */
export function panelFileName(adapter: string, suffix: string): string {
  return `${adapter.replace(/\.[^.]*$/, "")}${suffix}`;
}

/**
 * The layout of a panel without a file: the controls first, then the
 * readings, numbers in digits, and the raw commands last. Readings read
 * when asked, since an adapter can have many.
 */
export function generateLayout(adapter: AdapterInfo): PanelLayout {
  const controls = adapter.commands.filter((command) => command.read === null);
  const readings = adapter.commands.filter((command) => command.read !== null);
  return { widgets: [...controls.map(newWidget), ...readings.map(newWidget), { kind: "raw" }] };
}

/** What the inputs for the command's arguments start with, by argument. */
export function initialInputs(command: CommandInfo): Record<string, ArgInput> {
  return Object.fromEntries(command.args.map((arg) => [arg.name, initialInput(arg)]));
}

/** A widget for `command` as the generated layout has it. */
export function newWidget(command: CommandInfo): Control | Reading {
  if (command.read === null) return { kind: "control", command: command.name, label: "", inputs: {}, ranges: {} };
  return {
    kind: "reading",
    command: command.name,
    label: "",
    values: initialInputs(command),
    style: stylesFor(shownType(command, null))[0],
    part: null,
    unit: "",
    min: null,
    max: null,
    low: null,
    high: null,
    digits: null,
    interval: 0,
  };
}

/**
 * The type of what a reading of `command` shows: the value's, or that of
 * the `part` of a list or object it shows; null when it shows all parts.
 */
export function shownType(command: CommandInfo, part: string | null): ValueType | null {
  const read = command.read;
  if (read === null) return null;
  if ("scalar" in read) return read.scalar;
  if (part === null) return null;
  if ("list" in read) return read.list[Number(part)] ?? null;
  if ("spread" in read) return read.spread;
  return read.object.find((field) => field.name === part)?.type ?? null;
}

/** The styles a reading of a value of `type` can have, the one it starts with first; null: all parts, as text. */
export function stylesFor(type: ValueType | null): readonly [ReadingStyle, ...ReadingStyle[]] {
  if (type === "float" || type === "int") return readingStyles;
  if (type === "bool") return ["light", "text"];
  return ["text"];
}

/** The ways an argument of `type` can be entered, the usual one first. */
export function inputsFor(type: ArgType): readonly [InputStyle, ...InputStyle[]] {
  switch (type) {
    case "bool":
      return ["switch"];
    case "option":
      return ["segments", "select"];
    case "int":
    case "float":
      return ["number", "slider"];
    default:
      return ["text"];
  }
}

/** How an argument is entered unless its control says otherwise: the usual way, but options that segments do not fit in a list. */
export function defaultInput(arg: ArgInfo): InputStyle {
  if (arg.type === "option" && arg.options.length > 4) return "select";
  return inputsFor(arg.type)[0];
}

/** The commands of the adapter that no widget shows, in the adapter's order. */
export function unplaced(layout: PanelLayout, adapter: AdapterInfo): CommandInfo[] {
  const placed = new Set(layout.widgets.map((widget) => (widget.kind === "raw" ? "" : widget.command)));
  return adapter.commands.filter((command) => !placed.has(command.name));
}

/** The layout as its file keeps it. */
export function printLayout(layout: PanelLayout): string {
  return `${JSON.stringify(layout, null, 2)}\n`;
}

/**
 * Reads a panel file of `adapter`'s instruments. Fields it does not have
 * take the generated layout's values, so that files written by hand or by
 * older pages work; a style or input that the type of the value or argument
 * does not allow, such as one this page does not know, is the type's
 * default. Throws when the file is not a layout at all.
 */
export function parseLayout(text: string, adapter: AdapterInfo): PanelLayout {
  const data: unknown = JSON.parse(text);
  if (!isObject(data) || !Array.isArray(data.widgets)) throw new Error("the file has no list of widgets");
  return { widgets: data.widgets.filter(isObject).map((widget) => readWidget(widget, adapter)).filter((widget) => widget !== null) };
}

function readWidget(data: Record<string, unknown>, adapter: AdapterInfo): Widget | null {
  if (data.kind === "raw") return { kind: "raw" };
  if (typeof data.command !== "string") return null;
  const label = typeof data.label === "string" ? data.label : "";
  // A command the adapter does not have any more has no types, so it keeps only the defaults.
  const command = adapter.commands.find((found) => found.name === data.command);
  if (data.kind === "control") {
    const allows = (name: string, value: unknown) => {
      const arg = command?.args.find((found) => found.name === name);
      return arg !== undefined && inputsFor(arg.type).includes(value as InputStyle);
    };
    return {
      kind: "control",
      command: data.command,
      label,
      inputs: isObject(data.inputs) ? filterValues(data.inputs, (value, name) => allows(name, value)) : {},
      ranges: isObject(data.ranges) ? filterValues(data.ranges, isRange) : {},
    };
  }
  if (data.kind !== "reading") return null;
  const part = typeof data.part === "string" ? data.part : null;
  const styles = stylesFor(command ? shownType(command, part) : null);
  return {
    kind: "reading",
    command: data.command,
    label,
    values: isObject(data.values) ? filterValues<ArgInput>(data.values, (value) => typeof value === "string" || typeof value === "boolean") : {},
    style: styles.includes(data.style as ReadingStyle) ? (data.style as ReadingStyle) : styles[0],
    part,
    unit: typeof data.unit === "string" ? data.unit : "",
    min: numberOrNull(data.min),
    max: numberOrNull(data.max),
    low: numberOrNull(data.low),
    high: numberOrNull(data.high),
    digits: numberOrNull(data.digits),
    interval: Math.max(0, numberOrNull(data.interval) ?? 0),
  };
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function filterValues<T>(record: Record<string, unknown>, keep: (value: unknown, key: string) => boolean): Record<string, T> {
  return Object.fromEntries(Object.entries(record).filter(([key, value]) => keep(value, key))) as Record<string, T>;
}

function isRange(value: unknown): boolean {
  return isObject(value) && [value.min, value.max, value.step].every((n) => typeof n === "number" && Number.isFinite(n));
}

function numberOrNull(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}
