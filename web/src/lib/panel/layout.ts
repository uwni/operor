// A panel's layout (docs/daemon/web-ui-pages.md, 8.3.6): which commands of
// the adapter it shows, in which order and how. It is kept next to the
// adapter in `<adapter>.panel.json`, which instruments of the same model
// share; without one, the layout comes from the adapter.
import type { AdapterInfo, ArgInfo, CommandInfo } from "../protocol.gen";
import { initialInput, type ArgInput } from "./values";

/** How a reading shows its value. */
export const readingStyles = ["digital", "segments", "gauge", "bar", "trend", "light", "text"] as const;
export type ReadingStyle = (typeof readingStyles)[number];

/** How a control's argument is entered. */
export const inputStyles = ["number", "slider", "switch", "select", "segments", "text"] as const;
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
export interface RawConsole {
  kind: "raw";
}

export type Widget = Control | Reading | RawConsole;

export interface PanelLayout {
  widgets: Widget[];
}

/** How often a reading reads once it is set to read by itself. */
export const defaultInterval = 1000;

/** The file that keeps the layout for instruments with `adapter`, e.g. `psu.panel.json` for `psu.yaml`. */
export function panelFileName(adapter: string): string {
  return `${adapter.replace(/\.[^.]*$/, "")}.panel.json`;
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
    style: defaultStyle(command),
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

function defaultStyle(command: CommandInfo): ReadingStyle {
  const read = command.read;
  if (read === null || !("scalar" in read)) return "text";
  if (read.scalar === "float" || read.scalar === "int") return "digital";
  return read.scalar === "bool" ? "light" : "text";
}

/** How an argument is entered unless its control says otherwise. */
export function defaultInput(arg: ArgInfo): InputStyle {
  switch (arg.type) {
    case "bool":
      return "switch";
    case "option":
      return arg.options.length <= 4 ? "segments" : "select";
    case "int":
    case "float":
      return "number";
    default:
      return "text";
  }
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
 * Reads a panel file. Fields it does not have take the generated layout's
 * values, so that files written by hand or by older pages work. Throws
 * when the file is not a layout at all.
 */
export function parseLayout(text: string): PanelLayout {
  const data: unknown = JSON.parse(text);
  if (!isObject(data) || !Array.isArray(data.widgets)) throw new Error("the file has no list of widgets");
  return { widgets: data.widgets.filter(isObject).map(readWidget).filter((widget) => widget !== null) };
}

function readWidget(data: Record<string, unknown>): Widget | null {
  if (data.kind === "raw") return { kind: "raw" };
  if (typeof data.command !== "string") return null;
  const label = typeof data.label === "string" ? data.label : "";
  if (data.kind === "control") {
    return {
      kind: "control",
      command: data.command,
      label,
      inputs: isObject(data.inputs) ? filterValues(data.inputs, (value) => inputStyles.includes(value as InputStyle)) : {},
      ranges: isObject(data.ranges) ? filterValues(data.ranges, isRange) : {},
    };
  }
  if (data.kind !== "reading") return null;
  return {
    kind: "reading",
    command: data.command,
    label,
    values: isObject(data.values) ? filterValues<ArgInput>(data.values, (value) => typeof value === "string" || typeof value === "boolean") : {},
    style: readingStyles.includes(data.style as ReadingStyle) ? (data.style as ReadingStyle) : "digital",
    part: typeof data.part === "string" ? data.part : null,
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

function filterValues<T>(record: Record<string, unknown>, keep: (value: unknown) => boolean): Record<string, T> {
  return Object.fromEntries(Object.entries(record).filter(([, value]) => keep(value))) as Record<string, T>;
}

function isRange(value: unknown): boolean {
  return isObject(value) && [value.min, value.max, value.step].every((n) => typeof n === "number" && Number.isFinite(n));
}

function numberOrNull(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}
