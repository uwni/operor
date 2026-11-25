// What a panel sends and shows: the arguments its inputs hold, turned into
// those of `session.call`, and what commands read, as numbers, booleans and
// text.
import type { ArgInfo, ArgScalar, ArgValue, CallArg, Data, ReadScalar, ReadValue } from "../protocol.gen";

/** An argument as an input holds it: text, or a boolean for `bool` arguments. */
export type ArgInput = string | boolean;

/** A value as a panel shows it. */
export type Shown = number | boolean | string;

/** What an input for the argument starts with: its default, else the first option, else nothing. */
export function initialInput(info: ArgInfo): ArgInput {
  if (info.type === "bool") return info.default === "true";
  if (info.default !== null) return info.default;
  if (info.type === "option") return info.options[0] ?? "";
  return "";
}

/**
 * The arguments of `session.call` for the inputs. Empty inputs are left out,
 * so that operord gives them their defaults. Throws an error that names the
 * argument when a value does not fit its type.
 */
export function callArgs(infos: readonly ArgInfo[], inputs: Readonly<Record<string, ArgInput>>): CallArg[] {
  const args: CallArg[] = [];
  for (const info of infos) {
    const input = inputs[info.name];
    if (input === undefined || input === "") continue;
    args.push({ name: info.name, value: argValue(info, input) });
  }
  return args;
}

function argValue(info: ArgInfo, input: ArgInput): ArgValue {
  if (info.type !== "list") return { scalar: argScalar(info, input) };
  const items = String(input)
    .split(",")
    .map((item) => item.trim())
    .filter((item) => item !== "");
  return { list: items.map(listItem) };
}

function argScalar(info: ArgInfo, input: ArgInput): ArgScalar {
  switch (info.type) {
    case "bool":
      return { bool: input === true || input === "true" };
    case "int": {
      const number = Number(String(input).trim());
      if (!Number.isInteger(number)) throw new Error(`${info.name} must be a whole number`);
      return { int: number };
    }
    case "float": {
      const number = Number(String(input).trim());
      if (!Number.isFinite(number)) throw new Error(`${info.name} must be a number`);
      return { float: number };
    }
    default:
      return { string: String(input) };
  }
}

/** A list item as a recipe's YAML would read it. */
function listItem(text: string): ArgScalar {
  if (/^[-+]?\d+$/.test(text)) return { int: Number(text) };
  if (text === "true" || text === "false") return { bool: text === "true" };
  const number = Number(text);
  return Number.isFinite(number) ? { float: number } : { string: text };
}

/** One part of what a command read: the whole of a scalar, an item of a list, or a field of an object. */
export interface Part {
  /** "" for a scalar, the index of an item, the name of a field. */
  key: string;
  value: Shown;
}

/** The parts of a read value, in order. */
export function partsOf(value: ReadValue): Part[] {
  if ("scalar" in value) return [{ key: "", value: shownScalar(value.scalar) }];
  if ("list" in value) return value.list.map((item, index) => ({ key: String(index), value: shownScalar(item) }));
  return value.object.map((field) => ({ key: field.name, value: shownScalar(field.value) }));
}

/** The part `key` of a read value, or null when it has no such part. */
export function partOf(value: ReadValue, key: string): Shown | null {
  return partsOf(value).find((part) => part.key === key)?.value ?? null;
}

function shownScalar(scalar: ReadScalar): Shown {
  if ("int" in scalar) return scalar.int;
  // JSON has no NaN or infinities; operord sends null instead.
  if ("float" in scalar) return scalar.float ?? Number.NaN;
  if ("bool" in scalar) return scalar.bool;
  return dataText(scalar.string);
}

/** Bytes from an instrument: text as it is, other bytes in hexadecimal. */
export function dataText(data: Data): string {
  if ("text" in data) return data.text;
  return Array.from(atob(data.base64), (char) => char.charCodeAt(0).toString(16).padStart(2, "0")).join(" ");
}

/** A number with `digits` decimals, or else as the instrument sent it, rounded to 6 significant digits. */
export function formatNumber(value: number, digits: number | null): string {
  if (Number.isNaN(value)) return "NaN";
  if (!Number.isFinite(value)) return value > 0 ? "∞" : "−∞";
  if (digits !== null) return value.toFixed(digits);
  if (Number.isInteger(value)) return String(value);
  return String(Number(value.toPrecision(6)));
}

/** Whether `value` is outside the range from `low` to `high`; null leaves that side open. */
export function isAlarm(value: number, low: number | null, high: number | null): boolean {
  return (low !== null && value < low) || (high !== null && value > high);
}

/** How long ago `at` was, from `now`, both in ms since the epoch: "just now", "12 s ago", "3 min ago", or the time of day. */
export function formatAge(at: number, now: number): string {
  const seconds = Math.round((now - at) / 1000);
  if (seconds < 2) return "just now";
  if (seconds < 60) return `${seconds} s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min ago`;
  return `at ${new Date(at).toLocaleTimeString()}`;
}
