// What the user types for a command's argument, as the value a recipe or
// `session.call` gives it, and a value back as text. The panel
// (panel/values.ts) and the flowchart editor (recipe/) both read text here,
// so that the same text sends the same command from either. The argument's
// declared type decides what the text is: a float stays a float when typed
// as `1`. A list's items have no declared type, so each is read as a
// recipe's YAML reads it: `true`, `1`, `1.0`, other text, or text in double
// quotes, which may hold commas.
import type { ArgScalar, ArgType, ArgValue } from "./protocol.gen";

/** The scalar types a recipe variable or typed list item can have. */
export type ScalarArgType = Exclude<ArgType, "list" | "option">;

/** The scalar type of `value`, or null when `value` is a list. */
export function scalarType(value: ArgValue): ScalarArgType | null {
  if ("list" in value) return null;
  if ("float" in value.scalar) return "float";
  if ("int" in value.scalar) return "int";
  if ("bool" in value.scalar) return "bool";
  return "string";
}

/**
 * Reads `text` typed for the argument `arg` as its value; null when nothing
 * is typed. Text with `${` is an expression, which a recipe evaluates. Throws
 * an error that names the argument when the text does not fit its type.
 */
export function parseArg(text: string, arg: { name: string; type: ArgType }): ArgValue | null {
  const trimmed = text.trim();
  if (trimmed === "") return null;
  if (arg.type === "list") return { list: parseItems(trimmed) };
  return { scalar: typedScalar(trimmed, arg) };
}

/**
 * Reads `text` as a value without a declared type, such as a recipe's
 * variable: as YAML reads it, a list of items separated by commas when
 * `list`. Null when nothing is typed.
 */
export function parseValue(text: string, list: boolean): ArgValue | null {
  const trimmed = text.trim();
  if (trimmed === "") return null;
  if (list) return { list: parseItems(trimmed) };
  return { scalar: plainScalar(trimmed) ?? { string: trimmed } };
}

/**
 * Reads comma-separated values as scalars: typed by `item` when given
 * (like `parseArg` for each item) or as YAML scalars otherwise (like
 * `parseValue(..., true)`). Empty text gives an empty list.
 */
export function parseList(text: string, item?: { name: string; type: ScalarArgType }): ArgScalar[] {
  const trimmed = text.trim();
  if (trimmed === "") return [];
  if (!item) return parseItems(trimmed);
  return splitItems(trimmed).map(({ raw, quoted }) =>
    item.type === "string" ? { string: raw } : typedScalar(quoted ? "" : raw, item),
  );
}

/** The text for `value`, which `parseArg` and `parseValue` read back as the same value. */
export function argText(value: ArgValue): string {
  if ("scalar" in value) return scalarText(value.scalar);
  return value.list.map((item) => ("string" in item ? itemText(item.string) : scalarText(item))).join(", ");
}

/**
 * A plain YAML scalar as a recipe reads it, by YAML's core schema: null,
 * a boolean, an int, a float, or else a string.
 */
export function plainScalar(text: string): ArgScalar | null {
  if (/^(?:null|Null|NULL|~|)$/.test(text)) return null;
  if (/^(?:true|True|TRUE)$/.test(text)) return { bool: true };
  if (/^(?:false|False|FALSE)$/.test(text)) return { bool: false };
  if (/^[-+]?(?:0x[0-9a-fA-F]+|0o[0-7]+|[0-9]+)$/.test(text)) {
    const value = (text.startsWith("-") ? -1 : 1) * Number(text.replace(/^[-+]/, ""));
    // Beyond what a number holds exactly it stays text, which renders the same.
    return Number.isSafeInteger(value) ? { int: value } : { string: text };
  }
  if (/^[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?$/.test(text) && /[.eE]/.test(text)) return { float: Number(text) };
  if (/^-?\.(?:inf|Inf|INF)$/.test(text)) return { float: text.startsWith("-") ? -Infinity : Infinity };
  if (/^\.(?:nan|NaN|NAN)$/.test(text)) return { float: Number.NaN };
  return { string: text };
}

function typedScalar(text: string, arg: { name: string; type: ArgType }): ArgScalar {
  if (text.includes("${")) return { string: text };
  const read = plainScalar(text);
  switch (arg.type) {
    case "int":
      if (read !== null && "int" in read) return read;
      if (read !== null && "float" in read && Number.isSafeInteger(read.float)) return { int: read.float };
      throw new Error(`${arg.name} must be a whole number`);
    case "float":
      if (read !== null && "int" in read) return { float: read.int };
      if (read !== null && "float" in read) return read;
      throw new Error(`${arg.name} must be a number`);
    case "bool":
      if (read !== null && "bool" in read) return read;
      throw new Error(`${arg.name} must be true or false`);
    default:
      return { string: text };
  }
}

/** Splits a list's items separated by commas outside double quotes. */
function splitItems(text: string): { raw: string; quoted: boolean }[] {
  const items: { raw: string; quoted: boolean }[] = [];
  for (const match of text.matchAll(/\s*("(?:[^"\\]|\\.)*"|[^,]*?)\s*(?:,|$)/g)) {
    const item = match[1]!;
    if (item.length > 1 && item.startsWith('"') && item.endsWith('"')) items.push({ raw: JSON.parse(item) as string, quoted: true });
    else if (item !== "") items.push({ raw: item, quoted: false });
    if (match.index + match[0].length >= text.length) break;
  }
  return items;
}

/** The items of a list, separated by commas outside double quotes. */
function parseItems(text: string): ArgScalar[] {
  return splitItems(text).map(({ raw, quoted }) => (quoted ? { string: raw } : (plainScalar(raw) ?? { string: raw })));
}

function scalarText(scalar: ArgScalar): string {
  if ("string" in scalar) return scalar.string;
  if ("bool" in scalar) return String(scalar.bool);
  if ("int" in scalar) return String(scalar.int);
  const value = scalar.float;
  if (Number.isNaN(value)) return ".nan";
  if (!Number.isFinite(value)) return value > 0 ? ".inf" : "-.inf";
  // A decimal point, so that it reads back as a float.
  const text = String(value);
  return /[.eE]/.test(text) ? text : `${text}.0`;
}

/** A list item that is text, in double quotes when it would not read back as that text. */
function itemText(text: string): string {
  const read = plainScalar(text);
  const plain = read !== null && "string" in read && !/[,"]/.test(text) && text.trim() === text;
  return plain ? text : JSON.stringify(text);
}
