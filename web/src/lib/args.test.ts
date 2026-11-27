import { describe, expect, it } from "vitest";
import { argText, parseArg, parseList, parseValue, scalarType } from "./args";
import type { ArgType, ArgValue } from "./protocol.gen";

const arg = (type: ArgType) => ({ name: "x", type });

describe("typed argument text", () => {
  it("is read by the argument's type, so a float stays a float when typed as 1", () => {
    expect(parseArg("1", arg("float"))).toEqual({ scalar: { float: 1 } });
    expect(argText({ scalar: { float: 1 } })).toBe("1.0");
    expect(parseArg("1.0", arg("int"))).toEqual({ scalar: { int: 1 } });
    expect(parseArg(" 7 ", arg("string"))).toEqual({ scalar: { string: "7" } });
    expect(parseArg("true", arg("bool"))).toEqual({ scalar: { bool: true } });
    expect(parseArg("${v}", arg("int"))).toEqual({ scalar: { string: "${v}" } });
    expect(parseArg("  ", arg("int"))).toBeNull();
  });

  it("that does not fit the type names the argument", () => {
    expect(() => parseArg("2.5", { name: "count", type: "int" })).toThrow("count must be a whole number");
    expect(() => parseArg("high", { name: "voltage", type: "float" })).toThrow("voltage must be a number");
    expect(() => parseArg("on", { name: "state", type: "bool" })).toThrow("state must be true or false");
  });

  it("puts bools in lists, and text in double quotes may hold commas", () => {
    expect(parseArg("true, false", arg("list"))).toEqual({ list: [{ bool: true }, { bool: false }] });
    expect(parseArg('1, 1.0, "a,b", x, "true", ${n}', arg("list"))).toEqual({
      list: [{ int: 1 }, { float: 1 }, { string: "a,b" }, { string: "x" }, { string: "true" }, { string: "${n}" }],
    });
    expect(parseArg("1,,2,", arg("list"))).toEqual({ list: [{ int: 1 }, { int: 2 }] });
  });

  it("comes back from a value's text as the same value", () => {
    const values: [ArgType, ArgValue][] = [
      ["float", { scalar: { float: 1 } }],
      ["float", { scalar: { float: 2.5e-7 } }],
      ["int", { scalar: { int: -3 } }],
      ["bool", { scalar: { bool: false } }],
      ["option", { scalar: { string: "ON" } }],
      ["list", { list: [{ string: "a,b" }, { string: 'say "hi"' }, { string: "" }, { string: " padded " }, { string: "1.5" }, { string: "null" }] }],
      ["list", { list: [{ float: 2 }, { int: 2 }, { bool: true }, { string: "${v}" }] }],
    ];
    for (const [type, value] of values) expect(parseArg(argText(value), arg(type))).toEqual(value);
  });

  it("without a declared type is read as YAML reads it", () => {
    expect(parseValue("1.0", false)).toEqual({ scalar: { float: 1 } });
    expect(parseValue("true", false)).toEqual({ scalar: { bool: true } });
    expect(parseValue("abc", false)).toEqual({ scalar: { string: "abc" } });
    expect(parseValue("1, 2", true)).toEqual({ list: [{ int: 1 }, { int: 2 }] });
    expect(parseValue("", true)).toBeNull();
  });

  it("reads typed comma-separated lists for cross-join axes and reports scalar types", () => {
    expect(scalarType({ scalar: { float: 0 } })).toBe("float");
    expect(scalarType({ scalar: { int: 1 } })).toBe("int");
    expect(scalarType({ scalar: { bool: true } })).toBe("bool");
    expect(scalarType({ scalar: { string: "x" } })).toBe("string");
    expect(scalarType({ list: [{ int: 1 }] })).toBeNull();

    expect(parseList("1, 2.5, 3", { name: "voltage", type: "float" })).toEqual([{ float: 1 }, { float: 2.5 }, { float: 3 }]);
    expect(parseList("1, 2.0", { name: "channel", type: "int" })).toEqual([{ int: 1 }, { int: 2 }]);
    expect(parseList("true, false", { name: "state", type: "bool" })).toEqual([{ bool: true }, { bool: false }]);
    expect(parseList('fast, "a, b", "1.0"', { name: "mode", type: "string" })).toEqual([{ string: "fast" }, { string: "a, b" }, { string: "1.0" }]);
    expect(parseList("1, 1.0, true, hi")).toEqual([{ int: 1 }, { float: 1 }, { bool: true }, { string: "hi" }]);
    expect(parseList("   ", { name: "voltage", type: "float" })).toEqual([]);

    expect(() => parseList("1.0, bad", { name: "voltage", type: "float" })).toThrow("voltage must be a number");
    expect(() => parseList('"1.0"', { name: "voltage", type: "float" })).toThrow("voltage must be a number");
    expect(() => parseList("1.5", { name: "channel", type: "int" })).toThrow("channel must be a whole number");
    expect(() => parseList("yes", { name: "state", type: "bool" })).toThrow("state must be true or false");
  });
});
