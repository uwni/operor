import { describe, expect, it } from "vitest";
import { argText, parseArg, parseValue } from "./args";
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
});
