import { describe, expect, it } from "vitest";
import type { AdapterInfo, ArgInfo } from "../protocol.gen";
import { defaultInput, generateLayout, initialInputs, newWidget, panelFileName, parseLayout, printLayout, unplaced, type Reading } from "./layout";
import { callArgs, dataText, formatAge, formatNumber, initialInput, isAlarm, partOf, partsOf } from "./values";

function arg(name: string, type: ArgInfo["type"], more: Partial<ArgInfo> = {}): ArgInfo {
  return { name, type, optional: false, default: null, options: [], ...more };
}

const psu: AdapterInfo = {
  name: "psu.yaml",
  description: "Power supply",
  version: null,
  manufacturer: null,
  models: [],
  commands: [
    { name: "get_voltage", description: null, args: [], read: { scalar: "float" } },
    { name: "set_voltage", description: null, args: [arg("voltage", "float")], read: null },
    { name: "set_output", description: null, args: [arg("state", "bool")], read: null },
    { name: "get_output", description: null, args: [], read: { scalar: "bool" } },
    { name: "get_error", description: null, args: [], read: { object: [{ name: "code", type: "int" }, { name: "message", type: "string" }] } },
    { name: "set_mode", description: null, args: [arg("mode", "option", { options: ["FIX", "LIST"] })], read: null },
  ],
};

describe("arguments", () => {
  it("start with the default, the first option or nothing", () => {
    expect(initialInputs(psu.commands[2]!)).toEqual({ state: false });
    expect(initialInput(arg("state", "bool", { default: "true" }))).toBe(true);
    expect(initialInput(arg("state", "bool"))).toBe(false);
    expect(initialInput(arg("mode", "option", { options: ["FIX", "LIST"] }))).toBe("FIX");
    expect(initialInput(arg("level", "float", { default: "1.5" }))).toBe("1.5");
    expect(initialInput(arg("level", "float"))).toBe("");
  });

  it("are typed as the command's, and left out when empty", () => {
    const infos = [arg("voltage", "float"), arg("count", "int"), arg("on", "bool"), arg("mode", "option"), arg("channels", "list"), arg("note", "string", { optional: true })];
    expect(callArgs(infos, { voltage: "2.5", count: "3", on: true, mode: "LIST", channels: "1, 2.5, x", note: "" })).toEqual([
      { name: "voltage", value: { scalar: { float: 2.5 } } },
      { name: "count", value: { scalar: { int: 3 } } },
      { name: "on", value: { scalar: { bool: true } } },
      { name: "mode", value: { scalar: { string: "LIST" } } },
      { name: "channels", value: { list: [{ int: 1 }, { float: 2.5 }, { string: "x" }] } },
    ]);
  });

  it("that do not fit their type are named", () => {
    expect(() => callArgs([arg("count", "int")], { count: "2.5" })).toThrow("count must be a whole number");
    expect(() => callArgs([arg("voltage", "float")], { voltage: "high" })).toThrow("voltage must be a number");
  });
});

describe("read values", () => {
  it("have parts: a scalar's whole, a list's items, an object's fields", () => {
    expect(partsOf({ scalar: { float: 1.5 } })).toEqual([{ key: "", value: 1.5 }]);
    expect(partsOf({ list: [{ int: 1 }, { bool: false }] })).toEqual([
      { key: "0", value: 1 },
      { key: "1", value: false },
    ]);
    const error = { object: [{ name: "code", value: { int: -113 } }, { name: "message", value: { string: { text: "Undefined header" } } }] };
    expect(partOf(error, "message")).toBe("Undefined header");
    expect(partOf(error, "missing")).toBeNull();
  });

  it("are NaN where JSON has null, and hexadecimal where they are not text", () => {
    expect(partOf({ scalar: { float: null as unknown as number } }, "")).toBeNaN();
    expect(dataText({ base64: btoa("\x01\xff") })).toBe("01 ff");
    expect(dataText({ text: "ok" })).toBe("ok");
  });

  it("are formatted with the reading's decimals, or as read", () => {
    expect(formatNumber(3.301199, 2)).toBe("3.30");
    expect(formatNumber(3.3011994, null)).toBe("3.3012");
    expect(formatNumber(12, null)).toBe("12");
    expect(formatNumber(Number.NaN, 2)).toBe("NaN");
    expect(formatNumber(-Infinity, null)).toBe("−∞");
  });

  it("are alarms outside the limits", () => {
    expect(isAlarm(5, null, null)).toBe(false);
    expect(isAlarm(5, 6, null)).toBe(true);
    expect(isAlarm(5, null, 4.9)).toBe(true);
    expect(isAlarm(5, 0, 5)).toBe(false);
  });

  it("are dated by how long ago they were read", () => {
    expect(formatAge(10_000, 11_000)).toBe("just now");
    expect(formatAge(10_000, 22_000)).toBe("12 s ago");
    expect(formatAge(0, 180_000)).toBe("3 min ago");
  });
});

describe("layouts", () => {
  it("come from the adapter: controls, then readings that read when asked, then raw commands", () => {
    const layout = generateLayout(psu);
    expect(layout.widgets.map((widget) => (widget.kind === "raw" ? "raw" : widget.command))).toEqual(["set_voltage", "set_output", "set_mode", "get_voltage", "get_output", "get_error", "raw"]);
    const readings = layout.widgets.filter((widget): widget is Reading => widget.kind === "reading");
    expect(readings.map((reading) => reading.style)).toEqual(["digital", "light", "text"]);
    expect(readings.every((reading) => reading.interval === 0)).toBe(true);
    // What a control's inputs hold is not part of its layout.
    expect(layout.widgets[1]).toEqual({ kind: "control", command: "set_output", label: "", inputs: {}, ranges: {} });
  });

  it("enter arguments as their types suggest", () => {
    expect(defaultInput(arg("state", "bool"))).toBe("switch");
    expect(defaultInput(arg("mode", "option", { options: ["A", "B"] }))).toBe("segments");
    expect(defaultInput(arg("mode", "option", { options: ["A", "B", "C", "D", "E"] }))).toBe("select");
    expect(defaultInput(arg("voltage", "float"))).toBe("number");
    expect(defaultInput(arg("channels", "list"))).toBe("text");
  });

  it("leave the commands they do not show unplaced", () => {
    const layout = { widgets: [newWidget(psu.commands[1]!), { kind: "raw" as const }] };
    expect(unplaced(layout, psu).map((command) => command.name)).toEqual(["get_voltage", "set_output", "get_output", "get_error", "set_mode"]);
  });

  it("are kept next to the adapter and read back as they were written", () => {
    expect(panelFileName("psu.yaml")).toBe("psu.panel.json");
    const layout = generateLayout(psu);
    const reading = layout.widgets[3] as Reading;
    Object.assign(reading, { style: "gauge", unit: "V", min: 0, max: 30, high: 25, interval: 500, label: "Output" });
    expect(parseLayout(printLayout(layout))).toEqual(layout);
  });

  it("read from files written by hand take the adapter's defaults for what they leave out", () => {
    const layout = parseLayout('{"widgets": [{"kind": "reading", "command": "get_voltage", "style": "dial", "interval": -5}, {"kind": "control"}, {"kind": "raw"}]}');
    expect(layout.widgets).toEqual([
      { kind: "reading", command: "get_voltage", label: "", values: {}, style: "digital", part: null, unit: "", min: null, max: null, low: null, high: null, digits: null, interval: 0 },
      { kind: "raw" },
    ]);
    expect(() => parseLayout('{"panels": []}')).toThrow("no list of widgets");
    expect(() => parseLayout("{")).toThrow();
  });
});
