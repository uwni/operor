import { describe, expect, it } from "vitest";
import oldEvents from "../../../src/daemon/old_events.json?raw";
import diagnosticLine from "../../../src/diagnostic_line.zon?raw";
import diagnosticMessages from "../../../src/diagnostic_messages.zon?raw";
import eventLines from "../../../src/executor/event_lines.json?raw";
import runMessages from "../../../src/run_messages.zon?raw";
import { fill, logLines, messageText, type Texts } from "./events";
import { FrameSeries, toNumber } from "./frames";
import type { Event } from "./protocol.gen";

/** The strings of a .zon table by name, as /api/info serves them. */
function zonTable(source: string): Record<string, string> {
  const table: Record<string, string> = {};
  for (const [, name, text] of source.matchAll(/^\s*\.(\w+) = ("(?:[^"\\]|\\.)*"),$/gm)) table[name!] = JSON.parse(text!) as string;
  return table;
}

// The tables as /api/info serves them. What instrument errors mean is a Zig
// struct (`InstrumentSession.error_descriptions`), which this test cannot
// read, so the one entry the events below need is copied.
const texts: Texts = {
  diagnostics: zonTable(diagnosticMessages),
  diagnostic_line: zonTable(diagnosticLine),
  messages: zonTable(runMessages),
  instrument_errors: { InstrumentLocked: "another program or VISA session is using it" },
};

describe("formats", () => {
  it("are filled from the event's fields", () => {
    expect(fill("{[a]s} and {[b]d}", { a: "x", b: 2 })).toBe("x and 2");
    expect(fill("closing '}}' or '{{'", {})).toBe("closing '}' or '{'");
  });
});

describe("diagnostics", () => {
  it("fill in the message's fields", () => {
    expect(messageText({ kind: "unknown_variable", variable: "v" }, texts.diagnostics)).toBe("variable 'v' is not declared in recipe 'vars' section");
    expect(messageText({ kind: "list_index_out_of_bounds", index: 4, len: 2 }, texts.diagnostics)).toBe("list index 4 is out of bounds for list of length 2");
  });
});

describe("events", () => {
  it("print the lines operor run prints for them", () => {
    // src/executor/TextRenderer.zig prints the same events and expects the same lines.
    const cases = JSON.parse(eventLines) as { event: Event; lines: string[] }[];
    expect(cases.map(({ event }) => logLines(event, texts).map((line) => line.text))).toEqual(cases.map(({ lines }) => lines));
  });

  it("show what kind of line each is", () => {
    const levels = (event: Event) => logLines(event, texts).map((line) => line.level);
    expect(levels({ type: "dry_run", data: { adapter: "psu.yaml", command: "VOLT 5" } })).toEqual(["dry-run"]);
    expect(levels({ type: "warning", data: { kind: "buffer_usage_high", percent: 92 } })).toEqual(["warning", "info"]);
    expect(levels({ type: "setup_error", data: { kind: "data_file_exists", path: "/data/s.csv" } })).toEqual(["error"]);
    expect(levels({ type: "diagnostic", data: { file_path: "r.yaml", item: { severity: "warning", message: { kind: "duplicate_record_column", column: "v" } } } })).toEqual(["warning"]);
    expect(levels({ type: "state", data: { status: "failed", err: null } })).toEqual(["error"]);
  });

  it("note the states a run passes through, which operor run leaves out", () => {
    const notes = (["running", "finished", "cancelled"] as const).map((status) => logLines({ type: "state", data: { status, err: null } }, texts));
    expect(notes).toEqual([[{ level: "state", text: "started" }], [{ level: "state", text: "finished" }], [{ level: "state", text: "cancelled" }]]);
  });

  it("of an older operord's records print what operor attach prints, from the fields operord fills in", () => {
    // src/daemon/stored_test.zig reads the same records.
    const records = JSON.parse(oldEvents) as { events: Event[]; lines: string[] };
    expect(records.events.flatMap((event) => logLines(event, texts)).map((line) => line.text)).toEqual(records.lines);
  });
});

describe("frames", () => {
  it("become numbers per column, and the oldest are dropped past the limit", () => {
    const series = new FrameSeries(["v", "i"], 10, 2);
    series.add([
      { fields: [{ name: "v", value: "1.5" }] },
      { fields: [{ name: "v", value: "x" }, { name: "i", value: "2" }] },
      { fields: [{ name: "i", value: "3e-3" }] },
    ]);
    expect(series.x).toEqual([11, 12]);
    expect(series.values).toEqual([
      [null, null],
      [2, 0.003],
    ]);
    expect(toNumber(" ")).toBeNull();
  });
});
