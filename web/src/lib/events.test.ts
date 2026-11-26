import { describe, expect, it } from "vitest";
import oldEvents from "../../../src/daemon/old_events.json?raw";
import runMessages from "../../../src/run_messages.zon?raw";
import { diagnosticLine, fill, logLines, messageText, type Texts } from "./events";
import { FrameSeries, toNumber } from "./frames";
import type { Event } from "./protocol.gen";

/** The strings of a .zon table by name, as /api/info serves them. */
function zonTable(source: string): Record<string, string> {
  const table: Record<string, string> = {};
  for (const [, name, text] of source.matchAll(/^\s*\.(\w+) = ("(?:[^"\\]|\\.)*"),$/gm)) table[name!] = JSON.parse(text!) as string;
  return table;
}

// The lines of events as `operor run` words them, and a few entries of the
// other tables in the shape /api/info serves them; their wording lives in
// src/diagnostic_messages.zon and InstrumentSession.error_descriptions.
const texts: Texts = {
  diagnostics: {
    unknown_variable: "variable '{[variable]s}' is not declared in recipe 'vars' section",
    list_index_out_of_bounds: "list index {[index]d} is out of bounds for list of length {[len]d}",
    missing_closing_brace: "missing closing '}}'",
  },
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

  it("say where the problem is, as operor run does", () => {
    const line = diagnosticLine(
      {
        file_path: "/r.yaml",
        item: {
          severity: "fatal",
          context: { task_idx: 0, step_idx: 1, instrument_name: "psu" },
          source_kind: "expression",
          source: "${v} + 1",
          span: { start: 0, end: 4 },
          message: { kind: "unknown_variable", variable: "v" },
        },
      },
      texts.diagnostics,
    );
    expect(line).toEqual({
      level: "error",
      text: "error: '/r.yaml' at task 0 step 1 instrument=psu: invalid expression '${v} + 1' at byte 0: variable 'v' is not declared in recipe 'vars' section",
    });
  });

  it("name teardown steps", () => {
    const line = diagnosticLine(
      { file_path: "r.yaml", item: { severity: "warning", context: { teardown: true, step_idx: 2 }, message: { kind: "missing_closing_brace" } } },
      texts.diagnostics,
    );
    expect(line.text).toBe("warning: 'r.yaml' at teardown step 2: missing closing '}'");
  });
});

describe("events", () => {
  it("take their lines from the tables", () => {
    expect(logLines({ type: "plan", data: { expected_iterations: null } }, texts)[0]?.text).toBe(
      "[PLAN] Expected iterations: Unknown (running until manual stop or time limit)",
    );
    expect(logLines({ type: "dry_run", data: { adapter: "psu.yaml", command: "VOLT 5" } }, texts)).toEqual([
      { level: "dry-run", text: "[dry-run] psu.yaml -> VOLT 5" },
    ]);
    const summary = logLines(
      { type: "summary", data: { buffer_capacity: 64, max_buffer_usage: 16, current_buffer_usage: 0, frame_buffer_overflows: 0, max_usage_percent: 25, current_usage_percent: 0 } },
      texts,
    );
    expect(summary.map((line) => line.text)).toContain("[SUMMARY] max buffer usage: 16/64 (25%)");
    expect(logLines({ type: "state", data: { status: "failed", err: "TeardownFailed" } }, texts)).toEqual([
      { level: "error", text: "error: the run failed: TeardownFailed" },
    ]);
  });

  it("describe instrument errors as operor run does", () => {
    const [line] = logLines(
      { type: "setup_error", data: { kind: "instrument_open", instrument: "psu", resource: "GPIB0::5::INSTR", err: "InstrumentLocked" } },
      texts,
    );
    expect(line?.text).toBe("error: cannot open instrument 'psu' at 'GPIB0::5::INSTR': another program or VISA session is using it");
  });

  it("name the data file of a run, and the one it would not overwrite", () => {
    expect(logLines({ type: "plan", data: { expected_iterations: null, data_file: "/data/sweep-1.csv" } }, texts).map((line) => line.text)).toEqual([
      "[PLAN] Expected iterations: Unknown (running until manual stop or time limit)",
      "[PLAN] Data file: /data/sweep-1.csv",
    ]);
    expect(logLines({ type: "setup_error", data: { kind: "data_file_exists", path: "/data/s.csv" } }, texts)).toEqual([
      { level: "error", text: "error: data file '/data/s.csv' already exists. Delete it, or put {run} in the recipe's file_path to give each run a file of its own." },
    ]);
  });

  it("of an older operord's records print what operor attach prints, from the fields operord fills in", () => {
    // src/daemon/stored_test.zig reads the same records.
    const records = JSON.parse(oldEvents) as { events: Event[]; lines: string[] };
    expect(records.events.flatMap((event) => logLines(event, texts)).map((line) => line.text)).toEqual(records.lines);
  });

  it("leave live values to the live panel", () => {
    expect(logLines({ type: "live", data: { task_index: 0, task_name: "t", values: [] } }, texts)).toEqual([]);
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
