import { describe, expect, it } from "vitest";
import { diagnosticLine, logLines, messageText } from "./events";
import { FrameSeries, toNumber } from "./frames";

const messages = {
  unknown_variable: "variable '{[variable]s}' is not declared in recipe 'vars' section",
  list_index_out_of_bounds: "list index {[index]d} is out of bounds for list of length {[len]d}",
  missing_closing_brace: "missing closing '}}'",
};

describe("diagnostics", () => {
  it("fill in the message's fields", () => {
    expect(messageText({ kind: "unknown_variable", variable: "v" }, messages)).toBe("variable 'v' is not declared in recipe 'vars' section");
    expect(messageText({ kind: "list_index_out_of_bounds", index: 4, len: 2 }, messages)).toBe("list index 4 is out of bounds for list of length 2");
    expect(messageText({ kind: "missing_closing_brace" }, messages)).toBe("missing closing '}'");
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
      messages,
    );
    expect(line).toEqual({
      level: "error",
      text: "error: '/r.yaml' at task 0 step 1 instrument=psu: invalid expression '${v} + 1' at byte 0: variable 'v' is not declared in recipe 'vars' section",
    });
  });

  it("name teardown steps", () => {
    const line = diagnosticLine(
      { file_path: "r.yaml", item: { severity: "warning", context: { teardown: true, step_idx: 2 }, message: { kind: "missing_closing_brace" } } },
      messages,
    );
    expect(line.text).toBe("warning: 'r.yaml' at teardown step 2: missing closing '}'");
  });
});

describe("events", () => {
  it("are worded as operor run prints them", () => {
    expect(logLines({ type: "plan", data: { expected_iterations: null } }, messages)[0]?.text).toBe(
      "[PLAN] Expected iterations: Unknown (running until manual stop or time limit)",
    );
    expect(logLines({ type: "dry_run", data: { adapter: "psu.yaml", command: "VOLT 5" } }, messages)).toEqual([
      { level: "dry-run", text: "[dry-run] psu.yaml -> VOLT 5" },
    ]);
    const summary = logLines({ type: "summary", data: { buffer_capacity: 64, max_buffer_usage: 16, current_buffer_usage: 0, frame_buffer_overflows: 0 } }, messages);
    expect(summary.map((line) => line.text)).toContain("[SUMMARY] max buffer usage: 16/64 (25%)");
    expect(logLines({ type: "state", data: { status: "failed", err: "TeardownFailed" } }, messages)).toEqual([
      { level: "error", text: "error: the run failed: TeardownFailed" },
    ]);
  });

  it("leave live values to the live panel", () => {
    expect(logLines({ type: "live", data: { task_index: 0, task_name: "t", values: [] } }, messages)).toEqual([]);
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
