import { describe, expect, it } from "vitest";
import { diagnosticLine, fill, logLines, messageText, type Texts } from "./events";
import { FrameSeries, toNumber } from "./frames";

// A few entries in the shape /api/info serves them; the real wording lives
// in src/run_messages.zon and src/diagnostic_messages.zon.
const texts: Texts = {
  diagnostics: {
    unknown_variable: "variable '{[variable]s}' is not declared in recipe 'vars' section",
    list_index_out_of_bounds: "list index {[index]d} is out of bounds for list of length {[len]d}",
    missing_closing_brace: "missing closing '}}'",
  },
  messages: {
    plan_unbounded: "[PLAN] Expected iterations: Unknown (running until manual stop or time limit)",
    plan_data_file: "[PLAN] Data file: {[path]s}",
    data_file_exists: "error: data file '{[path]s}' already exists. Delete it, or put {{run}} in the recipe's file_path to give each run a file of its own.",
    dry_run: "[dry-run] {[adapter]s} -> {[command]s}",
    summary_max_usage: "[SUMMARY] max buffer usage: {[used]d}/{[capacity]d} ({[percent]d}%)",
    instrument_open: "error: cannot open instrument '{[instrument]s}' at '{[resource]s}': {[reason]s}",
    teardown_timed_out: "[ERROR] teardown took longer than {[limit_s]d} s; steps from {[step]d} on did not run",
    run_failed: "error: the run failed: {[err]s}",
  },
  instrument_errors: { InstrumentLocked: "another program or VISA session is using it" },
};

describe("formats", () => {
  it("are filled from the event's fields, with ? for what older records lack", () => {
    expect(fill("{[a]s} and {[b]d}", { a: "x", b: 2 })).toBe("x and 2");
    expect(fill("{[missing]d} s", { missing: null })).toBe("? s");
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
      { type: "summary", data: { buffer_capacity: 64, max_buffer_usage: 16, current_buffer_usage: 0, frame_buffer_overflows: 0, max_usage_percent: 25 } },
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

  it("show ? for a teardown limit that older records do not have", () => {
    const [line] = logLines({ type: "run_error", data: { kind: "teardown_timed_out", step: 2 } }, texts);
    expect(line?.text).toBe("[ERROR] teardown took longer than ? s; steps from 2 on did not run");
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
