import { describe, expect, it } from "vitest";
import oldEvents from "../../../src/daemon/old_events.json?raw";
import diagnosticLine from "../../../src/diagnostic_line.zon?raw";
import diagnosticMessages from "../../../src/diagnostic_messages.zon?raw";
import eventLines from "../../../src/executor/event_lines.json?raw";
import runMessages from "../../../src/run_messages.zon?raw";
import { fill, logLines, messageText, type Texts } from "./events";
import { FrameSeries, toNumber } from "./frames";
import { diagnosticLevels, messageLevels, type DiagnosticLineKey, type DiagnosticMessageKey, type LineLevel, type RunMessageKey } from "./gateway.gen";
import type { Event } from "./protocol.gen";

/** The strings of a .zon table by name, as /api/info serves them. */
function zonTable<K extends string>(source: string): Record<K, string> {
  const table: Record<string, string> = {};
  for (const [, name, text] of source.matchAll(/^\s*\.(\w+) = ("(?:[^"\\]|\\.)*"),$/gm)) table[name!] = JSON.parse(text!) as string;
  return table as Record<K, string>;
}

// The tables as /api/info serves them. Line levels come from the Zig-generated
// `messageLevels` and `diagnosticLevels` (computed by `messages.lineLevel`).
// What instrument errors mean is a Zig struct (`InstrumentSession.error_descriptions`),
// which this test cannot read, so the one entry the events below need is copied.
const texts: Texts = {
  diagnostics: zonTable<DiagnosticMessageKey>(diagnosticMessages),
  diagnostic_line: zonTable<DiagnosticLineKey>(diagnosticLine),
  diagnostic_levels: diagnosticLevels,
  messages: zonTable<RunMessageKey>(runMessages),
  message_levels: messageLevels,
  instrument_errors: { InstrumentLocked: "another program or VISA session is using it" },
};

describe("formats", () => {
  it("are filled from the event's fields", () => {
    expect(fill("{[a]s} and {[b]d}", { a: "x", b: 2 })).toBe("x and 2");
    expect(fill("closing '}}' or '{{'", {})).toBe("closing '}' or '{'");
    // Unsupported std.fmt modifiers are rejected at comptime in Zig (`src/messages.zig`)
    // and intentionally left unfilled here.
    expect(fill("{[count]d:>3}", { count: 7 })).toBe("{[count]d:>3}");
  });

  it("have generated line levels for every key of run_messages.zon", () => {
    expect(Object.keys(texts.messages).sort()).toEqual(Object.keys(messageLevels).sort());
  });
});

describe("diagnostics", () => {
  it("fill in the message's fields", () => {
    expect(messageText({ kind: "unknown_variable", variable: "v" }, texts.diagnostics)).toBe("variable 'v' is not declared in recipe 'vars' section");
    expect(messageText({ kind: "list_index_out_of_bounds", index: 4, len: 2 }, texts.diagnostics)).toBe("list index 4 is out of bounds for list of length 2");
  });
});

describe("events", () => {
  it("print the same lines and levels operor run prints for them", () => {
    // src/executor/TextRenderer.zig prints the same events and expects the same lines and levels.
    const cases = JSON.parse(eventLines) as { event: Event; lines: string[]; levels: LineLevel[] }[];
    expect(cases.map(({ event }) => logLines(event, texts).map((line) => line.text))).toEqual(cases.map(({ lines }) => lines));
    expect(cases.map(({ event }) => logLines(event, texts).map((line) => line.level))).toEqual(cases.map(({ levels }) => levels));
  });

  it("color lines from Zig-owned message_levels rather than event kinds", () => {
    const custom: Texts = {
      ...texts,
      message_levels: { ...texts.message_levels, task: "warning", buffer_usage_high: "error" },
    };
    expect(logLines({ type: "task", data: { index: 0, name: "t" } }, custom)[0]?.level).toBe("warning");
    expect(logLines({ type: "warning", data: { kind: "buffer_usage_high", percent: 90 } }, custom).map((line) => line.level)).toEqual(["error", "info"]);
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
    expect([series.column("v"), series.column("i")]).toEqual([
      [null, null],
      [2, 0.003],
    ]);
    expect(toNumber(" ")).toBeNull();
  });
});
