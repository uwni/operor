// The lines a run's events print. Their wording comes from /api/info, which
// serves the tables `operor run` uses (src/run_messages.zon,
// src/diagnostic_messages.zon, src/diagnostic_line.zon and the instrument
// error descriptions). This file picks the line for each event and puts a
// diagnostic's line together, as `TextRenderer.write` and `diagnostic.write`
// do; src/executor/event_lines.json holds events of every kind with the
// lines both must print. The switches cover every event type and kind of
// the generated protocol types, so a new one does not compile until it is
// handled here.
import { ordinal } from "./format";
import type { GatewayInfo } from "./gateway";
import type { Context, DiagnosticEvent, DiagnosticMessage, Event, RunError, SetupError, Summary, Warning } from "./protocol.gen";

/** A line of a run's log, with how to show it. */
export interface LogLine {
  level: "info" | "dry-run" | "warning" | "error" | "state";
  text: string;
}

/** The wording tables from /api/info. */
export type Texts = Pick<GatewayInfo, "diagnostics" | "diagnostic_line" | "messages" | "instrument_errors">;

/**
 * The lines for `event`. Live values are shown elsewhere and print nothing.
 * The states the run passes through are noted, which `operor run` leaves out.
 */
export function logLines(event: Event, texts: Texts): LogLine[] {
  const line = (key: string, values: object = {}) => fill(texts.messages[key] ?? key, values);
  switch (event.type) {
    case "plan": {
      const total = event.data.expected_iterations;
      const lines = [info(total === null ? line("plan_unbounded") : line("plan", { total }))];
      if (event.data.data_file != null) lines.push(info(line("plan_data_file", { path: event.data.data_file })));
      return lines;
    }
    case "task":
      return [info(line("task", event.data))];
    case "dry_run":
      return [{ level: "dry-run", text: line("dry_run", event.data) }];
    case "live":
      return [];
    case "warning":
      return warningLines(event.data, line);
    case "setup_error":
      return [error(setupErrorText(event.data, line, texts))];
    case "diagnostic":
      return [diagnosticLine(event.data, texts)];
    case "run_error":
      return [error(runErrorText(event.data, line))];
    case "teardown":
      return [info(line("teardown"))];
    case "summary":
      return summaryLines(event.data, line);
    case "state":
      switch (event.data.status) {
        case "running":
          return [{ level: "state", text: "started" }];
        case "finished":
        case "cancelled":
          return [{ level: "state", text: event.data.status }];
        case "failed":
          return [error(event.data.err == null ? line("run_failed_unknown") : line("run_failed", event.data))];
        default:
          return [];
      }
    default:
      return unknownEvent(event);
  }
}

type Line = (key: string, values?: object) => string;

function warningLines(warning: Warning, line: Line): LogLine[] {
  switch (warning.kind) {
    case "buffer_usage_high":
    case "frame_buffer_overflows":
      return [warn(line(warning.kind, warning)), info(line("buffer_hint"))];
    case "frame_buffer_full":
    case "dropped_events":
      return [warn(line(warning.kind, warning))];
    default:
      return unknownEvent(warning);
  }
}

function setupErrorText(setupError: SetupError, line: Line, texts: Texts): string {
  switch (setupError.kind) {
    case "adapter_dir":
    case "instrument_in_use":
    case "data_file_exists":
    case "data_file":
      return line(setupError.kind, setupError);
    case "visa_library":
      if (setupError.symbol !== null) return line("visa_symbol_missing", setupError);
      if (setupError.path !== null) return line("visa_library_not_at", setupError);
      return line("visa_library_missing");
    case "instrument_open":
      return line("instrument_open", { ...setupError, reason: texts.instrument_errors[setupError.err] ?? setupError.err });
    default:
      return unknownText(setupError);
  }
}

function runErrorText(runError: RunError, line: Line): string {
  switch (runError.kind) {
    case "file_sink_write_failed":
      return line(runError.kind, runError);
    case "teardown_step_failed":
    case "teardown_timed_out":
      return line(runError.kind, { ...runError, step: ordinal(runError.step) });
    default:
      return unknownText(runError);
  }
}

function summaryLines(summary: Summary, line: Line): LogLine[] {
  const capacity = summary.buffer_capacity;
  const lines = [
    info(line("summary_strategy")),
    info(line("summary_capacity", { capacity })),
    info(line("summary_max_usage", { used: summary.max_buffer_usage, capacity, percent: summary.max_usage_percent })),
    info(line("summary_current_usage", { used: summary.current_buffer_usage, capacity, percent: summary.current_usage_percent })),
    info(line("summary_overflows", { count: summary.frame_buffer_overflows })),
  ];
  if (summary.frame_buffer_overflows > 0) lines.push(info(line("buffer_hint")));
  return lines;
}

/** The fields of a diagnostic's context that name what it concerns, in the order its line gives them. */
const contextNames = ["instrument_name", "adapter_name", "command_name", "argument_name", "variable_name"] as const;

/**
 * As `diagnostic.write` in src/diagnostic.zig puts it together, from the
 * words of src/diagnostic_line.zon: severity and file, where in the recipe
 * the problem is and what it concerns, the text it was found in, then the
 * message.
 */
function diagnosticLine(diagnostic: DiagnosticEvent, texts: Texts): LogLine {
  const item = diagnostic.item;
  const part: Line = (key, values = {}) => fill(texts.diagnostic_line[key] ?? key, values);
  const context = item.context ?? {};
  let text = part(item.severity, { file: diagnostic.file_path }) + place(context, part);
  for (const field of contextNames) {
    const name = context[field];
    if (name != null) text += part(field, { name });
  }

  const source: string[] = [];
  const kind = item.source_kind != null ? texts.diagnostic_line[item.source_kind] : undefined;
  if (kind !== undefined) source.push(kind);
  if (item.source != null) source.push(part("source", { source: item.source }));
  // Spans count the source's bytes in UTF-8, as operord holds it.
  if (item.span != null && (item.source == null || item.span.start <= new TextEncoder().encode(item.source).length)) source.push(part("byte", { byte: item.span.start }));
  text += `: ${source.length > 0 ? `${source.join(" ")}: ` : ""}${messageText(item.message, texts.diagnostics)}`;
  return { level: item.severity === "fatal" ? "error" : "warning", text };
}

/** Where in the recipe `context` is: a task or the teardown, then maybe one of its steps, which may be inside a parallel step. */
function place(context: Context, part: Line): string {
  let text: string;
  if (context.teardown) text = part("teardown");
  else if (context.task_idx != null) text = part("task", { task: ordinal(context.task_idx) });
  else return "";
  if (context.step_idx == null) return text;
  const step = ordinal(context.step_idx);
  return text + (context.group_idx != null ? part("group_step", { group: ordinal(context.group_idx), step }) : part("step", { step }));
}

/** A diagnostic's message in words. */
export function messageText(message: DiagnosticMessage, diagnostics: Record<string, string>): string {
  return fill(diagnostics[message.kind] ?? message.kind.replaceAll("_", " "), message);
}

/**
 * Fills in a Zig format string such as "variable '{[variable]s}' is not
 * declared" with `values`. Events always have the fields their lines name:
 * operord fills in what older records lack (src/daemon/stored.zig).
 */
export function fill(format: string, values: object): string {
  const fields = values as Record<string, unknown>;
  return format.replace(/\{\{|\}\}|\{\[(\w+)\]\w*\}/g, (match, name: string | undefined) => {
    if (match === "{{") return "{";
    if (match === "}}") return "}";
    return String(fields[name ?? ""]);
  });
}

function info(text: string): LogLine {
  return { level: "info", text };
}

function warn(text: string): LogLine {
  return { level: "warning", text };
}

function error(text: string): LogLine {
  return { level: "error", text };
}

/** For a newer operord than this page knows; the types rule it out at compile time. */
function unknownEvent(value: never): LogLine[] {
  return [info(JSON.stringify(value))];
}

function unknownText(value: never): string {
  return JSON.stringify(value);
}
