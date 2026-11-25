// The lines a run's events print. Their wording comes from /api/info, which
// serves the tables `operor run` uses (src/run_messages.zon,
// src/diagnostic_messages.zon and the instrument error descriptions), so
// this file only picks the line for each event and fills it in. The
// switches cover every event type and kind of the generated protocol
// types, so a new one does not compile until it is handled here.
import type { GatewayInfo } from "./gateway";
import type { DiagnosticEvent, DiagnosticMessage, Event, RunError, SetupError, Summary, Warning } from "./protocol.gen";

/** A line of a run's log, with how to show it. */
export interface LogLine {
  level: "info" | "dry-run" | "warning" | "error" | "state";
  text: string;
}

/** The wording tables from /api/info. */
export type Texts = Pick<GatewayInfo, "diagnostics" | "messages" | "instrument_errors">;

/** The lines for `event`. Live values are shown elsewhere and print nothing. */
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
      return [diagnosticLine(event.data, texts.diagnostics)];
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
          return [error(line("run_failed", { err: event.data.err ?? "unknown error" }))];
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
    case "teardown_step_failed":
    case "teardown_timed_out":
      return line(runError.kind, runError);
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

const sourcePrefixes: Partial<Record<NonNullable<DiagnosticEvent["item"]["source_kind"]>, string>> = {
  expression: "invalid expression",
  argument_expression: "invalid argument expression",
  adapter_write_template: "invalid adapter write template",
  adapter_read_type: "invalid adapter read type",
};

/** As `diagnostic.write` in src/diagnostic.zig puts it: severity, file, location, then the message. */
export function diagnosticLine(diagnostic: DiagnosticEvent, diagnostics: Record<string, string>): LogLine {
  const item = diagnostic.item;
  let text = `${item.severity === "fatal" ? "error" : "warning"}: '${diagnostic.file_path}'`;
  const context = item.context ?? {};
  if (context.teardown) {
    text += context.step_idx != null ? ` at teardown step ${context.step_idx}` : " in teardown";
  } else if (context.task_idx != null) {
    text += context.step_idx != null ? ` at task ${context.task_idx} step ${context.step_idx}` : ` at task ${context.task_idx}`;
  }
  if (context.instrument_name != null) text += ` instrument=${context.instrument_name}`;
  if (context.adapter_name != null) text += ` adapter=${context.adapter_name}`;
  if (context.command_name != null) text += ` command=${context.command_name}`;
  if (context.argument_name != null) text += ` arg=${context.argument_name}`;
  if (context.variable_name != null) text += ` var=${context.variable_name}`;

  const prefix: string[] = [];
  const sourcePrefix = item.source_kind != null ? sourcePrefixes[item.source_kind] : undefined;
  if (sourcePrefix !== undefined) prefix.push(sourcePrefix);
  if (item.source != null) prefix.push(`'${item.source}'`);
  if (item.span != null && (item.source == null || item.span.start <= item.source.length)) prefix.push(`at byte ${item.span.start}`);
  text += `: ${prefix.length > 0 ? `${prefix.join(" ")}: ` : ""}${messageText(item.message, diagnostics)}`;
  return { level: item.severity === "fatal" ? "error" : "warning", text };
}

/** A diagnostic's message in words. */
export function messageText(message: DiagnosticMessage, diagnostics: Record<string, string>): string {
  return fill(diagnostics[message.kind] ?? message.kind.replaceAll("_", " "), message);
}

/**
 * Fills in a Zig format string such as "variable '{[variable]s}' is not
 * declared" with `values`. A value that is missing, as in records from
 * before it was part of the event, shows as "?".
 */
export function fill(format: string, values: object): string {
  const fields = values as Record<string, unknown>;
  return format.replace(/\{\{|\}\}|\{\[(\w+)\]\w*\}/g, (match, name: string | undefined) => {
    if (match === "{{") return "{";
    if (match === "}}") return "}";
    const value = fields[name ?? ""];
    return value === undefined || value === null ? "?" : String(value);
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
