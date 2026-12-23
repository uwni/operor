// The lines a run's events print. Their wording and line levels come from
// /api/info, which serves the tables `operor run` uses (src/run_messages.zon,
// src/diagnostic_messages.zon, src/diagnostic_line.zon, `messages.lineLevel`
// and the instrument error descriptions). This file picks the line for each
// event and puts a diagnostic's line together, as `TextRenderer.write` and
// `diagnostic.write` do; src/executor/event_lines.json holds events of every
// kind with the lines and levels both must produce. The switches cover every
// event type and kind of the generated protocol types, and every message key
// is checked against the generated key unions from ./gateway.gen.
import { ordinal } from "./format";
import type { DiagnosticLineKey, DiagnosticMessageKey, GatewayInfo, LineLevel, RunMessageKey } from "./gateway.gen";
import type { Context, DiagnosticEvent, DiagnosticMessage, Event, RunError, SetupError, SourceKind, Summary, Warning } from "./protocol.gen";

/** A line of a run's log, with how to show it. */
export interface LogLine {
  level: LineLevel | "state";
  text: string;
}

/** Whether `line` is a warning or error line. */
export function isIssueLine(line: LogLine): boolean {
  return line.level === "warning" || line.level === "error";
}

/** The wording tables and line levels from /api/info. */
export type Texts = Pick<
  GatewayInfo,
  "diagnostics" | "diagnostic_line" | "diagnostic_levels" | "messages" | "message_levels" | "instrument_errors"
>;

/**
 * The lines for `event`. Live values are shown elsewhere and print nothing.
 * The states the run passes through are noted, which `operor run` leaves out.
 */
export function logLines(event: Event, texts: Texts): LogLine[] {
  const line: Line = (key, values = {}) => ({
    level: texts.message_levels[key],
    text: fill(texts.messages[key], values),
  });
  switch (event.type) {
    case "plan": {
      const total = event.data.expected_iterations;
      const lines = [total === null ? line("plan_unbounded") : line("plan", { total })];
      if (event.data.data_file != null) lines.push(line("plan_data_file", { path: event.data.data_file }));
      if (event.data.database_file != null) lines.push(line("plan_database_file", { table: event.data.database_file }));
      return lines;
    }
    case "task":
      return [line("task", event.data)];
    case "dry_run":
      return [line("dry_run", event.data)];
    case "live":
      return [];
    case "warning":
      return warningLines(event.data, line);
    case "setup_error":
      return [setupErrorLine(event.data, line, texts)];
    case "diagnostic":
      return [diagnosticLine(event.data, texts)];
    case "run_error":
      return [runErrorLine(event.data, line)];
    case "teardown":
      return [line("teardown")];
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
          return [event.data.err == null ? line("run_failed_unknown") : line("run_failed", event.data)];
        default:
          return [];
      }
    default:
      return unknownEvent(event);
  }
}

type Line = (key: RunMessageKey, values?: object) => LogLine;
type Part = (key: DiagnosticLineKey, values?: object) => string;

function warningLines(warning: Warning, line: Line): LogLine[] {
  switch (warning.kind) {
    case "buffer_usage_high":
    case "frame_buffer_overflows":
      return [line(warning.kind, warning), line("buffer_hint")];
    case "frame_buffer_full":
    case "dropped_events":
    case "database_unreachable":
    case "database_reachable":
    case "database_buffer_full":
    case "sampler_priority_denied":
    case "buffer_size_adjusted":
      return [line(warning.kind, warning)];
    default:
      return unknownEvent(warning);
  }
}

function setupErrorLine(setupError: SetupError, line: Line, texts: Texts): LogLine {
  switch (setupError.kind) {
    case "adapter_dir":
    case "instrument_in_use":
    case "data_file_exists":
    case "data_file":
    case "database_not_configured":
    case "database":
      return line(setupError.kind, setupError);
    case "visa_library":
      if (setupError.symbol !== null) return line("visa_symbol_missing", setupError);
      if (setupError.path !== null) return line("visa_library_not_at", setupError);
      return line("visa_library_missing");
    case "instrument_open":
      return line("instrument_open", { ...setupError, reason: texts.instrument_errors[setupError.err] ?? setupError.err });
    default:
      return unknownLine(setupError);
  }
}

function runErrorLine(runError: RunError, line: Line): LogLine {
  switch (runError.kind) {
    case "file_sink_write_failed":
    case "database_write_failed":
      return line(runError.kind, runError);
    case "teardown_step_failed":
    case "teardown_timed_out":
      return line(runError.kind, { ...runError, step: ordinal(runError.step) });
    default:
      return unknownLine(runError);
  }
}

function summaryLines(summary: Summary, line: Line): LogLine[] {
  const capacity = summary.buffer_capacity;
  const lines = [
    line("summary_strategy", {policy: summary.overflow_policy ?? "warn_and_stop"}),
    line("summary_capacity", { capacity }),
    line("summary_max_usage", { used: summary.max_buffer_usage, capacity, percent: summary.max_usage_percent }),
    line("summary_current_usage", { used: summary.current_buffer_usage, capacity, percent: summary.current_usage_percent }),
    line("summary_overflows", { count: summary.frame_buffer_overflows }),
  ];
  if (summary.frame_buffer_overflows > 0) lines.push(line("buffer_hint"));
  return lines;
}

/** The fields of a diagnostic's context that name what it concerns, in the order its line gives them. */
const contextNames = ["instrument_name", "adapter_name", "command_name", "argument_name", "variable_name"] as const satisfies readonly DiagnosticLineKey[];

/** The diagnostic_line key naming `kind`, or null for document-level kinds that say nothing. */
function sourceKindKey(kind: SourceKind): DiagnosticLineKey | null {
  switch (kind) {
    case "recipe_document":
    case "adapter_document":
      return null;
    case "expression":
    case "argument_expression":
    case "adapter_write_template":
    case "adapter_read_type":
      return kind;
  }
}

/**
 * As `diagnostic.write` in src/diagnostic.zig puts it together, from the
 * words of src/diagnostic_line.zon: severity and file, where in the recipe
 * the problem is and what it concerns, the text it was found in, then the
 * message.
 */
function diagnosticLine(diagnostic: DiagnosticEvent, texts: Texts): LogLine {
  const item = diagnostic.item;
  const part: Part = (key, values = {}) => fill(texts.diagnostic_line[key], values);
  const context = item.context ?? {};
  let text = part(item.severity, { file: diagnostic.file_path }) + place(context, part);
  for (const field of contextNames) {
    const name = context[field];
    if (name != null) text += part(field, { name });
  }

  const source: string[] = [];
  const kindKey = item.source_kind != null ? sourceKindKey(item.source_kind) : null;
  if (kindKey !== null) source.push(texts.diagnostic_line[kindKey]);
  if (item.source != null) source.push(part("source", { source: item.source }));
  // Spans count the source's bytes in UTF-8, as operord holds it.
  if (item.span != null && (item.source == null || item.span.start <= new TextEncoder().encode(item.source).length)) source.push(part("byte", { byte: item.span.start }));
  text += `: ${source.length > 0 ? `${source.join(" ")}: ` : ""}${messageText(item.message, texts.diagnostics)}`;
  return { level: texts.diagnostic_levels[item.severity], text };
}

/** Where in the recipe `context` is: a task or the teardown, then maybe one of its steps, which may be inside a parallel step. */
function place(context: Context, part: Part): string {
  let text: string;
  if (context.teardown) text = part("teardown");
  else if (context.task_idx != null) text = part("task", { task: ordinal(context.task_idx) });
  else return "";
  if (context.step_idx == null) return text;
  const step = ordinal(context.step_idx);
  return text + (context.group_idx != null ? part("group_step", { group: ordinal(context.group_idx), step }) : part("step", { step }));
}

/** A diagnostic's message in words. */
export function messageText(message: DiagnosticMessage, diagnostics: Record<DiagnosticMessageKey, string>): string {
  return fill(diagnostics[message.kind], message);
}

/**
 * Fills in a Zig wording format string such as "variable '{[variable]s}' is not
 * declared" with `values`. Zig validates at comptime (`src/messages.zig`) that
 * every table served by `/api/info` uses only `{{`, `}}`, `{[name]s}` and
 * `{[name]d}`.
 */
export function fill(format: string, values: object): string {
  const fields = values as Record<string, unknown>;
  return format.replace(/\{\{|\}\}|\{\[([A-Za-z_]\w*)\][sd]\}/g, (match, name: string | undefined) => {
    if (match === "{{") return "{";
    if (match === "}}") return "}";
    return String(fields[name ?? ""]);
  });
}

/** For a newer operord than this page knows; the types rule it out at compile time. */
function unknownEvent(value: never): LogLine[] {
  return [unknownLine(value)];
}

function unknownLine(value: never): LogLine {
  return { level: "info", text: JSON.stringify(value) };
}
