// The text `operor run` prints for a run's events (src/executor/TextRenderer.zig
// and `diagnostic.write` in src/diagnostic.zig). The switches cover every
// event type and kind of the generated protocol types, so a new one does not
// compile until it is worded here too.
import type { Diagnostic, DiagnosticEvent, DiagnosticMessage, Event, RunError, SetupError, State, Summary, Warning } from "./protocol.gen";

/** A line of a run's log, with how to show it. */
export interface LogLine {
  level: "info" | "dry-run" | "warning" | "error" | "state";
  text: string;
}

/** Formats of the diagnostic messages, by kind, from `/api/info`. */
export type Messages = Record<string, string>;

/** How long the teardown may take (`teardown_timeout` in src/executor/scheduler.zig). */
const teardownTimeoutSeconds = 20;
const bufferHint = "[HINT] increase buffer size or reduce sampling rate";

/** The lines for `event`. Live values are shown elsewhere and print nothing. */
export function logLines(event: Event, messages: Messages): LogLine[] {
  switch (event.type) {
    case "plan": {
      const total = event.data.expected_iterations;
      return [info(`[PLAN] Expected iterations: ${total ?? "Unknown (running until manual stop or time limit)"}`)];
    }
    case "task":
      return [info(`[task] ${event.data.name}`)];
    case "dry_run":
      return [{ level: "dry-run", text: `[dry-run] ${event.data.adapter} -> ${event.data.command}` }];
    case "live":
      return [];
    case "warning":
      return warningLines(event.data);
    case "setup_error":
      return [error(setupErrorText(event.data))];
    case "diagnostic":
      return [diagnosticLine(event.data, messages)];
    case "run_error":
      return [error(runErrorText(event.data))];
    case "teardown":
      return [info("[teardown]")];
    case "summary":
      return summaryLines(event.data);
    case "state":
      return stateLines(event.data);
    default:
      return unknownEvent(event);
  }
}

function warningLines(warning: Warning): LogLine[] {
  switch (warning.kind) {
    case "buffer_usage_high":
      return [warn(`[WARN] buffer usage high: ${warning.percent}%`), info(bufferHint)];
    case "frame_buffer_overflows":
      return [warn(`[WARN] frame buffer overflows: ${warning.count}`), info(bufferHint)];
    case "frame_buffer_full":
      return [warn("[WARN] frame buffer overflow; stopping run")];
    case "dropped_events":
      return [warn(`[WARN] dropped log messages: ${warning.count}`)];
    default:
      return unknownEvent(warning);
  }
}

function setupErrorText(setupError: SetupError): string {
  switch (setupError.kind) {
    case "adapter_dir":
      return `error: cannot open adapter directory '${setupError.path}': ${setupError.err}`;
    case "visa_library":
      if (setupError.symbol !== null) {
        return `error: VISA library found but symbol '${setupError.symbol}' is missing. Try reinstalling your VISA implementation.`;
      }
      if (setupError.path !== null) return `error: VISA library not found at '${setupError.path}'.`;
      return "error: VISA library not found. Install a VISA implementation (e.g. NI-VISA, Keysight IO Libraries) or specify the path with --visa-lib.";
    case "instrument_in_use":
      return `error: cannot use instrument '${setupError.instrument}' at '${setupError.resource}': ${setupError.owner} is using it`;
    case "instrument_open":
      if (setupError.err === "InstrumentLocked") {
        return `error: cannot open instrument '${setupError.instrument}' at '${setupError.resource}': another program or VISA session is using it`;
      }
      return `error: cannot open instrument '${setupError.instrument}' at '${setupError.resource}': ${setupError.err}`;
    default:
      return unknownText(setupError);
  }
}

function runErrorText(runError: RunError): string {
  switch (runError.kind) {
    case "file_sink_write_failed":
      return `[ERROR] file sink write failed: ${runError.err}`;
    case "teardown_step_failed":
      return `[ERROR] teardown step ${runError.step} failed: ${runError.err}`;
    case "teardown_timed_out":
      return `[ERROR] teardown took longer than ${teardownTimeoutSeconds} s; steps from ${runError.step} on did not run`;
    default:
      return unknownText(runError);
  }
}

function summaryLines(summary: Summary): LogLine[] {
  const percent = (used: number) => (summary.buffer_capacity === 0 ? 0 : Math.floor((used * 100) / summary.buffer_capacity));
  const lines = [
    info("[SUMMARY] overflow strategy: warn_and_stop"),
    info(`[SUMMARY] buffer capacity: ${summary.buffer_capacity}`),
    info(`[SUMMARY] max buffer usage: ${summary.max_buffer_usage}/${summary.buffer_capacity} (${percent(summary.max_buffer_usage)}%)`),
    info(`[SUMMARY] current usage ratio: ${summary.current_buffer_usage}/${summary.buffer_capacity} (${percent(summary.current_buffer_usage)}%)`),
    info(`[SUMMARY] frame buffer overflows: ${summary.frame_buffer_overflows}`),
  ];
  if (summary.frame_buffer_overflows > 0) lines.push(info(bufferHint));
  return lines;
}

/** `operor run` prints nothing for states; `operor attach` ends with the failure. */
function stateLines(state: State): LogLine[] {
  switch (state.status) {
    case "running":
      return [{ level: "state", text: "started" }];
    case "finished":
    case "cancelled":
      return [{ level: "state", text: state.status }];
    case "failed":
      return [error(`error: the run failed: ${state.err ?? "unknown error"}`)];
    default:
      return [];
  }
}

const sourcePrefixes: Partial<Record<NonNullable<Diagnostic["source_kind"]>, string>> = {
  expression: "invalid expression",
  argument_expression: "invalid argument expression",
  adapter_write_template: "invalid adapter write template",
  adapter_read_type: "invalid adapter read type",
};

/** As `diagnostic.write` puts it: severity, file, location, then the message. */
export function diagnosticLine(diagnostic: DiagnosticEvent, messages: Messages): LogLine {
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
  text += `: ${prefix.length > 0 ? `${prefix.join(" ")}: ` : ""}${messageText(item.message, messages)}`;
  return { level: item.severity === "fatal" ? "error" : "warning", text };
}

/** Fills in a Zig format string such as "variable '{[variable]s}' is not declared". */
export function messageText(message: DiagnosticMessage, messages: Messages): string {
  const format = messages[message.kind];
  if (format === undefined) return message.kind.replaceAll("_", " ");
  const fields = message as unknown as Record<string, unknown>;
  return format.replace(/\{\{|\}\}|\{\[(\w+)\]\w*\}/g, (match, name: string | undefined) => {
    if (match === "{{") return "{";
    if (match === "}}") return "}";
    return String(fields[name ?? ""] ?? "");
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
