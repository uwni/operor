//! The HTTP and WebSocket interface of `operor web` (docs/daemon/web-ui.md,
//! 8.3.2 & 8.3.4): endpoints, query parameters, token format, client-name
//! conventions, and the JSON types of `/api/info`, `/api/files`, and `/api/settings`.
//! `src/web/gateway_ts.zig` generates `web/src/lib/gateway.gen.ts` from here,
//! so the gateway and the page cannot drift.
const std = @import("std");
const messages = @import("messages");
const protocol = @import("protocol");

const Config = protocol.Config;

/// Random bytes in a gateway authentication token.
pub const token_entropy = 32;
/// Length of a token formatted as lowercase hexadecimal digits.
pub const token_len = token_entropy * 2;
/// A token as lowercase hexadecimal digits.
pub const Token = [token_len]u8;

/// Fragment prefix carrying the token in the URL `operor web` prints.
pub const token_fragment = "#token=";
/// `Authorization` header prefix required on `/api/*` requests.
pub const auth_scheme = "Bearer ";

/// What ends the name of a panel layout file, e.g. `psu.panel.json` for
/// `psu.yaml`. `/api/info` gives it to the page, which names files with it.
pub const panel_suffix = ".panel.json";

/// HTTP and WebSocket paths served by the gateway.
pub const paths = .{
    .api_prefix = "/api/",
    .info = "/api/info",
    .files = "/api/files",
    .file = "/api/file",
    .run_archive = "/api/run-archive",
    .settings = "/api/settings",
    .rpc = "/rpc",
    .repl = "/repl",
};

/// Query parameter names accepted by the gateway's endpoints.
pub const params = .{
    .dir = "dir",
    .path = "path",
    .run = "run",
    .token = "token",
};

/// What an editable file listed by `GET /api/files` is to the page.
pub const FileKind = enum {
    /// A recipe in YAML (`doc_parse.detectFormat`).
    recipe,
    /// A panel layout file (`panel_suffix`).
    panel,
};

/// One entry of a directory listing returned by `GET /api/files`.
pub const Entry = struct {
    name: []const u8,
    directory: bool,
    /// Null for directories.
    kind: ?FileKind,
};

/// What `GET /api/files` returns.
pub const Listing = struct {
    dir: []const u8,
    /// Null at the root.
    parent: ?[]const u8,
    entries: []const Entry,
};

/// What `GET /api/info` returns.
pub const Info = struct {
    /// Name of the CLI executable (`build_options.exe_name`), e.g. `"operor"`.
    exe_name: []const u8,
    /// Name of the daemon executable (`build_options.daemon_exe_name`), e.g. `"operord"`.
    daemon_exe_name: []const u8,
    /// Version of the CLI executable serving the page.
    version: []const u8,
    /// Protocol version the page's `hello` uses.
    protocol: u32,
    /// Client name the page sends in `hello` (main connection and instrument panels).
    client_name: []const u8,
    /// Version-mismatch advice format with `{[daemon_version]s}` placeholder.
    version_mismatch: []const u8,
    /// Where `operor web` runs; choosing files starts here.
    cwd: []const u8,
    /// Suffix of panel layout files (`panel_suffix`).
    panel_suffix: []const u8,
    /// Formats of the diagnostic messages, by kind (`src/diagnostic_messages.zon`).
    diagnostics: messages.Record(messages.DiagnosticMessageKey, []const u8),
    /// Formats of the parts of a diagnostic's line around its message (`src/diagnostic_line.zon`).
    diagnostic_line: messages.Record(messages.DiagnosticLineKey, []const u8),
    /// Line levels of diagnostics, by severity, from `messages.lineLevel`.
    diagnostic_levels: messages.Record(messages.DiagnosticSeverity, messages.LineLevel),
    /// Formats of the lines of a run's events (`src/run_messages.zon`).
    messages: messages.Record(messages.RunMessageKey, []const u8),
    /// Line levels of run messages, by key, from `messages.lineLevel`.
    message_levels: messages.Record(messages.RunMessageKey, messages.LineLevel),
    /// What instrument errors mean, by error name (`InstrumentSession.error_descriptions`).
    instrument_errors: messages.StringMap,
    /// Optional default adapter directory from `config.toml`, if configured.
    adapter_dir: ?[]const u8 = null,
};

/// What `GET /api/settings` and `PUT /api/settings` return.
pub const SettingsResponse = struct {
    /// Resolved path of `config.toml`, or null when no settings directory is available.
    path: ?[]const u8,
    /// True when the settings file already exists on disk.
    exists: bool,
    /// True when `--config` was passed explicitly on the command line.
    given: bool,
    /// Raw TOML text of the file (empty when the file does not exist yet).
    raw: []const u8,
    /// Parsed settings (defaults when the file does not exist yet; null if the file on disk has errors).
    config: ?Config,
    /// Validation or syntax problem when the existing file on disk could not be parsed.
    parse_error: ?[]const u8 = null,
    /// True when this binary was built with PostgreSQL support (`-Dpg=true`).
    pg_enabled: bool = true,
};

/// Request body of `PUT /api/settings`: either raw TOML or structured settings.
pub const SettingsWriteRequest = struct {
    /// Raw TOML text to validate and save directly.
    raw: ?[]const u8 = null,
    /// Structured settings to format as TOML, validate, and save.
    config: ?Config = null,
};

/// How the web UI identifies itself in `hello` to operord.
pub fn webClientName(allocator: std.mem.Allocator, exe_name: []const u8, version: []const u8) std.mem.Allocator.Error![]u8 {
    return allocator.print("{s} web {s}", .{ exe_name, version });
}

/// How the gateway's `/repl` WebSocket identifies itself in `hello` to operord.
pub fn replClientName(allocator: std.mem.Allocator, exe_name: []const u8, version: []const u8) std.mem.Allocator.Error![]u8 {
    return allocator.print("{s} web REPL {s}", .{ exe_name, version });
}

test "client names derive from the configured executable name and version" {
    const gpa = std.testing.allocator;
    const web_name = try webClientName(gpa, "mycli", "2.3.4");
    defer gpa.free(web_name);
    try std.testing.expectEqualStrings("mycli web 2.3.4", web_name);

    const repl_name = try replClientName(gpa, "mycli", "2.3.4");
    defer gpa.free(repl_name);
    try std.testing.expectEqualStrings("mycli web REPL 2.3.4", repl_name);
}
