//! Wording tables, placeholder validation, and log line severity shared by the
//! CLI (`TextRenderer`, `diagnostic`) and the web UI (`/api/info` and
//! `web/src/lib/gateway.gen.ts`).
//!
//! Every template in the `.zon` wording tables is checked at comptime to use
//! only the placeholder syntax that both Zig's `std.fmt` and the page's `fill`
//! interpret identically: escaped braces (`{{`, `}}`) and named `{[name]s}` or
//! `{[name]d}` placeholders.
const std = @import("std");

/// The lines `operor run` prints for a run's events (`src/run_messages.zon`).
pub const run = @import("run_messages.zon");
/// The diagnostic message texts (`src/diagnostic_messages.zon`).
pub const diagnostics = @import("diagnostic_messages.zon");
/// The words around a diagnostic's message (`src/diagnostic_line.zon`).
pub const diagnostic_line = @import("diagnostic_line.zon");

/// Valid keys of `src/run_messages.zon`.
pub const RunMessageKey = std.meta.FieldEnum(@TypeOf(run));
/// Valid keys of `src/diagnostic_messages.zon`.
pub const DiagnosticMessageKey = std.meta.FieldEnum(@TypeOf(diagnostics));
/// Valid keys of `src/diagnostic_line.zon`.
pub const DiagnosticLineKey = std.meta.FieldEnum(@TypeOf(diagnostic_line));

/// Severities of a diagnostic (mirrors `protocol.diagnostic.Severity`).
pub const DiagnosticSeverity = enum {
    warning,
    fatal,
};

/// How severe a rendered log line is, decided from its leading tag or prefix.
/// Both the terminal (`TextRenderer.line`) and the web UI (`message_levels` /
/// `diagnostic_levels` in `/api/info`) color lines by this.
pub const LineLevel = enum {
    info,
    dry_run,
    warning,
    @"error",
};

/// Leading tag or severity prefix of `text` that a terminal colors
/// (`[WARN]`, `[ERROR]`, `[dry-run]`, `[PLAN]`, `error: `, `warning: `, ...),
/// or `""` when `text` has none.
pub fn leadingTag(text: []const u8) []const u8 {
    if (text.len > 0 and text[0] == '[') {
        if (std.mem.findScalar(u8, text, ']')) |end| return text[0 .. end + 1];
    }
    if (std.mem.startsWith(u8, text, "error: ")) return "error: ";
    if (std.mem.startsWith(u8, text, "warning: ")) return "warning: ";
    return "";
}

/// Severity level of a leading tag returned by `leadingTag`.
pub fn levelForTag(tag: []const u8) LineLevel {
    if (std.mem.eql(u8, tag, "[dry-run]")) return .dry_run;
    if (std.mem.eql(u8, tag, "[WARN]") or std.mem.eql(u8, tag, "warning: ")) return .warning;
    if (std.mem.eql(u8, tag, "[ERROR]") or std.mem.eql(u8, tag, "error: ")) return .@"error";
    return .info;
}

/// Severity level of a log line from its leading tag or prefix.
pub fn lineLevel(text: []const u8) LineLevel {
    return levelForTag(leadingTag(text));
}

/// One piece of a wording format string: plain text, an escaped brace
/// (`{{` or `}}`), or a named placeholder `{[name]s}` / `{[name]d}`.
pub const Token = union(enum) {
    literal: []const u8,
    escaped_brace: []const u8,
    placeholder: Placeholder,
};

pub const Placeholder = struct {
    /// Full `{[name]x}` slice including braces.
    raw: []const u8,
    /// Field name inside `[...]`.
    name: []const u8,
    /// Specifier after `]` (`"s"` or `"d"`).
    spec: []const u8,
};

pub const ParseError = error{
    /// A `}` that is not part of `}}` or a placeholder.
    UnmatchedClosingBrace,
    /// A `{` with no matching `}`.
    UnclosedBrace,
    /// A placeholder whose syntax is not `{[name]s}` or `{[name]d}`
    /// (for example positional `{s}`, width/alignment `{[count]d:>3}`,
    /// non-decimal specifier `{[n]x}`, or invalid field name).
    UnsupportedPlaceholder,
};

/// Iterates over the tokens of a wording format string, enforcing the shared
/// placeholder grammar used by Zig and the web UI.
pub const TemplateIterator = struct {
    fmt: []const u8,
    index: usize = 0,

    pub fn next(self: *TemplateIterator) ParseError!?Token {
        if (self.index >= self.fmt.len) return null;

        const start = self.index;
        if (self.fmt[start] != '{' and self.fmt[start] != '}') {
            while (self.index < self.fmt.len) : (self.index += 1) {
                switch (self.fmt[self.index]) {
                    '{', '}' => break,
                    else => {},
                }
            }
            return .{ .literal = self.fmt[start..self.index] };
        }

        const brace = self.fmt[start];
        if (start + 1 < self.fmt.len and self.fmt[start + 1] == brace) {
            self.index = start + 2;
            return .{ .escaped_brace = self.fmt[start .. start + 2] };
        }
        if (brace == '}') return error.UnmatchedClosingBrace;

        // Opening '{': find its closing '}'.
        var end = start + 1;
        while (end < self.fmt.len and self.fmt[end] != '}') : (end += 1) {
            if (self.fmt[end] == '{') return error.UnsupportedPlaceholder;
        }
        if (end >= self.fmt.len) return error.UnclosedBrace;

        const raw = self.fmt[start .. end + 1];
        const inner = self.fmt[start + 1 .. end];
        self.index = end + 1;

        const placeholder = parsePlaceholder(raw, inner) orelse return error.UnsupportedPlaceholder;
        return .{ .placeholder = placeholder };
    }
};

fn parsePlaceholder(raw: []const u8, inner: []const u8) ?Placeholder {
    if (inner.len < 4 or inner[0] != '[') return null;
    const close = std.mem.findScalarPos(u8, inner, 1, ']') orelse return null;
    const name = inner[1..close];
    if (!isIdentifier(name)) return null;
    const spec = inner[close + 1 ..];
    if (!std.mem.eql(u8, spec, "s") and !std.mem.eql(u8, spec, "d")) return null;
    return .{ .raw = raw, .name = name, .spec = spec };
}

fn isIdentifier(name: []const u8) bool {
    if (name.len == 0) return false;
    if (!(std.ascii.isAlphabetic(name[0]) or name[0] == '_')) return false;
    for (name[1..]) |c| {
        if (!(std.ascii.isAlphanumeric(c) or c == '_')) return false;
    }
    return true;
}

/// Checks that `fmt` uses only the placeholder syntax the web UI understands:
/// escaped braces (`{{`, `}}`) and named `{[name]s}` / `{[name]d}`.
pub fn validateFormat(fmt: []const u8) ParseError!void {
    var it: TemplateIterator = .{ .fmt = fmt };
    while (try it.next()) |_| {}
}

/// Comptime check that every string entry of a `.zon` wording table passes
/// `validateFormat`.
pub fn validateTable(comptime table: anytype) void {
    comptime {
        @setEvalBranchQuota(200_000);
        for (@typeInfo(@TypeOf(table)).@"struct".field_names) |name| {
            const entry: []const u8 = @field(table, name);
            validateFormat(entry) catch |err| @compileError(
                "invalid placeholder in wording entry '" ++ name ++ "' (" ++ @errorName(err) ++ "): \"" ++ entry ++ "\"",
            );
        }
    }
}

/// A JSON object keyed by every tag of enum `Key` with values of type `Value`.
/// Serializes via `serde` and emits `Record<Key, Value>` in TypeScript.
pub fn Record(comptime Key: type, comptime Value: type) type {
    return struct {
        pub const ts_record = .{ .Key = Key, .Value = Value };

        values: std.EnumArray(Key, Value),

        pub fn fromZon(comptime raw: anytype) @This() {
            var out: std.EnumArray(Key, Value) = undefined;
            inline for (@typeInfo(Key).@"enum".field_names) |name| {
                out.set(@field(Key, name), @field(raw, name));
            }
            return .{ .values = out };
        }

        pub fn get(self: @This(), key: Key) Value {
            return self.values.get(key);
        }

        pub fn zerdeSerialize(self: @This(), serializer: anytype) @TypeOf(serializer.*).Error!void {
            var ss = try serializer.beginStruct();
            inline for (@typeInfo(Key).@"enum".field_names) |name| {
                try ss.serializeField(name, self.values.get(@field(Key, name)));
            }
            return ss.end();
        }
    };
}

/// An open string-to-string JSON object (`Record<string, string>` in TypeScript).
pub const StringMap = struct {
    pub const ts_record = .{ .Key = []const u8, .Value = []const u8 };

    pub const Entry = struct {
        key: []const u8,
        value: []const u8,
    };

    entries: []const Entry,

    pub fn fromStruct(comptime raw: anytype) StringMap {
        const names = @typeInfo(@TypeOf(raw)).@"struct".field_names;
        const items = comptime items: {
            var out: [names.len]Entry = undefined;
            for (names, 0..) |name, i| out[i] = .{ .key = name, .value = @field(raw, name) };
            break :items out;
        };
        return .{ .entries = &items };
    }

    pub fn zerdeSerialize(self: StringMap, serializer: anytype) @TypeOf(serializer.*).Error!void {
        var ss = try serializer.beginStruct();
        for (self.entries) |entry| {
            try ss.serializeEntry(entry.key, entry.value);
        }
        return ss.end();
    }
};

/// Pre-built wording tables for `/api/info`.
pub const run_texts: Record(RunMessageKey, []const u8) = .fromZon(run);
pub const diagnostic_texts: Record(DiagnosticMessageKey, []const u8) = .fromZon(diagnostics);
pub const diagnostic_line_texts: Record(DiagnosticLineKey, []const u8) = .fromZon(diagnostic_line);

/// Line level of each entry in `src/run_messages.zon`, from `lineLevel`.
pub const run_levels: Record(RunMessageKey, LineLevel) = blk: {
    var out: std.EnumArray(RunMessageKey, LineLevel) = undefined;
    for (@typeInfo(RunMessageKey).@"enum".field_names) |name| {
        out.set(@field(RunMessageKey, name), lineLevel(@field(run, name)));
    }
    break :blk .{ .values = out };
};

/// Line level of each diagnostic severity, from `lineLevel` on `diagnostic_line.zon`.
pub const diagnostic_levels: Record(DiagnosticSeverity, LineLevel) = blk: {
    var out: std.EnumArray(DiagnosticSeverity, LineLevel) = undefined;
    for (@typeInfo(DiagnosticSeverity).@"enum".field_names) |name| {
        out.set(@field(DiagnosticSeverity, name), lineLevel(@field(diagnostic_line, name)));
    }
    break :blk .{ .values = out };
};

/// Version-mismatch advice format sent in `/api/info`, with `{[daemon_version]s}`
/// left for the page to fill from `hello`.
pub fn formatVersionMismatch(
    allocator: std.mem.Allocator,
    exe_name: []const u8,
    daemon_exe_name: []const u8,
    version: []const u8,
) std.mem.Allocator.Error![]u8 {
    return allocator.print(
        "{s} {{[daemon_version]s}} is running, but this page is from {s} {s}. Stop it with '{s} daemon stop' when no run is in progress.",
        .{ daemon_exe_name, exe_name, version, exe_name },
    );
}

comptime {
    validateTable(run);
    validateTable(diagnostics);
    validateTable(diagnostic_line);
    validateFormat("{[daemon_version]s} is running") catch unreachable;
}

test "validateFormat accepts valid wording templates and rejects unsupported std.fmt syntax" {
    try validateFormat("plain text");
    try validateFormat("variable '{[variable]s}' is not declared");
    try validateFormat("max buffer usage: {[used]d}/{[capacity]d} ({[percent]d}%)");
    try validateFormat("put {{run}} and {{recipe}} or '${{...}}' and closing '}}'");
    try validateFormat("escaped placeholder {{[a]s}} stays literal");

    // Width/alignment/fill/precision specifiers that the web UI's `fill` cannot format.
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("count: {[count]d:>3}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("count: {[count]d:0>2}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("value: {[val]d:.2}"));
    // Non-decimal / non-string specifiers or missing specifier.
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("hex: {[count]x}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("bin: {[count]b}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("raw: {[name]}"));
    // Positional or malformed field names.
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("positional {s}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("positional {[0]d}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("empty {[]s}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("bad name {[a-b]s}"));
    try std.testing.expectError(error.UnsupportedPlaceholder, validateFormat("nested {[a]{b}s}"));
    // Unbalanced braces.
    try std.testing.expectError(error.UnclosedBrace, validateFormat("unclosed {[name]s"));
    try std.testing.expectError(error.UnclosedBrace, validateFormat("lone { here"));
    try std.testing.expectError(error.UnmatchedClosingBrace, validateFormat("lone } here"));
    try std.testing.expectError(error.UnmatchedClosingBrace, validateFormat("extra {[a]s}}"));
}

test "lineLevel classifies leading tags and severity prefixes" {
    try std.testing.expectEqual(LineLevel.info, lineLevel("[PLAN] Expected iterations: 3"));
    try std.testing.expectEqual(LineLevel.info, lineLevel("[task] sweep"));
    try std.testing.expectEqual(LineLevel.info, lineLevel("[HINT] increase buffer size"));
    try std.testing.expectEqual(LineLevel.info, lineLevel("[SUMMARY] buffer capacity: 64"));
    try std.testing.expectEqual(LineLevel.info, lineLevel("[teardown]"));
    try std.testing.expectEqual(LineLevel.info, lineLevel("plain text"));
    try std.testing.expectEqual(LineLevel.dry_run, lineLevel("[dry-run] psu.yaml -> VOLT 5"));
    try std.testing.expectEqual(LineLevel.warning, lineLevel("[WARN] buffer usage high: 90%"));
    try std.testing.expectEqual(LineLevel.warning, lineLevel("warning: 'r.yaml': duplicate"));
    try std.testing.expectEqual(LineLevel.@"error", lineLevel("[ERROR] file sink write failed: NoSpaceLeft"));
    try std.testing.expectEqual(LineLevel.@"error", lineLevel("error: the run failed: unknown error"));

    try std.testing.expectEqual(LineLevel.dry_run, run_levels.get(.dry_run));
    try std.testing.expectEqual(LineLevel.warning, run_levels.get(.buffer_usage_high));
    try std.testing.expectEqual(LineLevel.info, run_levels.get(.buffer_hint));
    try std.testing.expectEqual(LineLevel.@"error", run_levels.get(.file_sink_write_failed));
    try std.testing.expectEqual(LineLevel.@"error", run_levels.get(.run_failed));
    try std.testing.expectEqual(LineLevel.warning, diagnostic_levels.get(.warning));
    try std.testing.expectEqual(LineLevel.@"error", diagnostic_levels.get(.fatal));
}

test "formatVersionMismatch produces a valid wording template" {
    const advice = try formatVersionMismatch(std.testing.allocator, "mycli", "mydaemon", "1.2.3");
    defer std.testing.allocator.free(advice);
    try validateFormat(advice);
    try std.testing.expectEqualStrings(
        "mydaemon {[daemon_version]s} is running, but this page is from mycli 1.2.3. Stop it with 'mycli daemon stop' when no run is in progress.",
        advice,
    );
}
