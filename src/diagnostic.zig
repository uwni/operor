const std = @import("std");
const messages = @import("messages");
const protocol = @import("protocol");
const tty = @import("tty.zig");
const message_formats = messages.diagnostics;
const line_formats = messages.diagnostic_line;
const ordinal = protocol.ordinal;

comptime {
    const proto_severities = @typeInfo(protocol.diagnostic.Severity).@"enum".field_names;
    const msg_severities = @typeInfo(messages.DiagnosticSeverity).@"enum".field_names;
    if (proto_severities.len != msg_severities.len) @compileError("DiagnosticSeverity drifted from protocol.diagnostic.Severity");
    for (proto_severities, msg_severities) |a, b| {
        if (!std.mem.eql(u8, a, b)) @compileError("DiagnosticSeverity drifted from protocol.diagnostic.Severity");
    }
}

// The data types are part of the operord protocol; this file reports and
// renders them.
pub const Span = protocol.diagnostic.Span;
pub const Context = protocol.diagnostic.Context;
pub const Severity = protocol.diagnostic.Severity;
pub const SourceKind = protocol.diagnostic.SourceKind;
pub const Message = protocol.diagnostic.Message;
pub const Diagnostic = protocol.diagnostic.Diagnostic;

pub const Error = error{
    AnalysisFail,
    OutOfMemory,
};

pub const Reporter = struct {
    diagnostics: *anyopaque,
    vtable: *const VTable,
    context: Context = .{},
    source_kind: ?SourceKind = null,
    source: ?[]const u8 = null,

    pub const VTable = struct {
        add: *const fn (*anyopaque, Diagnostic) error{OutOfMemory}!void,
    };

    /// A reporter that drops every diagnostic.
    pub const discard: Reporter = .{
        .diagnostics = undefined,
        .vtable = &discard_vtable,
    };

    const discard_vtable = VTable{ .add = discardAdd };

    fn discardAdd(_: *anyopaque, _: Diagnostic) error{OutOfMemory}!void {}

    pub fn withContext(self: Reporter, context: Context) Reporter {
        var out = self;
        out.context = context;
        return out;
    }

    pub fn withSource(self: Reporter, source_kind: SourceKind, source: []const u8) Reporter {
        var out = self;
        out.source_kind = source_kind;
        out.source = source;
        return out;
    }

    pub fn withSourceKind(self: Reporter, source_kind: SourceKind) Reporter {
        var out = self;
        out.source_kind = source_kind;
        out.source = null;
        return out;
    }

    pub fn add(self: Reporter, severity: Severity, span: ?Span, message: Message) error{OutOfMemory}!void {
        try self.vtable.add(self.diagnostics, .{
            .severity = severity,
            .context = self.context,
            .source_kind = self.source_kind,
            .source = self.source,
            .span = span,
            .message = message,
        });
    }

    pub fn fail(self: Reporter, span: ?Span, message: Message) Error {
        self.add(.fatal, span, message) catch |err| return err;
        return error.AnalysisFail;
    }

    pub fn warn(self: Reporter, span: ?Span, message: Message) error{OutOfMemory}!void {
        try self.add(.warning, span, message);
    }
};

pub const Diagnostics = struct {
    writer: ?*std.Io.Writer,
    file_path: []const u8,
    count: usize = 0,

    pub fn init(writer: ?*std.Io.Writer, file_path: []const u8) Diagnostics {
        return .{ .writer = writer, .file_path = file_path };
    }

    pub fn deinit(_: *Diagnostics) void {}

    pub fn reporter(self: *Diagnostics) Reporter {
        return .{
            .diagnostics = @ptrCast(self),
            .vtable = &reporter_vtable,
        };
    }

    pub fn add(self: *Diagnostics, d: Diagnostic) error{OutOfMemory}!void {
        self.count += 1;
        const w = self.writer orelse return;
        write(w, self.file_path, d) catch {};
    }

    const reporter_vtable = Reporter.VTable{ .add = reportAdd };

    fn reportAdd(ctx: *anyopaque, d: Diagnostic) error{OutOfMemory}!void {
        const self: *Diagnostics = @ptrCast(@alignCast(ctx));
        try self.add(d);
    }
};

/// Writes `item` as one line of user-facing text: severity, `file_path`,
/// where in the recipe the problem is and what it concerns, the text it was
/// found in, then the message. The words are those of diagnostic_line.zon
/// and diagnostic_messages.zon; the web UI's `diagnosticLine` puts them
/// together in the same order, and src/executor/event_lines.json holds lines
/// that both must print.
pub fn write(writer: *std.Io.Writer, file_path: []const u8, item: Diagnostic) !void {
    switch (item.severity) {
        inline else => |severity| try writer.print(
            comptime tty.styledSeverity(@field(line_formats, @tagName(severity))),
            .{ .file = file_path },
        ),
    }
    try writePlace(writer, item.context);
    inline for (.{ "instrument_name", "adapter_name", "command_name", "argument_name", "variable_name" }) |field| {
        if (@field(item.context, field)) |name| try writer.print(@field(line_formats, field), .{ .name = name });
    }
    try writer.writeAll(": ");
    try writeSource(writer, item);
    try writeMessage(writer, item.message);
    try writer.writeByte('\n');
}

/// Where in the recipe `context` is: a task or the teardown, then maybe one
/// of its steps, which may be inside a parallel step.
fn writePlace(writer: *std.Io.Writer, context: Context) !void {
    if (context.teardown) {
        try writer.writeAll(line_formats.teardown);
    } else if (context.task_idx) |task| {
        try writer.print(line_formats.task, .{ .task = ordinal(task) });
    } else return;
    const step = context.step_idx orelse return;
    if (context.group_idx) |group| return writer.print(line_formats.group_step, .{ .group = ordinal(group), .step = ordinal(step) });
    try writer.print(line_formats.step, .{ .step = ordinal(step) });
}

/// The text `item` was found in, as far as it is known, and a colon: what
/// kind of text, the text and where in it. Spans count bytes of the text.
fn writeSource(writer: *std.Io.Writer, item: Diagnostic) !void {
    var parts: usize = 0;
    if (item.source_kind) |kind| switch (kind) {
        inline else => |known| if (@hasField(@TypeOf(line_formats), @tagName(known))) {
            try writer.writeAll(@field(line_formats, @tagName(known)));
            parts += 1;
        },
    };
    if (item.source) |source| {
        if (parts > 0) try writer.writeByte(' ');
        try writer.print(line_formats.source, .{ .source = source });
        parts += 1;
    }
    if (item.span) |span| {
        if (item.source == null or span.start <= item.source.?.len) {
            if (parts > 0) try writer.writeByte(' ');
            try writer.print(line_formats.byte, .{ .byte = span.start });
            parts += 1;
        }
    }
    if (parts > 0) try writer.writeAll(": ");
}

fn writeMessage(writer: *std.Io.Writer, message: Message) !void {
    switch (message) {
        inline else => |payload, tag| {
            const args = switch (@typeInfo(@TypeOf(payload))) {
                .void => .{},
                .@"struct" => payload,
                else => @compileError("diagnostic message payloads must be void or struct"),
            };
            const styled_fmt = comptime tty.styledPlaceholders(@field(message_formats, @tagName(tag)), .{.underline});
            try writer.print(styled_fmt, args);
        },
    }
}

test "document diagnostics do not add duplicate source separator" {
    const gpa = std.testing.allocator;

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var diagnostics = Diagnostics.init(&out.writer, "new.yaml");

    try diagnostics.add(.{
        .severity = .fatal,
        .source_kind = .recipe_document,
        .message = .{ .file_not_found = {} },
    });

    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "'new.yaml': file not found\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, ": :"));
}

test "diagnostic message payloads are underlined" {
    const gpa = std.testing.allocator;

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var diagnostics = Diagnostics.init(&out.writer, "recipe.yaml");

    try diagnostics.add(.{
        .severity = .fatal,
        .message = .{ .duplicate_parallel_instrument = .{ .instrument = "smu" } },
    });

    try std.testing.expect(std.mem.containsAtLeast(
        u8,
        out.written(),
        1,
        "parallel steps cannot use instrument '\x1b[4msmu\x1b[0m' more than once\n",
    ));
}

test "diagnostic escaped braces are not styled as placeholders" {
    const gpa = std.testing.allocator;

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var diagnostics = Diagnostics.init(&out.writer, "recipe.yaml");

    try diagnostics.add(.{
        .severity = .fatal,
        .message = .{ .missing_closing_brace = {} },
    });

    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "'recipe.yaml': missing closing '}'\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, "\x1b[4m"));
}

test "null writer discards output" {
    var diagnostics = Diagnostics.init(null, "");
    const reporter = diagnostics.reporter();

    try reporter.add(.warning, null, .{ .duplicate_record_column = .{ .column = "v" } });
    try std.testing.expectEqual(error.AnalysisFail, reporter.fail(null, .{ .missing_pipeline = {} }));

    try std.testing.expectEqual(@as(usize, 2), diagnostics.count);
}
