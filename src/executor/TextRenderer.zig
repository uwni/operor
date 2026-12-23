//! Renders run events as the text `operor run` prints. On a terminal it also
//! keeps the latest `pipeline.echo` values in a live area below the log.
const TextRenderer = @This();

const std = @import("std");
const messages_mod = @import("messages");
const protocol = @import("protocol");
const tty = @import("../tty.zig");
const diagnostic = @import("../diagnostic.zig");
const event = @import("event.zig");
const InstrumentSession = @import("InstrumentSession.zig");
/// The wording of every line, shared with the web UI.
pub const messages = messages_mod.run;

const ordinal = protocol.ordinal;

const task_tag = tty.styledText("[task]", .{.aqua});

allocator: std.mem.Allocator,
writer: *std.Io.Writer,
/// The live area is only drawn on terminals.
is_tty: bool,
/// Text of the live area currently on screen; empty when nothing is shown.
live: []u8 = &.{},
/// Number of lines the live area occupies on screen.
live_lines: usize = 0,

pub fn init(allocator: std.mem.Allocator, writer: *std.Io.Writer, is_tty: bool) TextRenderer {
    return .{ .allocator = allocator, .writer = writer, .is_tty = is_tty };
}

pub fn deinit(self: *TextRenderer) void {
    self.allocator.free(self.live);
}

pub fn sink(self: *TextRenderer) event.EventSink {
    return .{
        .ptr = self,
        .vtable = &.{ .emit = emit },
    };
}

fn emit(ctx: *anyopaque, ev: *const event.Event) void {
    const self: *TextRenderer = @ptrCast(@alignCast(ctx));
    // A broken output stream must not stop the run, so errors are dropped.
    self.render(ev) catch {};
    self.writer.flush() catch {};
}

fn render(self: *TextRenderer, ev: *const event.Event) !void {
    switch (ev.*) {
        .live => |live| {
            if (!self.is_tty) return;
            var text: std.Io.Writer.Allocating = .init(self.allocator);
            defer text.deinit();
            try writeLive(&text.writer, live);
            const new_live = try text.toOwnedSlice();
            try self.eraseLive();
            self.allocator.free(self.live);
            self.live = new_live;
            try self.drawLive();
        },
        .state => |state| if (state.status.isFinal()) {
            try self.eraseLive();
            self.allocator.free(self.live);
            self.live = &.{};
        },
        else => {
            // Log lines go above the live area.
            try self.eraseLive();
            try write(self.writer, ev.*);
            try self.drawLive();
        },
    }
}

fn eraseLive(self: *TextRenderer) !void {
    if (self.live_lines == 0) return;
    try tty.cursor.goUp(self.writer, self.live_lines);
    try tty.clear.toScreenEnd(self.writer);
    self.live_lines = 0;
}

fn drawLive(self: *TextRenderer) !void {
    if (self.live.len == 0) return;
    try self.writer.writeAll(self.live);
    self.live_lines = std.mem.count(u8, self.live, "\n");
}

/// Writes the lines `operor run` and `operor attach` print for `ev`, which
/// the web UI's `logLines` prints too (src/executor/event_lines.json holds
/// lines that both must print). Live values are not lines of the log: a
/// terminal shows them below it (`render`). A failed run's state prints the
/// line those commands end with, on standard error; other states print
/// nothing.
pub fn write(writer: *std.Io.Writer, ev: event.Event) !void {
    switch (ev) {
        .plan => |plan| {
            if (plan.expected_iterations) |total| {
                try writer.print(line(messages.plan), .{ .total = total });
            } else {
                try writer.print(line(messages.plan_unbounded), .{});
            }
            if (plan.data_file) |path| try writer.print(line(messages.plan_data_file), .{ .path = path });
            if (plan.database_file) |table| try writer.print(line(messages.plan_database_file), .{ .table = table });
        },
        .task => |task| try writer.print(line(messages.task), .{ .name = task.name }),
        .dry_run => |dry_run| try writer.print(line(messages.dry_run), .{ .adapter = dry_run.adapter, .command = dry_run.command }),
        .live => {},
        .warning => |warning| switch (warning) {
            .buffer_usage_high => |w| try writer.print(line(messages.buffer_usage_high) ++ line(messages.buffer_hint), .{ .percent = w.percent }),
            .frame_buffer_overflows => |w| try writer.print(line(messages.frame_buffer_overflows) ++ line(messages.buffer_hint), .{ .count = w.count }),
            .frame_buffer_full => try writer.print(line(messages.frame_buffer_full), .{}),
            .dropped_events => |w| try writer.print(line(messages.dropped_events), .{ .count = w.count }),
            .database_unreachable => |w| try writer.print(line(messages.database_unreachable), .{ .err = w.err }),
            .database_reachable => try writer.print(line(messages.database_reachable), .{}),
            .database_buffer_full => try writer.print(line(messages.database_buffer_full), .{}),
            .sampler_priority_denied => try writer.print(line(messages.sampler_priority_denied), .{}),
            .buffer_size_adjusted => |w| try writer.print(line(messages.buffer_size_adjusted), .{ .requested = w.requested, .actual = w.actual }),
        },
        .setup_error => |setup_error| switch (setup_error) {
            .adapter_dir => |e| try writer.print(line(messages.adapter_dir), .{ .path = e.path, .err = e.err }),
            .visa_library => |e| if (e.symbol) |symbol| {
                try writer.print(line(messages.visa_symbol_missing), .{ .symbol = symbol });
            } else if (e.path) |path| {
                try writer.print(line(messages.visa_library_not_at), .{ .path = path });
            } else {
                try writer.print(line(messages.visa_library_missing), .{});
            },
            .instrument_in_use => |e| try writer.print(line(messages.instrument_in_use), .{ .instrument = e.instrument, .resource = e.resource, .owner = e.owner }),
            .instrument_open => |e| try writer.print(line(messages.instrument_open), .{
                .instrument = e.instrument,
                .resource = e.resource,
                .reason = InstrumentSession.describeErrorName(e.err),
            }),
            .data_file_exists => |e| try writer.print(line(messages.data_file_exists), .{ .path = e.path }),
            .data_file => |e| try writer.print(line(messages.data_file), .{ .path = e.path, .err = e.err }),
            .database_not_configured => try writer.print(line(messages.database_not_configured), .{}),
            .database => |e| try writer.print(line(messages.database), .{ .server = e.server, .err = e.err }),
        },
        .diagnostic => |d| try diagnostic.write(writer, d.file_path, d.item),
        .run_error => |run_error| switch (run_error) {
            .file_sink_write_failed => |e| try writer.print(line(messages.file_sink_write_failed), .{ .err = e.err }),
            .database_write_failed => |e| try writer.print(line(messages.database_write_failed), .{ .frames = e.frames, .err = e.err }),
            .teardown_step_failed => |e| try writer.print(line(messages.teardown_step_failed), .{ .step = ordinal(e.step), .err = e.err }),
            .teardown_timed_out => |e| try writer.print(line(messages.teardown_timed_out), .{ .limit_s = e.limit_s, .step = ordinal(e.step) }),
        },
        .teardown => try writer.print(line(messages.teardown), .{}),
        .summary => |s| {
            try writer.print(line(messages.summary_strategy), .{ .policy = s.overflow_policy });
            try writer.print(line(messages.summary_capacity), .{ .capacity = s.buffer_capacity });
            try writer.print(line(messages.summary_max_usage), .{ .used = s.max_buffer_usage, .capacity = s.buffer_capacity, .percent = s.max_usage_percent });
            try writer.print(line(messages.summary_current_usage), .{ .used = s.current_buffer_usage, .capacity = s.buffer_capacity, .percent = s.current_usage_percent });
            try writer.print(line(messages.summary_overflows), .{ .count = s.frame_buffer_overflows });
            if (s.frame_buffer_overflows > 0) try writer.print(line(messages.buffer_hint), .{});
        },
        .state => |state| if (state.status == .failed) try writeRunFailed(writer, state.err),
    }
}

/// The line that ends `operor run` and `operor attach` when the run failed
/// with `err`, the error's name, which a failed state should have.
pub fn writeRunFailed(writer: *std.Io.Writer, err: ?[]const u8) !void {
    if (err) |name| return writer.print(line(messages.run_failed), .{ .err = name });
    try writer.print(line(messages.run_failed_unknown), .{});
}

/// Renders `ev` as plain text (without ANSI styles) for persisted logs
/// (`run_events` and ZIP `log.txt`). Non-failed `.state` transitions produce
/// `"state: <status>\n"` so lifecycle transitions remain visible in logs.
pub fn writePlain(allocator: std.mem.Allocator, writer: *std.Io.Writer, ev: event.Event) !void {
    var styled: std.Io.Writer.Allocating = .init(allocator);
    defer styled.deinit();
    try write(&styled.writer, ev);
    if (styled.written().len > 0) {
        try tty.writeWithoutStyles(writer, styled.written());
    } else if (ev == .state) {
        try writer.print("state: {s}\n", .{@tagName(ev.state.status)});
    }
}

/// `text` as the terminal shows it: its leading tag, "error: " or
/// "warning: " colored by `messages.lineLevel`, and a newline.
fn line(comptime text: []const u8) []const u8 {
    return comptime tty.styledLeadingTag(text) ++ "\n";
}

fn writeLive(writer: *std.Io.Writer, live: event.Live) !void {
    var name_width: usize = 0;
    for (live.values) |value| name_width = @max(name_width, value.name.len);

    try writer.print(task_tag ++ " {d} · {s}\n", .{ ordinal(live.task_index), live.task_name });
    for (live.values) |value| {
        try writer.print("  {s:<[2]}  =  {s}\n", .{ value.name, value.value, name_width });
    }
}

test "prints each event as the web UI does" {
    // web/src/lib/events.test.ts expects `logLines` to produce the same lines
    // and levels for these events.
    const serde = @import("serde");
    const testing = @import("../testing.zig");
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const Case = struct {
        event: event.Event,
        lines: []const []const u8,
        levels: []const messages_mod.LineLevel,
    };
    const cases = try serde.json.fromSlice([]const Case, arena, @embedFile("event_lines.json"));
    for (cases) |case| {
        try std.testing.expectEqual(case.lines.len, case.levels.len);
        var printed: std.Io.Writer.Allocating = .init(arena);
        try write(&printed.writer, case.event);
        var expected: std.Io.Writer.Allocating = .init(arena);
        for (case.lines) |text| try expected.writer.print("{s}\n", .{text});
        try std.testing.expectEqualStrings(expected.written(), try testing.withoutStyles(arena, printed.written()));

        // Verify each rendered line's leading ANSI color matches the expected LineLevel.
        var rendered_lines = std.mem.splitScalar(u8, std.mem.trimEnd(u8, printed.written(), "\n"), '\n');
        for (case.levels) |expected_level| {
            const styled_line = rendered_lines.next().?;
            const detected = levelFromAnsi(styled_line) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(expected_level, detected);
        }
        if (case.levels.len == 0) try std.testing.expectEqual(@as(usize, 0), printed.written().len);
    }
}

fn levelFromAnsi(styled_line: []const u8) ?messages_mod.LineLevel {
    inline for (@typeInfo(messages_mod.LineLevel).@"enum".field_names) |name| {
        const level = @field(messages_mod.LineLevel, name);
        if (std.mem.startsWith(u8, styled_line, comptime tty.attrPrefix(.{tty.levelAttr(level)}))) return level;
    }
    return null;
}

test "live values are only drawn on a terminal" {
    const gpa = std.testing.allocator;
    const values = [_]event.Live.Value{
        .{ .name = "v", .value = "1.5" },
        .{ .name = "current", .value = "0.2" },
    };
    const live: event.Event = .{ .live = .{ .task_index = 0, .task_name = "sweep", .values = &values } };

    {
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        var renderer: TextRenderer = .init(gpa, &out.writer, false);
        defer renderer.deinit();
        renderer.sink().emit(&live);
        try std.testing.expectEqual(@as(usize, 0), out.written().len);
    }

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var renderer: TextRenderer = .init(gpa, &out.writer, true);
    defer renderer.deinit();
    const s = renderer.sink();

    s.emit(&live);
    try std.testing.expect(std.mem.endsWith(u8, out.written(), "  v        =  1.5\n  current  =  0.2\n"));
    try std.testing.expectEqual(@as(usize, 3), renderer.live_lines);

    // A log line is written above the live area, which is drawn again below it.
    s.emit(&.{ .task = .{ .index = 1, .name = "next" } });
    const after_task = out.written();
    const task_pos = std.mem.findLast(u8, after_task, " next\n").?;
    try std.testing.expect(std.mem.findLast(u8, after_task, "current  =  0.2\n").? > task_pos);

    // The live area is removed when the run ends.
    s.emit(&.{ .state = .{ .status = .finished } });
    try std.testing.expectEqual(@as(usize, 0), renderer.live_lines);
    try std.testing.expectEqual(@as(usize, 0), renderer.live.len);
}
