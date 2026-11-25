//! Renders run events as the text `operor run` prints. On a terminal it also
//! keeps the latest `pipeline.echo` values in a live area below the log.
const TextRenderer = @This();

const std = @import("std");
const tty = @import("../tty.zig");
const diagnostic = @import("../diagnostic.zig");
const event = @import("event.zig");
const pipeline = @import("pipeline/root.zig");
const scheduler = @import("scheduler.zig");
const InstrumentSession = @import("InstrumentSession.zig");
/// The wording of every line, shared with the web UI.
pub const messages = @import("../run_messages.zon");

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

/// Writes the text `operor run` prints for `ev`, without live-area handling.
/// `state` events print nothing.
pub fn write(writer: *std.Io.Writer, ev: event.Event) !void {
    switch (ev) {
        .plan => |plan| {
            if (plan.expected_iterations) |total| {
                try writer.print(line(messages.plan), .{ .total = total });
            } else {
                try writer.print(line(messages.plan_unbounded), .{});
            }
            if (plan.data_file) |path| try writer.print(line(messages.plan_data_file), .{ .path = path });
        },
        .task => |task| try writer.print(line(messages.task), .{ .name = task.name }),
        .dry_run => |dry_run| try writer.print(line(messages.dry_run), .{ .adapter = dry_run.adapter, .command = dry_run.command }),
        .live => |live| try writeLive(writer, live),
        .warning => |warning| switch (warning) {
            .buffer_usage_high => |w| try writer.print(line(messages.buffer_usage_high) ++ line(messages.buffer_hint), .{ .percent = w.percent }),
            .frame_buffer_overflows => |w| try writer.print(line(messages.frame_buffer_overflows) ++ line(messages.buffer_hint), .{ .count = w.count }),
            .frame_buffer_full => try writer.print(line(messages.frame_buffer_full), .{}),
            .dropped_events => |w| try writer.print(line(messages.dropped_events), .{ .count = w.count }),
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
        },
        .diagnostic => |d| try diagnostic.write(writer, d.file_path, d.item),
        .run_error => |run_error| switch (run_error) {
            .file_sink_write_failed => |e| try writer.print(line(messages.file_sink_write_failed), .{ .err = e.err }),
            .teardown_step_failed => |e| try writer.print(line(messages.teardown_step_failed), .{ .step = e.step, .err = e.err }),
            .teardown_timed_out => |e| try writer.print(line(messages.teardown_timed_out), .{
                .limit_s = e.limit_s orelse @as(u64, @intCast(scheduler.teardown_timeout.toSeconds())),
                .step = e.step,
            }),
        },
        .teardown => try writer.print(line(messages.teardown), .{}),
        .summary => |s| {
            try writer.print(line(messages.summary_strategy), .{});
            try writer.print(line(messages.summary_capacity), .{ .capacity = s.buffer_capacity });
            try writer.print(line(messages.summary_max_usage), .{
                .used = s.max_buffer_usage,
                .capacity = s.buffer_capacity,
                .percent = s.max_usage_percent orelse pipeline.usagePercent(s.max_buffer_usage, s.buffer_capacity),
            });
            try writer.print(line(messages.summary_current_usage), .{
                .used = s.current_buffer_usage,
                .capacity = s.buffer_capacity,
                .percent = s.current_usage_percent orelse pipeline.usagePercent(s.current_buffer_usage, s.buffer_capacity),
            });
            try writer.print(line(messages.summary_overflows), .{ .count = s.frame_buffer_overflows });
            if (s.frame_buffer_overflows > 0) try writer.print(line(messages.buffer_hint), .{});
        },
        .state => {},
    }
}

/// The line that ends `operor run` and `operor attach` when the run failed.
pub fn writeRunFailed(writer: *std.Io.Writer, err: []const u8) !void {
    try writer.print(line(messages.run_failed), .{ .err = err });
}

/// `text` as the terminal shows it: its leading tag, "error: " or
/// "warning: " colored, and a newline.
fn line(comptime text: []const u8) []const u8 {
    comptime {
        if (std.mem.startsWith(u8, text, "error: ")) return tty.error_prefix ++ text["error: ".len..] ++ "\n";
        if (std.mem.startsWith(u8, text, "warning: ")) return tty.warning_prefix ++ text["warning: ".len..] ++ "\n";
        if (text.len > 0 and text[0] == '[') {
            const end = std.mem.indexOfScalar(u8, text, ']').? + 1;
            const tag = text[0..end];
            const styled_tag = if (std.mem.eql(u8, tag, "[dry-run]"))
                tty.styledText(tag, .{.fuchsia})
            else if (std.mem.eql(u8, tag, "[WARN]"))
                tty.styledText(tag, .{.yellow})
            else if (std.mem.eql(u8, tag, "[ERROR]"))
                tty.styledText(tag, .{.red})
            else
                tty.styledText(tag, .{.aqua});
            return styled_tag ++ text[end..] ++ "\n";
        }
        return text ++ "\n";
    }
}

fn writeLive(writer: *std.Io.Writer, live: event.Live) !void {
    var name_width: usize = 0;
    for (live.values) |value| name_width = @max(name_width, value.name.len);

    try writer.print(task_tag ++ " {d} · {s}\n", .{ live.task_index + 1, live.task_name });
    for (live.values) |value| {
        try writer.print("  {s:<[2]}  =  {s}\n", .{ value.name, value.value, name_width });
    }
}

test "renders log events as text" {
    const gpa = std.testing.allocator;
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var renderer: TextRenderer = .init(gpa, &out.writer, false);
    defer renderer.deinit();
    const s = renderer.sink();

    s.emit(&.{ .plan = .{ .expected_iterations = 3, .data_file = "/data/sweep-1.csv" } });
    s.emit(&.{ .dry_run = .{ .adapter = "psu.yaml", .command = "VOLT 5" } });
    s.emit(&.{ .summary = .{ .buffer_capacity = 64, .max_buffer_usage = 16, .current_buffer_usage = 0, .frame_buffer_overflows = 0 } });

    const text = out.written();
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, " Expected iterations: 3\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, " Data file: /data/sweep-1.csv\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, " psu.yaml -> VOLT 5\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, " max buffer usage: 16/64 (25%)\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, text, 1, "[HINT]"));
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
    const task_pos = std.mem.lastIndexOf(u8, after_task, " next\n").?;
    try std.testing.expect(std.mem.lastIndexOf(u8, after_task, "current  =  0.2\n").? > task_pos);

    // The live area is removed when the run ends.
    s.emit(&.{ .state = .{ .status = .finished } });
    try std.testing.expectEqual(@as(usize, 0), renderer.live_lines);
    try std.testing.expectEqual(@as(usize, 0), renderer.live.len);
}
