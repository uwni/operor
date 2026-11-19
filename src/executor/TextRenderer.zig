//! Renders run events as the text `operor run` prints. On a terminal it also
//! keeps the latest `pipeline.echo` values in a live area below the log.
const TextRenderer = @This();

const std = @import("std");
const tty = @import("../tty.zig");
const diagnostic = @import("../diagnostic.zig");
const visa_loader = @import("../visa/loader.zig");
const event = @import("event.zig");
const pipeline = @import("pipeline/root.zig");

const plan_tag = tty.styledText("[PLAN]", .{.aqua});
const scheduler = @import("scheduler.zig");
const task_tag = tty.styledText("[task]", .{.aqua});
const teardown_tag = tty.styledText("[teardown]", .{.aqua});
const dry_run_tag = tty.styledText("[dry-run]", .{.fuchsia});
const warn_tag = tty.styledText("[WARN]", .{.yellow});
const error_tag = tty.styledText("[ERROR]", .{.red});
const summary_tag = tty.styledText("[SUMMARY]", .{.aqua});
const buffer_hint = tty.styledText("[HINT]", .{.aqua}) ++ " increase buffer size or reduce sampling rate\n";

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
        .plan => |plan| if (plan.expected_iterations) |total| {
            try writer.print(plan_tag ++ " Expected iterations: {d}\n", .{total});
        } else {
            try writer.writeAll(plan_tag ++ " Expected iterations: Unknown (running until manual stop or time limit)\n");
        },
        .task => |task| try writer.print(task_tag ++ " {s}\n", .{task.name}),
        .dry_run => |dry_run| try writer.print(dry_run_tag ++ " {s} -> {s}\n", .{ dry_run.adapter, dry_run.command }),
        .live => |live| try writeLive(writer, live),
        .warning => |warning| switch (warning) {
            .buffer_usage_high => |w| try writer.print(warn_tag ++ " buffer usage high: {d}%\n" ++ buffer_hint, .{w.percent}),
            .frame_buffer_overflows => |w| try writer.print(warn_tag ++ " frame buffer overflows: {d}\n" ++ buffer_hint, .{w.count}),
            .frame_buffer_full => try writer.writeAll(warn_tag ++ " frame buffer overflow; stopping run\n"),
            .dropped_events => |w| try writer.print(warn_tag ++ " dropped log messages: {d}\n", .{w.count}),
        },
        .setup_error => |setup_error| switch (setup_error) {
            .adapter_dir => |e| try writer.print(
                tty.error_prefix ++ "cannot open adapter directory '{s}': {s}\n",
                .{ e.path, e.err },
            ),
            .visa_library => |e| {
                const load_diag: visa_loader.LoadDiagnostic = .{ .path = e.path, .symbol = e.symbol };
                try load_diag.write(writer, if (e.symbol != null) error.VisaSymbolMissing else error.VisaLibraryNotFound);
            },
            .instrument_in_use => |e| try writer.print(
                tty.error_prefix ++ "cannot use instrument '{s}' at '{s}': {s} is using it\n",
                .{ e.instrument, e.resource, e.owner },
            ),
            .instrument_open => |e| if (std.mem.eql(u8, e.err, "InstrumentLocked")) try writer.print(
                tty.error_prefix ++ "cannot open instrument '{s}' at '{s}': another program or VISA session is using it\n",
                .{ e.instrument, e.resource },
            ) else try writer.print(
                tty.error_prefix ++ "cannot open instrument '{s}' at '{s}': {s}\n",
                .{ e.instrument, e.resource, e.err },
            ),
        },
        .diagnostic => |d| try diagnostic.write(writer, d.file_path, d.item),
        .run_error => |run_error| switch (run_error) {
            .file_sink_write_failed => |e| try writer.print(error_tag ++ " file sink write failed: {s}\n", .{e.err}),
            .teardown_step_failed => |e| try writer.print(error_tag ++ " teardown step {d} failed: {s}\n", .{ e.step, e.err }),
            .teardown_timed_out => |e| try writer.print(error_tag ++ " teardown took longer than {d} s; steps from {d} on did not run\n", .{
                scheduler.teardown_timeout.toSeconds(),
                e.step,
            }),
        },
        .teardown => try writer.writeAll(teardown_tag ++ "\n"),
        .summary => |s| {
            try writer.writeAll(summary_tag ++ " overflow strategy: warn_and_stop\n");
            try writer.print(summary_tag ++ " buffer capacity: {d}\n", .{s.buffer_capacity});
            try writer.print(summary_tag ++ " max buffer usage: {d}/{d} ({d}%)\n", .{
                s.max_buffer_usage,
                s.buffer_capacity,
                pipeline.usagePercent(s.max_buffer_usage, s.buffer_capacity),
            });
            try writer.print(summary_tag ++ " current usage ratio: {d}/{d} ({d}%)\n", .{
                s.current_buffer_usage,
                s.buffer_capacity,
                pipeline.usagePercent(s.current_buffer_usage, s.buffer_capacity),
            });
            try writer.print(summary_tag ++ " frame buffer overflows: {d}\n", .{s.frame_buffer_overflows});
            if (s.frame_buffer_overflows > 0) try writer.writeAll(buffer_hint);
        },
        .state => {},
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

    s.emit(&.{ .plan = .{ .expected_iterations = 3 } });
    s.emit(&.{ .dry_run = .{ .adapter = "psu.yaml", .command = "VOLT 5" } });
    s.emit(&.{ .summary = .{ .buffer_capacity = 64, .max_buffer_usage = 16, .current_buffer_usage = 0, .frame_buffer_overflows = 0 } });

    const text = out.written();
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, " Expected iterations: 3\n"));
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
