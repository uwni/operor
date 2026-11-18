//! What a run reports while it is prepared and executed. `operor run` renders
//! these events as text; operord keeps them in the run's event log and sends
//! them to its clients.
//!
//! In JSON an event is `{"type": <tag>, "data": <payload>}`. Payloads that
//! are unions put their own tag in a `kind` field:
//! `{"type":"warning","data":{"kind":"buffer_usage_high","percent":92}}`.
//! Errors are sent by name, e.g. `"FileNotFound"`.
const std = @import("std");
const diagnostic = @import("diagnostic.zig");

/// Lifecycle state of a run.
pub const Status = enum(u8) {
    /// Prepared (recipe compiled, instruments open) but not started.
    ready,
    running,
    /// Cancellation was requested; the run stops at its next safe point.
    stopping,
    finished,
    failed,
    cancelled,

    pub fn isFinal(status: Status) bool {
        return switch (status) {
            .finished, .failed, .cancelled => true,
            .ready, .running, .stopping => false,
        };
    }
};

pub const Event = union(enum) {
    /// Emitted once before the run starts.
    plan: Plan,
    /// A task started executing.
    task: Task,
    /// A command that was rendered but not sent because the run is a dry run.
    dry_run: DryRun,
    /// Current values of the recipe's `pipeline.echo` variables.
    live: Live,
    warning: Warning,
    /// The run could not be prepared for a reason outside the recipe itself.
    setup_error: SetupError,
    /// A recipe or adapter problem found while preparing the run.
    diagnostic: Diagnostic,
    /// An error that occurred while the run was in progress.
    run_error: RunError,
    /// Pipeline statistics, emitted once after the run stopped.
    summary: Summary,
    /// The run changed state. A final state is always the run's last event.
    state: State,

    pub const serde = .{ .tag = .adjacent, .tag_field = "type", .content_field = "data" };

    /// Deep-copies the event so that it owns every slice it references.
    pub fn clone(ev: Event, allocator: std.mem.Allocator) std.mem.Allocator.Error!Event {
        var copy: Event = undefined;
        try cloneInto(Event, allocator, &copy, ev);
        return copy;
    }

    /// Frees an event returned by `clone`.
    pub fn deinit(ev: *Event, allocator: std.mem.Allocator) void {
        freeValue(Event, allocator, ev.*);
        ev.* = undefined;
    }
};

pub const Plan = struct {
    /// Null when the run continues until it is stopped or reaches a time limit.
    expected_iterations: ?u64,
};

pub const Task = struct {
    index: usize,
    name: []const u8,
};

pub const DryRun = struct {
    adapter: []const u8,
    command: []const u8,
};

pub const Live = struct {
    task_index: usize,
    task_name: []const u8,
    values: []const Value,

    pub const Value = struct {
        name: []const u8,
        value: []const u8,
    };
};

pub const Warning = union(enum) {
    /// The frame buffer is fuller than `pipeline.warn_usage_percent`.
    buffer_usage_high: struct { percent: u8 },
    /// Frames were dropped because the frame buffer was full.
    frame_buffer_overflows: struct { count: u64 },
    /// The frame buffer is full, so the run stops scheduling new work.
    frame_buffer_full,
    /// Events were lost because the event queue was full.
    dropped_events: struct { count: u64 },

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const SetupError = union(enum) {
    /// The adapter directory could not be opened; `err` is the error name.
    adapter_dir: struct { path: []const u8, err: []const u8 },
    /// The VISA library could not be loaded. `path` is the library that was
    /// tried, or null when the platform defaults were searched. `symbol` is
    /// set when the library was found but lacks that function.
    visa_library: struct { path: ?[]const u8, symbol: ?[]const u8 },

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const Diagnostic = struct {
    /// Recipe the diagnostic belongs to.
    file_path: []const u8,
    item: diagnostic.Diagnostic,
};

pub const RunError = union(enum) {
    /// Writing to `pipeline.file_path` failed; `err` is the error name.
    file_sink_write_failed: struct { err: []const u8 },

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const Summary = struct {
    buffer_capacity: usize,
    max_buffer_usage: usize,
    current_buffer_usage: usize,
    frame_buffer_overflows: u64,
};

pub const State = struct {
    status: Status,
    /// Name of the error the run failed with; set when `status` is `failed`.
    err: ?[]const u8 = null,
};

/// Deep-copies `value` into `dest`.
fn cloneInto(comptime T: type, allocator: std.mem.Allocator, dest: *T, value: T) std.mem.Allocator.Error!void {
    switch (@typeInfo(T)) {
        .void, .bool, .int, .float, .@"enum" => dest.* = value,
        .optional => |info| {
            if (value) |child| {
                var copy: info.child = undefined;
                try cloneInto(info.child, allocator, &copy, child);
                dest.* = copy;
            } else {
                dest.* = null;
            }
        },
        .pointer => |info| {
            if (info.size != .slice) @compileError("events cannot hold " ++ @typeName(T));
            if (info.child == u8) {
                dest.* = try allocator.dupe(u8, value);
                return;
            }
            const items = try allocator.alloc(info.child, value.len);
            var cloned: usize = 0;
            errdefer {
                for (items[0..cloned]) |item| freeValue(info.child, allocator, item);
                allocator.free(items);
            }
            for (value, items) |item, *out| {
                try cloneInto(info.child, allocator, out, item);
                cloned += 1;
            }
            dest.* = items;
        },
        .@"struct" => |info| {
            // Fields that are not cloned yet still borrow from `value`.
            dest.* = value;
            var cloned: usize = 0;
            errdefer inline for (info.field_names, info.field_types, 0..) |name, Field, i| {
                if (i < cloned) freeValue(Field, allocator, @field(dest.*, name));
            };
            inline for (info.field_names, info.field_types, 0..) |name, Field, i| {
                try cloneInto(Field, allocator, &@field(dest.*, name), @field(value, name));
                cloned = i + 1;
            }
        },
        .@"union" => switch (value) {
            inline else => |payload, tag| {
                var copy: @TypeOf(payload) = undefined;
                try cloneInto(@TypeOf(payload), allocator, &copy, payload);
                dest.* = @unionInit(T, @tagName(tag), copy);
            },
        },
        else => @compileError("events cannot hold " ++ @typeName(T)),
    }
}

fn freeValue(comptime T: type, allocator: std.mem.Allocator, value: T) void {
    switch (@typeInfo(T)) {
        .void, .bool, .int, .float, .@"enum" => {},
        .optional => |info| if (value) |child| freeValue(info.child, allocator, child),
        .pointer => |info| {
            if (info.child != u8) {
                for (value) |item| freeValue(info.child, allocator, item);
            }
            allocator.free(value);
        },
        .@"struct" => |info| inline for (info.field_names, info.field_types) |name, Field| {
            freeValue(Field, allocator, @field(value, name));
        },
        .@"union" => switch (value) {
            inline else => |payload| freeValue(@TypeOf(payload), allocator, payload),
        },
        else => @compileError("events cannot hold " ++ @typeName(T)),
    }
}

test "cloned events own their data" {
    const gpa = std.testing.allocator;

    var name_buf = "voltage".*;
    var value_buf = "1.25".*;
    const values = [_]Live.Value{.{ .name = &name_buf, .value = &value_buf }};
    var live = try (Event{ .live = .{ .task_index = 0, .task_name = "sweep", .values = &values } }).clone(gpa);
    defer live.deinit(gpa);

    name_buf[0] = 'X';
    value_buf[0] = '9';
    try std.testing.expectEqualStrings("voltage", live.live.values[0].name);
    try std.testing.expectEqualStrings("1.25", live.live.values[0].value);
    try std.testing.expectEqualStrings("sweep", live.live.task_name);
}

test "cloning a diagnostic copies message payloads" {
    const gpa = std.testing.allocator;

    var instrument_buf = "psu".*;
    var ev = try (Event{ .diagnostic = .{
        .file_path = "recipe.yaml",
        .item = .{
            .severity = .fatal,
            .context = .{ .task_idx = 2, .instrument_name = "psu" },
            .source = "1 / 0",
            .span = diagnostic.Span.at(4),
            .message = .{ .instrument_not_found = .{ .instrument = &instrument_buf } },
        },
    } }).clone(gpa);
    defer ev.deinit(gpa);

    instrument_buf[0] = 'X';
    const item = ev.diagnostic.item;
    try std.testing.expectEqualStrings("psu", item.message.instrument_not_found.instrument);
    try std.testing.expectEqualStrings("1 / 0", item.source.?);
    try std.testing.expectEqual(@as(?usize, 2), item.context.task_idx);
    try std.testing.expectEqual(@as(usize, 4), item.span.?.start);
}

test "cloning frees partial copies when allocation fails" {
    const values = [_]Live.Value{
        .{ .name = "a", .value = "1" },
        .{ .name = "b", .value = "2" },
    };
    const ev: Event = .{ .live = .{ .task_index = 0, .task_name = "t", .values = &values } };

    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });
        var copy = ev.clone(failing.allocator()) catch continue;
        copy.deinit(failing.allocator());
        break;
    }
}

test "events have the documented JSON shape and survive a round trip" {
    const serde = @import("serde");
    const gpa = std.testing.allocator;
    const cases = [_]struct { Event, []const u8 }{
        .{ .{ .task = .{ .index = 1, .name = "sweep" } }, "{\"type\":\"task\",\"data\":{\"index\":1,\"name\":\"sweep\"}}" },
        .{ .{ .warning = .frame_buffer_full }, "{\"type\":\"warning\",\"data\":{\"kind\":\"frame_buffer_full\"}}" },
        .{
            .{ .setup_error = .{ .adapter_dir = .{ .path = "/a", .err = "FileNotFound" } } },
            "{\"type\":\"setup_error\",\"data\":{\"kind\":\"adapter_dir\",\"path\":\"/a\",\"err\":\"FileNotFound\"}}",
        },
        .{ .{ .state = .{ .status = .finished } }, "{\"type\":\"state\",\"data\":{\"status\":\"finished\",\"err\":null}}" },
    };
    for (cases) |case| {
        const json = try serde.json.toSlice(gpa, case[0]);
        defer gpa.free(json);
        try std.testing.expectEqualStrings(case[1], json);
    }

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const diagnostic_json = try serde.json.toSlice(arena.allocator(), Event{ .diagnostic = .{
        .file_path = "r.yaml",
        .item = .{
            .severity = .fatal,
            .context = .{ .task_idx = 0 },
            .source = "1 / 0",
            .span = .{ .start = 4, .end = 5 },
            .message = .{ .unknown_variable = .{ .variable = "v" } },
        },
    } });
    const parsed = try serde.json.fromSlice(Event, arena.allocator(), diagnostic_json);
    try std.testing.expectEqualStrings("v", parsed.diagnostic.item.message.unknown_variable.variable);
    try std.testing.expectEqual(@as(?usize, 0), parsed.diagnostic.item.context.task_idx);
    try std.testing.expectEqual(@as(usize, 5), parsed.diagnostic.item.span.?.end);
}
