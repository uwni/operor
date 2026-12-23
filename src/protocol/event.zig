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
const value = @import("value.zig");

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
    /// Emitted once the run is prepared, before it starts.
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
    /// The recipe's teardown steps start, after the tasks however they ended.
    teardown: Teardown,
    /// The run changed state. A final state is always the run's last event.
    state: State,

    pub const serde = .{ .tag = .adjacent, .tag_field = "type", .content_field = "data" };

    /// Deep-copies the event so that it owns every slice it references.
    pub fn clone(ev: Event, allocator: std.mem.Allocator) std.mem.Allocator.Error!Event {
        return value.clone(Event, allocator, ev);
    }

    /// Frees an event returned by `clone`.
    pub fn deinit(ev: *Event, allocator: std.mem.Allocator) void {
        value.free(Event, allocator, ev.*);
        ev.* = undefined;
    }
};

pub const Plan = struct {
    /// Null when the run continues until it is stopped or reaches a time limit.
    expected_iterations: ?u64,
    /// The file the run writes its frames to, `pipeline.file_path` with its
    /// placeholders filled in. Null when the recipe has none and in dry runs.
    data_file: ?[]const u8 = null,
    /// The SQLite file the run writes its frames to.
    /// Null when database storage is not enabled or in dry runs.
    database_file: ?[]const u8 = null,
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
    /// The database could not be reached while writing frames; frames are
    /// buffered in memory until it comes back.
    database_unreachable: struct { err: []const u8 },
    /// The database became reachable again after `database_unreachable`.
    database_reachable,
    /// The database frame buffer filled up, so the run stops scheduling new work.
    database_buffer_full,
    /// The OS denied raising the sampler thread's scheduling priority.
    sampler_priority_denied,
    /// The requested `pipeline.buffer_size` was rounded up to a power of two (at least 64).
    buffer_size_adjusted: struct { requested: usize, actual: usize },

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const SetupError = union(enum) {
    /// The adapter directory could not be opened; `err` is the error name.
    adapter_dir: struct { path: []const u8, err: []const u8 },
    /// The VISA library could not be loaded. `path` is the library that was
    /// tried, or null when the platform defaults were searched. `symbol` is
    /// set when the library was found but lacks that function.
    visa_library: struct { path: ?[]const u8, symbol: ?[]const u8 },
    /// An instrument of the recipe could not be opened; `err` is the error
    /// name, `InstrumentLocked` when another session uses the instrument.
    instrument_open: struct { instrument: []const u8, resource: []const u8, err: []const u8 },
    /// An instrument of the recipe is used by another run or session of the
    /// same process, which `owner` names.
    instrument_in_use: struct { instrument: []const u8, resource: []const u8, owner: []const u8 },
    /// The run's data file, `pipeline.file_path` with its placeholders filled
    /// in, already exists. A run never overwrites one.
    data_file_exists: struct { path: []const u8 },
    /// The run's data file could not be created; `err` is the error name.
    data_file: struct { path: []const u8, err: []const u8 },
    /// The recipe enabled `pipeline.database`, but the host supplies no storage.
    database_not_configured,
    /// The database could not be prepared for the run; `server` omits credentials.
    database: struct { server: []const u8, err: []const u8 },

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const Teardown = struct {};

pub const Diagnostic = struct {
    /// Recipe the diagnostic belongs to.
    file_path: []const u8,
    item: diagnostic.Diagnostic,
};

pub const RunError = union(enum) {
    /// Writing to `pipeline.file_path` failed; `err` is the error name.
    file_sink_write_failed: struct { err: []const u8 },
    /// Writing frames to the database failed and `frames` were not written.
    database_write_failed: struct { err: []const u8, frames: u64 },
    /// Teardown step `step` failed; the steps after it still ran. `err` is
    /// the error name.
    teardown_step_failed: struct { step: usize, err: []const u8 },
    /// The teardown took longer than the `limit_s` seconds it may take, so
    /// steps from `step` on did not run.
    teardown_timed_out: struct { step: usize, limit_s: u64 },

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const Summary = struct {
    overflow_policy: []const u8 = "warn_and_stop",
    buffer_capacity: usize,
    max_buffer_usage: usize,
    current_buffer_usage: usize,
    frame_buffer_overflows: u64,
    /// The two usages as a share of the capacity, rounded down.
    max_usage_percent: u8,
    current_usage_percent: u8,
};

pub const State = struct {
    status: Status,
    /// Name of the error the run failed with; set when `status` is `failed`.
    err: ?[]const u8 = null,
};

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
