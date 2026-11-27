//! Abstract optional run-storage boundary (`RunStore`).
//!
//! Core execution (`src/executor/`) depends ONLY on this interface and
//! `executor/pipeline/FrameSink.zig` — never on any database driver. Concrete
//! backends (such as `src/store/postgres/`) live in separate modules and are
//! injected through `Env.Options.store`.
const RunStore = @This();

const std = @import("std");
const protocol = @import("protocol");
const recipe_compiled = @import("../recipe/compiled.zig");
const pipeline_mod = @import("../executor/pipeline/root.zig");

pub const FrameSink = pipeline_mod.FrameSink;
pub const ColumnType = recipe_compiled.ColumnType;
pub const Status = protocol.event.Status;

/// Exact text of one adapter file captured when a run was compiled.
pub const AdapterSnapshot = struct {
    name: []const u8,
    source: []const u8,
};

/// Metadata and schema information passed to `prepareRun` when a run with
/// `pipeline.database` starts.
pub const RunMeta = struct {
    run_id: []const u8,
    recipe_name: []const u8,
    recipe_path: []const u8,
    recipe_source: []const u8,
    adapters: []const AdapterSnapshot,
    owner: ?[]const u8 = null,
    note: ?[]const u8 = null,
    dry_run: bool = false,
    created_at_ms: i64,
    /// Optional per-recipe override from `pipeline.database.schema`.
    schema_override: ?[]const u8 = null,
    /// Optional per-recipe prefix from `pipeline.database.prefix`.
    table_prefix: ?[]const u8 = null,
    /// Recorded column names in frame order.
    columns: []const []const u8,
    /// Inferred column types aligned with `columns`.
    column_types: []const ColumnType,
    /// Ring-buffer capacity for asynchronous batch writing.
    buffer_size: usize,
};

/// Returned by `prepareRun` once metadata and the per-run data table exist.
pub const PreparedRun = struct {
    /// Fully qualified table name (`<schema>.<table>`), owned by `allocator`.
    table_name: []u8,
    /// Frame sink handed to `pipeline.Runtime` (which calls `destroy`).
    sink: FrameSink,
};

/// Final state recorded when a prepared run finishes, fails, or is cancelled.
pub const FinishInfo = struct {
    run_id: []const u8,
    status: Status,
    finished_at_ms: i64,
    err: ?[]const u8 = null,
};

/// Sanitized description of why `prepareRun` failed. Strings are allocated in
/// the `problem_arena` passed to `prepareRun` (or static).
pub const PrepareProblem = struct {
    server: []const u8 = "",
    err: []const u8 = "",
};

ptr: *anyopaque,
vtable: *const VTable,

pub const VTable = struct {
    /// Sanitized destination label (never contains credentials), for `daemon.status`.
    name: *const fn (ptr: *const anyopaque) []const u8,
    /// Prepares storage for one run (snapshots, run row, per-run data table)
    /// and returns a `FrameSink` for streaming frames.
    prepareRun: *const fn (
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        meta: *const RunMeta,
        problem_arena: std.mem.Allocator,
        problem: *PrepareProblem,
    ) anyerror!PreparedRun,
    /// Records the run's terminal status and timestamp. Best-effort: errors are
    /// absorbed so finishing a run never blocks shutdown.
    finishRun: *const fn (ptr: *anyopaque, info: *const FinishInfo) void,
    /// Optional startup reachability check logged to `log_writer`.
    logReachability: *const fn (ptr: *anyopaque, io: std.Io, log_writer: *std.Io.Writer) void,
    /// Releases the store and any connection pool it holds.
    deinit: *const fn (ptr: *anyopaque) void,
};

pub fn name(self: RunStore) []const u8 {
    return self.vtable.name(self.ptr);
}

pub fn prepareRun(
    self: RunStore,
    allocator: std.mem.Allocator,
    meta: *const RunMeta,
    problem_arena: std.mem.Allocator,
    problem: *PrepareProblem,
) anyerror!PreparedRun {
    return self.vtable.prepareRun(self.ptr, allocator, meta, problem_arena, problem);
}

pub fn finishRun(self: RunStore, info: *const FinishInfo) void {
    self.vtable.finishRun(self.ptr, info);
}

pub fn logReachability(self: RunStore, io: std.Io, log_writer: *std.Io.Writer) void {
    self.vtable.logReachability(self.ptr, io, log_writer);
}

pub fn deinit(self: RunStore) void {
    self.vtable.deinit(self.ptr);
}

// ---------------------------------------------------------------------------
// Mock-store integration tests (run without any PostgreSQL server)
// ---------------------------------------------------------------------------

const MockSink = struct {
    allocator: std.mem.Allocator,
    store: *MockStore,
    started: bool = false,
    finished: bool = false,
    fail_on_finish: bool = false,
    events: ?*pipeline_mod.EventQueue = null,

    fn asFrameSink(self: *MockSink) FrameSink {
        return .{
            .ptr = self,
            .vtable = &.{
                .start = startFn,
                .push = pushFn,
                .shouldStop = shouldStopFn,
                .finish = finishFn,
                .destroy = destroyFn,
            },
        };
    }

    fn startFn(ptr: *anyopaque, events: *pipeline_mod.EventQueue) anyerror!void {
        const self: *MockSink = @ptrCast(@alignCast(ptr));
        self.started = true;
        self.events = events;
    }

    fn pushFn(ptr: *anyopaque, frame: *const pipeline_mod.Frame) void {
        const self: *MockSink = @ptrCast(@alignCast(ptr));
        const copy = frame.clone(self.allocator) catch return;
        self.store.frames.append(self.allocator, copy) catch {
            var owned = copy;
            owned.deinit(self.allocator);
        };
    }

    fn shouldStopFn(_: *const anyopaque) ?FrameSink.StopReason {
        return null;
    }

    fn finishFn(ptr: *anyopaque) bool {
        const self: *MockSink = @ptrCast(@alignCast(ptr));
        self.finished = true;
        if (self.fail_on_finish) {
            if (self.events) |ev| ev.push(.{ .run_error = .{ .database_write_failed = .{ .err = "MockWriteErr", .frames = 1 } } });
            return false;
        }
        return true;
    }

    fn destroyFn(ptr: *anyopaque) void {
        const self: *MockSink = @ptrCast(@alignCast(ptr));
        self.store.sink_destroyed = true;
        self.allocator.destroy(self);
    }
};

const MockStore = struct {
    allocator: std.mem.Allocator,
    fail_prepare: bool = false,
    fail_on_finish: bool = false,
    prepare_calls: usize = 0,
    finish_calls: usize = 0,
    sink_destroyed: bool = false,
    last_run_id: ?[]u8 = null,
    last_owner: ?[]u8 = null,
    last_note: ?[]u8 = null,
    last_schema_override: ?[]u8 = null,
    last_table_prefix: ?[]u8 = null,
    last_recipe_source: ?[]u8 = null,
    last_adapter_count: usize = 0,
    last_status: ?Status = null,
    frames: std.ArrayList(pipeline_mod.Frame) = .empty,

    fn asRunStore(self: *MockStore) RunStore {
        return .{
            .ptr = self,
            .vtable = &.{
                .name = nameFn,
                .prepareRun = prepareRunFn,
                .finishRun = finishRunFn,
                .logReachability = logReachabilityFn,
                .deinit = deinitFn,
            },
        };
    }

    fn cleanup(self: *MockStore) void {
        if (self.last_run_id) |s| self.allocator.free(s);
        if (self.last_owner) |s| self.allocator.free(s);
        if (self.last_note) |s| self.allocator.free(s);
        if (self.last_schema_override) |s| self.allocator.free(s);
        if (self.last_table_prefix) |s| self.allocator.free(s);
        if (self.last_recipe_source) |s| self.allocator.free(s);
        for (self.frames.items) |*f| f.deinit(self.allocator);
        self.frames.deinit(self.allocator);
    }

    fn nameFn(_: *const anyopaque) []const u8 {
        return "mock-pg:5432/lab";
    }

    fn prepareRunFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        meta: *const RunMeta,
        problem_arena: std.mem.Allocator,
        problem: *PrepareProblem,
    ) anyerror!PreparedRun {
        const self: *MockStore = @ptrCast(@alignCast(ptr));
        self.prepare_calls += 1;
        if (self.fail_prepare) {
            problem.* = .{
                .server = try problem_arena.dupe(u8, "mock-pg:5432/lab"),
                .err = try problem_arena.dupe(u8, "ConnectionRefused"),
            };
            return error.ConnectionRefused;
        }
        self.last_run_id = try self.allocator.dupe(u8, meta.run_id);
        self.last_owner = if (meta.owner) |o| try self.allocator.dupe(u8, o) else null;
        self.last_note = if (meta.note) |n| try self.allocator.dupe(u8, n) else null;
        self.last_schema_override = if (meta.schema_override) |s| try self.allocator.dupe(u8, s) else null;
        self.last_table_prefix = if (meta.table_prefix) |p| try self.allocator.dupe(u8, p) else null;
        self.last_recipe_source = try self.allocator.dupe(u8, meta.recipe_source);
        self.last_adapter_count = meta.adapters.len;

        const recipe_db = @import("../recipe/database.zig");
        const table = try recipe_db.formatTableName(allocator, meta.table_prefix, meta.run_id);
        defer allocator.free(table);
        const schema_name = meta.schema_override orelse "runs";
        const fq = try std.fmt.allocPrint(allocator, "{s}.{s}", .{ schema_name, table });
        errdefer allocator.free(fq);

        const mock_sink = try allocator.create(MockSink);
        mock_sink.* = .{
            .allocator = allocator,
            .store = self,
            .fail_on_finish = self.fail_on_finish,
        };
        return .{ .table_name = fq, .sink = mock_sink.asFrameSink() };
    }

    fn finishRunFn(ptr: *anyopaque, info: *const FinishInfo) void {
        const self: *MockStore = @ptrCast(@alignCast(ptr));
        self.finish_calls += 1;
        self.last_status = info.status;
    }

    fn logReachabilityFn(_: *anyopaque, _: std.Io, _: *std.Io.Writer) void {}

    fn deinitFn(_: *anyopaque) void {}
};

test "Run with pipeline.database streams typed frames through RunStore and FrameSink" {
    const gpa = std.testing.allocator;
    const testing = @import("../testing.zig");
    const visa = @import("../visa/root.zig");
    const Env = @import("../executor/Env.zig");
    const Run = @import("../executor/Run.zig");
    const RecordingSink = @import("../executor/run_test.zig").RecordingSink;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  ping:
        \\    write: "*IDN?"
    );
    try workspace.writeFile("recipes/sweep.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "TCPIP0::FAKE-PSU::INSTR"
        \\pipeline:
        \\  record: [v, idx]
        \\  database:
        \\    schema: optical
        \\    prefix: phase_power
        \\vars:
        \\  v: 0.0
        \\  idx: 0
        \\tasks:
        \\  - name: step
        \\    while: "$ITER < 3"
        \\    steps:
        \\      - compute: "$ITER * 1.5"
        \\        assign: v
        \\      - compute: "$ITER"
        \\        assign: idx
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/sweep.yaml");
    defer gpa.free(recipe_path);

    var mock: MockStore = .{ .allocator = gpa };
    defer mock.cleanup();

    var env: Env = try .init(gpa, std.testing.io, .{
        .visa = .{ .functions = &visa.fake.vtable },
        .store = mock.asRunStore(),
    });
    defer env.deinit();

    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    const run = try Run.init(gpa, &env, .{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .id = "20261127_032055_123_a4f9",
        .dry_run = false,
        .user = "alice",
        .note = "baseline sweep",
    }, recording.sink());
    defer run.deinit();

    try std.testing.expectEqual(@as(usize, 1), mock.prepare_calls);
    try std.testing.expectEqualStrings("optical.phase_power_20261127_032055_123_a4f9", run.databaseTable().?);
    try std.testing.expectEqualStrings("optical.phase_power_20261127_032055_123_a4f9", recording.events.items[0].plan.database_table.?);
    try std.testing.expectEqualStrings("alice", mock.last_owner.?);
    try std.testing.expectEqualStrings("baseline sweep", mock.last_note.?);
    try std.testing.expectEqual(@as(usize, 1), mock.last_adapter_count);

    try run.start();
    try run.wait();
    try std.testing.expectEqual(Status.finished, run.status());
    try std.testing.expectEqual(@as(usize, 1), mock.finish_calls);
    try std.testing.expectEqual(Status.finished, mock.last_status.?);
    try std.testing.expectEqual(@as(usize, 3), mock.frames.items.len);
    try std.testing.expectApproxEqAbs(@as(f64, 3.0), mock.frames.items[2].getColumn(0).?.float, 1e-9);
    try std.testing.expectEqual(@as(i64, 2), mock.frames.items[2].getColumn(1).?.int);
}

test "Run with pipeline.database skips store on dry run and fails before VISA when store is missing" {
    const gpa = std.testing.allocator;
    const testing = @import("../testing.zig");
    const Env = @import("../executor/Env.zig");
    const Run = @import("../executor/Run.zig");
    const RecordingSink = @import("../executor/run_test.zig").RecordingSink;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/db.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [x]
        \\  database: true
        \\vars:
        \\  x: 0
        \\tasks:
        \\  - name: once
        \\    steps:
        \\      - compute: "1"
        \\        assign: x
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/db.yaml");
    defer gpa.free(recipe_path);

    // 1. Dry run never touches RunStore.
    {
        var mock: MockStore = .{ .allocator = gpa };
        defer mock.cleanup();
        var env: Env = try .init(gpa, std.testing.io, .{
            .visa = .{ .library = "/nonexistent/visa.so" },
            .store = mock.asRunStore(),
        });
        defer env.deinit();
        var recording: RecordingSink = .{ .allocator = gpa };
        defer recording.deinit();
        const run = try Run.init(gpa, &env, .{
            .adapter_dir = adapter_dir,
            .recipe_path = recipe_path,
            .dry_run = true,
        }, recording.sink());
        defer run.deinit();
        try std.testing.expectEqual(@as(usize, 0), mock.prepare_calls);
        try std.testing.expect(run.databaseTable() == null);
    }

    // 2. Real run without configured RunStore fails with database_not_configured BEFORE loading VISA.
    {
        var env: Env = try .init(gpa, std.testing.io, .{
            .visa = .{ .library = "/nonexistent/visa.so" },
            .store = null,
        });
        defer env.deinit();
        var recording: RecordingSink = .{ .allocator = gpa };
        defer recording.deinit();
        try std.testing.expectError(error.Diagnosed, Run.init(gpa, &env, .{
            .adapter_dir = adapter_dir,
            .recipe_path = recipe_path,
            .dry_run = false,
        }, recording.sink()));
        try std.testing.expectEqual(@as(usize, 1), recording.events.items.len);
        try std.testing.expect(recording.events.items[0].setup_error == .database_not_configured);
    }

    // 3. Real run when prepareRun fails emits setup_error.database cleanly.
    {
        const visa = @import("../visa/root.zig");
        var mock: MockStore = .{ .allocator = gpa, .fail_prepare = true };
        defer mock.cleanup();
        var env: Env = try .init(gpa, std.testing.io, .{
            .visa = .{ .functions = &visa.fake.vtable },
            .store = mock.asRunStore(),
        });
        defer env.deinit();
        var recording: RecordingSink = .{ .allocator = gpa };
        defer recording.deinit();
        try std.testing.expectError(error.Diagnosed, Run.init(gpa, &env, .{
            .adapter_dir = adapter_dir,
            .recipe_path = recipe_path,
            .dry_run = false,
        }, recording.sink()));
        try std.testing.expectEqual(@as(usize, 1), recording.events.items.len);
        try std.testing.expectEqualStrings("mock-pg:5432/lab", recording.events.items[0].setup_error.database.server);
        try std.testing.expectEqualStrings("ConnectionRefused", recording.events.items[0].setup_error.database.err);
    }
}
