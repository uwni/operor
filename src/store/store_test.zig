//! In-memory `MockStore` and integration tests for `RunStore` (no PostgreSQL
//! server required). Reused by daemon tests to exercise `run.data` over DB.
const std = @import("std");
const RunStore = @import("RunStore.zig");
const pipeline_mod = @import("../executor/pipeline/root.zig");
const recipe_db = @import("../recipe/database.zig");

const FrameSink = RunStore.FrameSink;
const EventArchive = RunStore.EventArchive;
const RunMeta = RunStore.RunMeta;
const PreparedRun = RunStore.PreparedRun;
const FinishInfo = RunStore.FinishInfo;
const PrepareProblem = RunStore.PrepareProblem;
const ReadRequest = RunStore.ReadRequest;
const DataPage = RunStore.DataPage;
const ReadProblem = RunStore.ReadProblem;
const Status = RunStore.Status;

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
        const copy = frame.clone(self.store.allocator) catch return;
        self.store.frames.append(self.store.allocator, copy) catch {
            var owned = copy;
            owned.deinit(self.store.allocator);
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

const MockEventArchive = struct {
    allocator: std.mem.Allocator,
    store: *MockStore,
    next_seq: i64 = 1,

    fn asEventArchive(self: *MockEventArchive) EventArchive {
        return .{
            .ptr = self,
            .vtable = &.{
                .start = startFn,
                .push = pushFn,
                .finish = finishFn,
                .destroy = destroyFn,
            },
        };
    }

    fn startFn(ptr: *anyopaque) anyerror!void {
        const self: *MockEventArchive = @ptrCast(@alignCast(ptr));
        self.store.events_started = true;
    }

    fn pushFn(ptr: *anyopaque, ev: *const EventArchive.Event) void {
        const self: *MockEventArchive = @ptrCast(@alignCast(ptr));
        const seq = self.next_seq;
        self.next_seq += 1;
        var rec = (EventArchive.Record.fromEvent(self.store.allocator, ev, seq, seq * 1000) catch return) orelse return;
        self.store.archived_events.append(self.store.allocator, rec) catch rec.deinit(self.store.allocator);
    }

    fn finishFn(ptr: *anyopaque) void {
        const self: *MockEventArchive = @ptrCast(@alignCast(ptr));
        self.store.events_finished = true;
    }

    fn destroyFn(ptr: *anyopaque) void {
        const self: *MockEventArchive = @ptrCast(@alignCast(ptr));
        self.store.events_destroyed = true;
        self.allocator.destroy(self);
    }
};

pub const MockStore = struct {
    allocator: std.mem.Allocator,
    fail_prepare: bool = false,
    fail_on_finish: bool = false,
    fail_read: ?[]const u8 = null,
    prepare_calls: usize = 0,
    finish_calls: usize = 0,
    sink_destroyed: bool = false,
    events_started: bool = false,
    events_finished: bool = false,
    events_destroyed: bool = false,
    last_run_id: ?[]u8 = null,
    last_table_name: ?[]u8 = null,
    last_owner: ?[]u8 = null,
    last_note: ?[]u8 = null,
    last_schema_override: ?[]u8 = null,
    last_table_prefix: ?[]u8 = null,
    last_recipe_source: ?[]u8 = null,
    last_adapter_count: usize = 0,
    last_status: ?Status = null,
    columns: std.ArrayList([]u8) = .empty,
    frames: std.ArrayList(pipeline_mod.Frame) = .empty,
    archived_events: std.ArrayList(EventArchive.Record) = .empty,

    pub fn asRunStore(self: *MockStore) RunStore {
        return .{
            .ptr = self,
            .vtable = &.{
                .name = nameFn,
                .prepareRun = prepareRunFn,
                .finishRun = finishRunFn,
                .readRows = readRowsFn,
                .logReachability = logReachabilityFn,
                .deinit = deinitFn,
            },
        };
    }

    pub fn cleanup(self: *MockStore) void {
        if (self.last_run_id) |s| self.allocator.free(s);
        if (self.last_table_name) |s| self.allocator.free(s);
        if (self.last_owner) |s| self.allocator.free(s);
        if (self.last_note) |s| self.allocator.free(s);
        if (self.last_schema_override) |s| self.allocator.free(s);
        if (self.last_table_prefix) |s| self.allocator.free(s);
        if (self.last_recipe_source) |s| self.allocator.free(s);
        for (self.columns.items) |c| self.allocator.free(c);
        self.columns.deinit(self.allocator);
        for (self.frames.items) |*f| f.deinit(self.allocator);
        self.frames.deinit(self.allocator);
        for (self.archived_events.items) |*ev| ev.deinit(self.allocator);
        self.archived_events.deinit(self.allocator);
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
        replaceOwned(self.allocator, &self.last_run_id, try self.allocator.dupe(u8, meta.run_id));
        replaceOwned(self.allocator, &self.last_owner, if (meta.owner) |o| try self.allocator.dupe(u8, o) else null);
        replaceOwned(self.allocator, &self.last_note, if (meta.note) |n| try self.allocator.dupe(u8, n) else null);
        replaceOwned(self.allocator, &self.last_schema_override, if (meta.schema_override) |s| try self.allocator.dupe(u8, s) else null);
        replaceOwned(self.allocator, &self.last_table_prefix, if (meta.table_prefix) |p| try self.allocator.dupe(u8, p) else null);
        replaceOwned(self.allocator, &self.last_recipe_source, try self.allocator.dupe(u8, meta.recipe_source));
        self.last_adapter_count = meta.adapters.len;

        for (self.columns.items) |c| self.allocator.free(c);
        self.columns.clearRetainingCapacity();
        for (meta.columns) |col| {
            try self.columns.append(self.allocator, try self.allocator.dupe(u8, col));
        }

        const table = try recipe_db.formatTableName(allocator, meta.table_prefix, meta.run_id);
        defer allocator.free(table);
        const schema_name = meta.schema_override orelse "runs";
        const fq = try allocator.print("{s}.{s}", .{ schema_name, table });
        errdefer allocator.free(fq);
        replaceOwned(self.allocator, &self.last_table_name, try self.allocator.dupe(u8, fq));

        const mock_sink = try allocator.create(MockSink);
        errdefer allocator.destroy(mock_sink);
        mock_sink.* = .{
            .allocator = allocator,
            .store = self,
            .fail_on_finish = self.fail_on_finish,
        };
        const mock_events = try allocator.create(MockEventArchive);
        mock_events.* = .{
            .allocator = allocator,
            .store = self,
        };
        return .{ .table_name = fq, .sink = mock_sink.asFrameSink(), .events = mock_events.asEventArchive() };
    }

    fn finishRunFn(ptr: *anyopaque, info: *const FinishInfo) void {
        const self: *MockStore = @ptrCast(@alignCast(ptr));
        self.finish_calls += 1;
        self.last_status = info.status;
    }

    fn readRowsFn(
        ptr: *anyopaque,
        arena: std.mem.Allocator,
        request: *const ReadRequest,
        problem: *ReadProblem,
    ) anyerror!DataPage {
        const self: *MockStore = @ptrCast(@alignCast(ptr));
        if (self.fail_read) |msg| {
            problem.message = try arena.dupe(u8, msg);
            return error.ReadFailed;
        }
        const known_table = self.last_table_name orelse {
            problem.message = try arena.print("table '{s}' not found", .{request.table_name});
            return error.TableNotFound;
        };
        if (!std.mem.eql(u8, known_table, request.table_name)) {
            problem.message = try arena.print("table '{s}' not found", .{request.table_name});
            return error.TableNotFound;
        }

        const col_count = 1 + self.columns.items.len;
        const cols = try arena.alloc([]const u8, col_count);
        cols[0] = try arena.dupe(u8, "seq");
        for (self.columns.items, 0..) |col, i| {
            cols[i + 1] = try arena.dupe(u8, col);
        }

        const total: u64 = self.frames.items.len;
        var rows: std.ArrayList([]const ?[]const u8) = .empty;
        var scratch: std.Io.Writer.Allocating = .init(arena);
        var used_bytes: usize = 0;
        var truncated = false;

        if (request.offset < total and request.limit > 0) {
            const stride: usize = @max(@as(usize, 1), @as(usize, request.stride));
            var idx: usize = @intCast(request.offset);
            while (idx < self.frames.items.len and rows.items.len < request.limit) : (idx += stride) {
                if (rows.items.len > 0 and used_bytes >= request.max_bytes) {
                    truncated = true;
                    break;
                }
                const cells = try arena.alloc(?[]const u8, col_count);
                cells[0] = try arena.print("{d}", .{idx + 1});
                used_bytes += cells[0].?.len + 4;
                const frame = &self.frames.items[idx];
                for (0..self.columns.items.len) |col_i| {
                    if (frame.getColumn(col_i)) |val| {
                        const text = try pipeline_mod.Frame.text(&scratch, val);
                        cells[col_i + 1] = try arena.dupe(u8, text);
                        used_bytes += text.len + 4;
                    } else {
                        cells[col_i + 1] = null;
                        used_bytes += 5;
                    }
                }
                try rows.append(arena, cells);
            }
        }

        return .{
            .columns = cols,
            .rows = rows.items,
            .total_rows = total,
            .truncated = truncated,
        };
    }

    fn logReachabilityFn(_: *anyopaque, _: std.Io, _: *std.Io.Writer) void {}

    fn deinitFn(_: *anyopaque) void {}
};

fn replaceOwned(allocator: std.mem.Allocator, slot: *?[]u8, next: ?[]u8) void {
    if (slot.*) |old| allocator.free(old);
    slot.* = next;
}

test "Run with pipeline.database streams typed frames through RunStore and reads them back" {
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
        \\    while: "$ITER < 5"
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
    try std.testing.expectEqual(@as(usize, 5), mock.frames.items.len);
    try std.testing.expect(mock.events_started);
    try std.testing.expect(mock.events_finished);
    var saw_plan = false;
    var saw_task = false;
    var saw_summary = false;
    var saw_finished_state = false;
    for (mock.archived_events.items) |ev| {
        if (std.mem.eql(u8, ev.kind, "plan")) saw_plan = true;
        if (std.mem.eql(u8, ev.kind, "task")) saw_task = true;
        if (std.mem.eql(u8, ev.kind, "summary")) saw_summary = true;
        if (std.mem.eql(u8, ev.kind, "state") and std.mem.eql(u8, ev.message, "state: finished")) saw_finished_state = true;
    }
    try std.testing.expect(saw_plan and saw_task and saw_summary and saw_finished_state);

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var problem: ReadProblem = .{};
    const page = try mock.asRunStore().readRows(arena.allocator(), &.{
        .table_name = run.databaseTable().?,
        .offset = 1,
        .limit = 10,
        .stride = 2,
    }, &problem);
    try std.testing.expectEqual(@as(u64, 5), page.total_rows);
    try std.testing.expectEqual(@as(usize, 3), page.columns.len);
    try std.testing.expectEqualStrings("seq", page.columns[0]);
    try std.testing.expectEqualStrings("v", page.columns[1]);
    try std.testing.expectEqual(@as(usize, 2), page.rows.len);
    try std.testing.expectEqualStrings("2", page.rows[0][0].?);
    try std.testing.expectEqualStrings("1.5", page.rows[0][1].?);
    try std.testing.expectEqualStrings("4", page.rows[1][0].?);
    try std.testing.expectEqualStrings("4.5", page.rows[1][1].?);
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
