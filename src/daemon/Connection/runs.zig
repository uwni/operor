//! Run lifecycle RPC handlers and ownership checks for a daemon `Connection`.
const std = @import("std");
const Bundle = @import("../../archive/Bundle.zig");
const protocol = @import("protocol");
const Connection = @import("../Connection.zig");
const EventLog = @import("../EventLog.zig");
const csv_read = @import("../Runs/csv_read.zig");
const RunStore = @import("../../store/RunStore.zig");
const Run = @import("../../executor/Run.zig");

const api = protocol.api;
const Config = protocol.Config;
const Failure = Connection.Failure;

const max_data_bytes: usize = protocol.rpc.max_message_len / 2;

pub fn startRun(conn: *Connection, arena: std.mem.Allocator, params: api.run_start.Params) !api.Reply(.@"run.start") {
    if (try Connection.relativePath(arena, &.{ params.adapter_dir, params.recipe })) |failure| return .{ .failure = failure };
    const server = conn.server;
    // Cover setup too. watch() takes over before this scope exits.
    server.activity.runStarted(server.io);
    defer server.activity.runEnded(server.io);

    const log = try server.gpa.create(EventLog);
    log.* = .init(server.gpa, server.io);
    var log_owned = true;
    defer if (log_owned) {
        log.deinit();
        server.gpa.destroy(log);
    };

    // The run has its ID while it is prepared, so that a run that wants one
    // of its instruments learns which run has it.
    const reservation = try server.runs.reserve();
    var reserved = true;
    defer if (reserved) server.runs.unreserve(reservation);
    const run = run: {
        try server.env_mutex.lock(server.io);
        defer server.env_mutex.unlock(server.io);
        const claim_label = if (conn.owner) |u|
            try arena.print("run {s} by {s}", .{ reservation.id, u })
        else
            try arena.print("run {s}", .{reservation.id});
        break :run Run.init(server.gpa, server.env, .{
            .adapter_dir = params.adapter_dir,
            .recipe_path = params.recipe,
            .id = reservation.id,
            .created_at_ms = reservation.created_at,
            .dry_run = params.dry_run,
            .frame_subscriptions = true,
            .owner = claim_label,
            .user = conn.owner,
            .note = params.note,
        }, log.sink()) catch |err| switch (err) {
            // The events outlive the log, which is freed before the response is written.
            error.Diagnosed => return .{ .failure = Connection.setupFailure("the run could not be prepared", try cloneEvents(arena, log.pending.items)) },
            else => |e| return e,
        };
    };
    const record = server.runs.add(reservation, run, log, params, conn.owner) catch |err| {
        run.deinit();
        return err;
    };
    reserved = false;
    log_owned = false;
    defer record.release();

    record.run.?.start() catch |err| {
        server.runs.discard(record);
        return err;
    };
    server.runs.watch(record);
    std.log.info("run {s} started: {s}{s}", .{ record.id, record.recipe, if (record.dry_run) " (dry run)" else "" });
    return .{ .result = .{ .run = try arena.dupe(u8, record.id) } };
}

pub fn getRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.get") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
    defer record.release();
    var result = try record.result(arena);
    if (result.run.archived) {
        result.files = &.{};
        result.data_file = null;
        result.database_file = null;
    }
    switch (record.pack.load(.acquire)) {
        .ready => result.archive_file = try conn.server.runs.dir.realPathFileAlloc(conn.server.io, try arena.print(Bundle.name_format, .{record.id}), arena),
        .failed => result.archive_error = true,
        else => {},
    }
    return .{ .result = result };
}

pub fn cancelRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.cancel") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
    defer record.release();
    if (!canManageRun(conn.owner, conn.role, record.owner)) {
        return .{ .failure = try permissionDenied(arena, params.run, record.owner.?) };
    }
    conn.server.runs.cancel(record);
    return .{ .result = .{} };
}

pub fn archiveRun(conn: *Connection, arena: std.mem.Allocator, params: api.run_archive.Params) !api.Reply(.@"run.archive") {
    {
        const record = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
        defer record.release();
        if (!canManageRun(conn.owner, conn.role, record.owner)) {
            return .{ .failure = try permissionDenied(arena, params.run, record.owner.?) };
        }
    }
    if (params.retry) {
        const r = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
        defer r.release();
        try r.storage.lock(conn.server.io);
        defer r.storage.unlock(conn.server.io);
        if (r.pack.load(.acquire) == .failed) r.pack.store(.pending, .release);
        if (r.backup.load(.acquire) == .failed) {
            if (conn.server.runs.catalog) |c| try c.setAttempts(r.id, 0);
            r.backup.store(.pending, .release);
        }
        conn.server.runs.changed(r.id);
        return .{ .result = .{} };
    }
    conn.server.runs.setArchived(params.run, params.archived) catch |err| switch (err) {
        error.RunNotFound => return .{ .failure = try Connection.runNotFound(arena, params.run) },
        error.RunActive => return .{ .failure = .{ .code = .run_active, .message = "the run has not finished; cancel it first" } },
        else => |e| return e,
    };
    return .{ .result = .{} };
}

pub fn removeRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.remove") {
    {
        const record = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
        defer record.release();
        if (!canManageRun(conn.owner, conn.role, record.owner)) {
            return .{ .failure = try permissionDenied(arena, params.run, record.owner.?) };
        }
    }
    conn.server.runs.remove(params.run) catch |err| switch (err) {
        error.RunNotFound => return .{ .failure = try Connection.runNotFound(arena, params.run) },
        error.RunActive => return .{ .failure = .{ .code = .run_active, .message = "the run has not finished; cancel it first" } },
        else => |e| return e,
    };
    return .{ .result = .{} };
}

/// Call with files_lock held through the read so archiving cannot remove the directory.
fn readFailure(arena: std.mem.Allocator, record: *@import("../Runs/Record.zig")) !?Failure {
    if (record.removed) return try Connection.runNotFound(arena, record.id);
    if (record.finalResult()) |final| if (final.run.archived) return .{
        .code = .invalid_params,
        .message = "Unarchive this run to read its files and measurements",
    };
    return null;
}

pub fn readRunFile(conn: *Connection, arena: std.mem.Allocator, params: api.run_file.Params) !api.Reply(.@"run.file") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
    defer record.release();
    try record.files_lock.lock(conn.server.io);
    defer record.files_lock.unlock(conn.server.io);
    if (try readFailure(arena, record)) |failure| return .{ .failure = failure };
    const bytes = conn.server.runs.readFile(arena, record, params.name) catch |err| switch (err) {
        error.FileNotFound => return .{ .failure = .{ .code = .invalid_params, .message = try arena.print("run '{s}' keeps no file '{s}'", .{ params.run, params.name }) } },
        else => |e| return e,
    };
    return .{ .result = .{ .data = try .encode(arena, bytes) } };
}

pub fn readRunData(conn: *Connection, arena: std.mem.Allocator, params: api.run_data.Params) !api.Reply(.@"run.data") {
    if (params.limit == 0) return .{ .failure = .{ .code = .invalid_params, .message = "limit must be at least 1" } };
    if (params.stride == 0) return .{ .failure = .{ .code = .invalid_params, .message = "stride must be at least 1" } };
    const limit = @min(params.limit, api.run_data.max_limit);

    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
    defer record.release();
    try record.files_lock.lock(conn.server.io);
    defer record.files_lock.unlock(conn.server.io);
    if (try readFailure(arena, record)) |failure| return .{ .failure = failure };
    const got = try record.result(arena);

    var sources_buf: [2]api.ActualDataSource = undefined;
    var sources_len: usize = 0;
    if (got.database_file != null) {
        sources_buf[sources_len] = .database;
        sources_len += 1;
    }
    if (got.data_file != null) {
        sources_buf[sources_len] = .csv;
        sources_len += 1;
    }
    const available_sources = try arena.dupe(api.ActualDataSource, sources_buf[0..sources_len]);

    const chosen: api.ActualDataSource = switch (params.source) {
        .auto => if (got.database_file != null and conn.server.runs.store != null)
            .database
        else if (got.data_file != null)
            .csv
        else if (got.database_file) |table| return .{ .failure = .{
            .code = .internal_error,
            .message = try arena.print("database is not configured in operord; cannot read '{s}'", .{table}),
        } } else return .{ .failure = .{
            .code = .invalid_params,
            .message = try arena.print("run '{s}' has no persisted data", .{params.run}),
        } },
        .database => if (got.database_file != null) .database else return .{ .failure = .{
            .code = .invalid_params,
            .message = try arena.print("run '{s}' has no database file", .{params.run}),
        } },
        .csv => if (got.data_file != null) .csv else return .{ .failure = .{
            .code = .invalid_params,
            .message = try arena.print("run '{s}' has no CSV data file", .{params.run}),
        } },
    };

    switch (chosen) {
        .database => {
            const table = got.database_file.?;
            const store = conn.server.runs.store orelse return .{ .failure = .{
                .code = .internal_error,
                .message = try arena.print("database is not configured in operord; cannot read '{s}'", .{table}),
            } };
            var problem: RunStore.ReadProblem = .{};
            const page = store.readRows(arena, &.{
                .run_id = got.run.id,
                .offset = params.offset,
                .limit = limit,
                .stride = params.stride,
                .max_bytes = max_data_bytes,
            }, &problem) catch |err| {
                const reason = if (problem.message.len > 0) problem.message else @errorName(err);
                return .{ .failure = .{
                    .code = .internal_error,
                    .message = try arena.print("could not read database file '{s}': {s}", .{ table, reason }),
                } };
            };
            return .{ .result = .{
                .source = .database,
                .location = table,
                .columns = page.columns,
                .rows = page.rows,
                .total_rows = page.total_rows,
                .offset = params.offset,
                .stride = params.stride,
                .truncated = page.truncated,
                .available_sources = available_sources,
            } };
        },
        .csv => {
            const path = got.data_file.?;
            const page = csv_read.readFile(
                arena,
                conn.server.io,
                path,
                params.offset,
                limit,
                params.stride,
                max_data_bytes,
            ) catch |err| return .{ .failure = .{
                .code = .internal_error,
                .message = try arena.print("could not read data file '{s}': {t}", .{ path, err }),
            } };
            return .{ .result = .{
                .source = .csv,
                .location = path,
                .columns = page.columns,
                .rows = page.rows,
                .total_rows = page.total_rows,
                .offset = params.offset,
                .stride = params.stride,
                .truncated = page.truncated,
                .available_sources = available_sources,
            } };
        },
    }
}

/// True when a caller with `(caller_owner, caller_role)` may cancel, archive,
/// or remove a run owned by `record_owner`. Unowned (legacy) runs are always
/// manageable; `.admin` callers may manage any run; otherwise the usernames must match.
pub fn canManageRun(caller_owner: ?[]const u8, caller_role: Config.Role, record_owner: ?[]const u8) bool {
    const target_owner = record_owner orelse return true;
    if (caller_role == .admin) return true;
    const caller = caller_owner orelse return false;
    return std.mem.eql(u8, caller, target_owner);
}

fn permissionDenied(arena: std.mem.Allocator, run_id: []const u8, owner: []const u8) !Failure {
    return .{
        .code = .permission_denied,
        .message = try arena.print("run '{s}' belongs to '{s}'", .{ run_id, owner }),
    };
}

fn cloneEvents(arena: std.mem.Allocator, events: []const protocol.event.Event) ![]protocol.event.Event {
    const copies = try arena.alloc(protocol.event.Event, events.len);
    for (events, copies) |ev, *copy| copy.* = try ev.clone(arena);
    return copies;
}

test "canManageRun allows owners, admins, and legacy unowned runs only" {
    try std.testing.expect(canManageRun("alice", .user, "alice"));
    try std.testing.expect(!canManageRun("bob", .user, "alice"));
    try std.testing.expect(!canManageRun(null, .user, "alice"));
    try std.testing.expect(canManageRun("bob", .admin, "alice"));
    try std.testing.expect(canManageRun(null, .admin, "alice"));
    try std.testing.expect(canManageRun("bob", .user, null));
    try std.testing.expect(canManageRun(null, .user, null));
}
