//! PostgreSQL `RunStore` implementation with dual-schema storage:
//! - `<meta_schema>`: content-addressed `recipes` & `adapters` (SHA-256 PK),
//!   `runs` catalog, `run_adapters` links, and `run_events` archival log.
//! - `<data_schema>`: dedicated unquoted timestamped measurement table per run.
//!
//! `prepareRun` runs schema setup, snapshot upserts, run registration, data
//! table creation, and `COMMENT ON TABLE` in a single atomic transaction.
const PgStore = @This();

const std = @import("std");
const pg = @import("pg");
const protocol = @import("protocol");
const operor = @import("operor");
const Database = @import("Database.zig");
const PgEventSink = @import("EventSink.zig");
const PgFrameSink = @import("FrameSink.zig");
const read = @import("read.zig");
const schema = @import("schema.zig");

const RunStore = operor.RunStore;

/// Maximum time `prepareRun` waits (connecting + atomic DDL transaction).
pub const setup_timeout: std.Io.Duration = .fromSeconds(10);
/// Best-effort timeout for `finishRun` status update.
pub const finish_timeout: std.Io.Duration = .fromSeconds(3);
const lock_timeout = "5s";

allocator: std.mem.Allocator,
db: Database,

pub fn create(allocator: std.mem.Allocator, io: std.Io, settings: protocol.Config.Database) !*PgStore {
    const self = try allocator.create(PgStore);
    errdefer allocator.destroy(self);
    self.* = .{
        .allocator = allocator,
        .db = try .init(allocator, io, settings),
    };
    return self;
}

pub fn asRunStore(self: *PgStore) RunStore {
    return .{
        .ptr = self,
        .vtable = &.{
            .name = nameFn,
            .prepareRun = prepareRunFn,
            .finishRun = finishRunFn,
            .readRows = read.readRowsFn,
            .logReachability = logReachabilityFn,
            .deinit = deinitFn,
        },
    };
}

fn nameFn(ptr: *const anyopaque) []const u8 {
    const self: *const PgStore = @ptrCast(@alignCast(ptr));
    return self.db.name;
}

fn deinitFn(ptr: *anyopaque) void {
    const self: *PgStore = @ptrCast(@alignCast(ptr));
    self.db.deinit();
    self.allocator.destroy(self);
}

fn logReachabilityFn(ptr: *anyopaque, _: std.Io, log_writer: *std.Io.Writer) void {
    const self: *PgStore = @ptrCast(@alignCast(ptr));
    self.db.logReachability(log_writer);
}

fn prepareRunFn(
    ptr: *anyopaque,
    allocator: std.mem.Allocator,
    meta: *const RunStore.RunMeta,
    problem_arena: std.mem.Allocator,
    problem: *RunStore.PrepareProblem,
) anyerror!RunStore.PreparedRun {
    const self: *PgStore = @ptrCast(@alignCast(ptr));
    problem.* = .{ .server = self.db.name, .err = "" };

    const data_schema = meta.schema_override orelse self.db.data_schema;
    const data_table = try schema.formatTableName(allocator, meta.table_prefix, meta.run_id);
    defer allocator.free(data_table);

    const display_name = try allocator.print("{s}.{s}", .{ data_schema, data_table });
    errdefer allocator.free(display_name);

    var sql_table_buf: std.Io.Writer.Allocating = .init(allocator);
    defer sql_table_buf.deinit();
    schema.writeTableRef(&sql_table_buf.writer, data_schema, data_table) catch return error.OutOfMemory;

    var failure: Database.Failure = .{};
    self.runPrepareWithTimeout(meta, data_schema, data_table, problem_arena, &failure) catch |err| {
        problem.* = .{ .server = self.db.name, .err = failure.reason() };
        return err;
    };

    const sink = try PgFrameSink.create(
        allocator,
        self.db.io,
        &self.db,
        sql_table_buf.written(),
        meta.columns,
        meta.column_types,
        meta.buffer_size,
    );
    errdefer sink.asFrameSink().destroy();

    const event_sink = try PgEventSink.create(
        allocator,
        self.db.io,
        &self.db,
        meta.run_id,
        self.db.meta_schema,
    );
    return .{
        .table_name = display_name,
        .sink = sink.asFrameSink(),
        .events = event_sink.asEventArchive(),
    };
}

fn runPrepareWithTimeout(
    self: *PgStore,
    meta: *const RunStore.RunMeta,
    data_schema: []const u8,
    data_table: []const u8,
    arena: std.mem.Allocator,
    failure: *Database.Failure,
) anyerror!void {
    const io = self.db.io;
    const Outcome = union(enum) {
        done: anyerror!void,
        timeout: std.Io.Cancelable!void,
    };
    var buffer: [2]Outcome = undefined;
    var select: std.Io.Select(Outcome) = .init(io, &buffer);
    select.concurrent(.done, prepareWithRetry, .{ self, meta, data_schema, data_table, arena, failure }) catch |err| {
        select.cancelDiscard();
        return err;
    };
    select.concurrent(.timeout, std.Io.sleep, .{ io, setup_timeout, .awake }) catch |err| {
        select.cancelDiscard();
        return err;
    };
    const outcome = select.await();
    select.cancelDiscard();
    switch (try outcome) {
        .done => |done| try done,
        .timeout => {
            failure.* = .{ .err = error.Timeout };
            return error.Timeout;
        },
    }
}

fn prepareWithRetry(
    self: *PgStore,
    meta: *const RunStore.RunMeta,
    data_schema: []const u8,
    data_table: []const u8,
    arena: std.mem.Allocator,
    failure: *Database.Failure,
) anyerror!void {
    self.prepareOnce(meta, data_schema, data_table, arena, failure) catch |err| {
        if (err == error.Canceled or !failure.connectionBroke()) return err;
        return self.prepareOnce(meta, data_schema, data_table, arena, failure);
    };
}

fn prepareOnce(
    self: *PgStore,
    meta: *const RunStore.RunMeta,
    data_schema: []const u8,
    data_table: []const u8,
    arena: std.mem.Allocator,
    failure: *Database.Failure,
) anyerror!void {
    failure.* = .{};
    const conn = try self.db.acquire(arena, failure);
    defer self.db.release(conn);
    self.prepareTransaction(conn, meta, data_schema, data_table, arena) catch |err| {
        failure.* = .of(arena, conn, err);
        if (err == error.PG) conn.rollback() catch {};
        return err;
    };
}

fn prepareTransaction(
    self: *PgStore,
    conn: *pg.Conn,
    meta: *const RunStore.RunMeta,
    data_schema: []const u8,
    data_table: []const u8,
    arena: std.mem.Allocator,
) !void {
    const meta_schema = self.db.meta_schema;
    try conn.begin();
    _ = try conn.exec("set local lock_timeout = '" ++ lock_timeout ++ "'", .{});
    // Serialize schema/catalog DDL across concurrent runs starting together.
    _ = try conn.exec("select pg_advisory_xact_lock(hashtext($1))", .{meta_schema});

    var sql: std.Io.Writer.Allocating = .init(arena);

    try execSql(&sql, conn, schema.writeCreateSchema, .{meta_schema});
    if (!std.mem.eql(u8, data_schema, meta_schema)) {
        try execSql(&sql, conn, schema.writeCreateSchema, .{data_schema});
    }
    try execSql(&sql, conn, schema.writeCreateRecipesTable, .{meta_schema});
    try execSql(&sql, conn, schema.writeCreateAdaptersTable, .{meta_schema});
    try execSql(&sql, conn, schema.writeCreateRunsTable, .{meta_schema});
    try execSql(&sql, conn, schema.writeCreateRunAdaptersTable, .{meta_schema});
    try execSql(&sql, conn, schema.writeCreateRunEventsTable, .{meta_schema});

    const recipe_hash = schema.sha256Hex(meta.recipe_source);
    sql.clearRetainingCapacity();
    try schema.writeUpsertRecipe(&sql.writer, meta_schema);
    _ = try conn.exec(sql.written(), .{ &recipe_hash, meta.recipe_name, meta.recipe_source });

    const adapter_hashes = try arena.alloc([64]u8, meta.adapters.len);
    sql.clearRetainingCapacity();
    try schema.writeUpsertAdapter(&sql.writer, meta_schema);
    for (meta.adapters, adapter_hashes) |adapter, *hash| {
        hash.* = schema.sha256Hex(adapter.source);
        _ = try conn.exec(sql.written(), .{ hash, adapter.name, adapter.source });
    }

    const started_at_us = std.math.mul(i64, meta.created_at_ms, std.time.us_per_ms) catch meta.created_at_ms;
    sql.clearRetainingCapacity();
    try schema.writeInsertRun(&sql.writer, meta_schema);
    _ = try conn.exec(sql.written(), .{
        meta.run_id,
        &recipe_hash,
        meta.recipe_name,
        meta.recipe_path,
        data_schema,
        data_table,
        meta.owner,
        meta.note,
        @tagName(RunStore.Status.running),
        meta.dry_run,
        started_at_us,
    });

    sql.clearRetainingCapacity();
    try schema.writeInsertRunAdapter(&sql.writer, meta_schema);
    for (meta.adapters, adapter_hashes) |adapter, *hash| {
        _ = try conn.exec(sql.written(), .{ meta.run_id, adapter.name, hash });
    }

    sql.clearRetainingCapacity();
    try schema.writeCreateDataTable(&sql.writer, data_schema, data_table, meta.columns, meta.column_types);
    _ = try conn.exec(sql.written(), .{});

    const comment = try buildTableComment(arena, meta);
    sql.clearRetainingCapacity();
    try schema.writeCommentOnDataTable(&sql.writer, data_schema, data_table, comment);
    _ = try conn.exec(sql.written(), .{});

    try conn.commit();
}

fn execSql(sql: *std.Io.Writer.Allocating, conn: *pg.Conn, comptime writer_fn: anytype, args: anytype) !void {
    sql.clearRetainingCapacity();
    try @call(.auto, writer_fn, .{&sql.writer} ++ args);
    _ = try conn.exec(sql.written(), .{});
}

fn buildTableComment(arena: std.mem.Allocator, meta: *const RunStore.RunMeta) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    try out.writer.print("run={s} recipe={s}", .{ meta.run_id, meta.recipe_name });
    if (meta.owner) |owner| try out.writer.print(" owner={s}", .{owner});
    if (meta.note) |note| try out.writer.print(" note={s}", .{note});
    return out.written();
}

fn finishRunFn(ptr: *anyopaque, info: *const RunStore.FinishInfo) void {
    const self: *PgStore = @ptrCast(@alignCast(ptr));
    const io = self.db.io;
    const Outcome = union(enum) {
        done: void,
        timeout: std.Io.Cancelable!void,
    };
    var buffer: [2]Outcome = undefined;
    var select: std.Io.Select(Outcome) = .init(io, &buffer);
    select.concurrent(.done, finishOnce, .{ self, info.* }) catch {
        select.cancelDiscard();
        return;
    };
    select.concurrent(.timeout, std.Io.sleep, .{ io, finish_timeout, .awake }) catch {
        select.cancelDiscard();
        return;
    };
    _ = select.await() catch {};
    select.cancelDiscard();
}

fn finishOnce(self: *PgStore, info: RunStore.FinishInfo) void {
    var arena_state: std.heap.ArenaAllocator = .init(self.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var failure: Database.Failure = .{};
    const conn = self.db.acquire(arena, &failure) catch return;
    defer self.db.release(conn);

    var sql: std.Io.Writer.Allocating = .init(arena);
    schema.writeFinishRun(&sql.writer, self.db.meta_schema) catch return;
    const finished_at_us = std.math.mul(i64, info.finished_at_ms, std.time.us_per_ms) catch info.finished_at_ms;
    _ = conn.exec(sql.written(), .{
        @tagName(info.status),
        finished_at_us,
        info.err,
        info.run_id,
    }) catch {};
}
