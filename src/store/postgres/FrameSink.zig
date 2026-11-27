//! Asynchronous batched PostgreSQL frame sink implementing
//! `operor.executor.pipeline.FrameSink`.
//!
//! Writes rows (`seq`, `recorded_at`, `<recorded variables...>`) to a run's
//! dedicated table from a concurrent writer task so a slow or temporarily
//! unreachable server never stalls instruments or other sinks. Retries
//! transient outages with exponential backoff, recovers idempotently on
//! duplicate-key after mid-flight connection loss, and signals the run to
//! stop if the in-memory queue fills up or a permanent error occurs.
const PgFrameSink = @This();

const std = @import("std");
const pg = @import("pg");
const operor = @import("operor");
const Database = @import("Database.zig");
const schema = @import("schema.zig");

const pipeline = operor.executor.pipeline;
const Frame = pipeline.Frame;
const Value = pipeline.Value;
const EventQueue = pipeline.EventQueue;
const FrameSink = pipeline.FrameSink;
const ColumnType = schema.ColumnType;

/// Maximum time to drain queued frames after the run finishes.
pub const drain_timeout: std.Io.Duration = .fromSeconds(5);
const first_retry_delay: std.Io.Duration = .fromMilliseconds(500);
const max_retry_delay: std.Io.Duration = .fromSeconds(5);

allocator: std.mem.Allocator,
io: std.Io,
db: *Database,
/// Quoted SQL table reference (`"schema"."table"`). Owned.
sql_table: []u8,
/// Owned copy of column names.
columns: [][]u8,
/// Owned copy of column types aligned with `columns`.
types: []ColumnType,
/// Pipeline event queue set by `start`.
events: *EventQueue = undefined,
buffer: []Frame,
queue: std.Io.Queue(Frame),
writer: ?std.Io.Future(void) = null,
done: std.Io.Event = .unset,
state: std.atomic.Value(State) = .init(.writing),
next_seq: u64 = 1,
lost: std.atomic.Value(u64) = .init(0),
reason: ?[]u8 = null,

const State = enum(u8) {
    writing,
    full,
    failed,
};

pub fn create(
    allocator: std.mem.Allocator,
    io: std.Io,
    db: *Database,
    sql_table: []const u8,
    columns: []const []const u8,
    types: []const ColumnType,
    capacity: usize,
) !*PgFrameSink {
    const sink = try allocator.create(PgFrameSink);
    errdefer allocator.destroy(sink);

    const owned_table = try allocator.dupe(u8, sql_table);
    errdefer allocator.free(owned_table);

    const owned_cols = try allocator.alloc([]u8, columns.len);
    var col_count: usize = 0;
    errdefer {
        for (owned_cols[0..col_count]) |c| allocator.free(c);
        allocator.free(owned_cols);
    }
    for (columns, owned_cols) |src, *dst| {
        dst.* = try allocator.dupe(u8, src);
        col_count += 1;
    }

    const owned_types = try allocator.dupe(ColumnType, types);
    errdefer allocator.free(owned_types);

    const buffer = try allocator.alloc(Frame, @max(capacity, 1));
    errdefer allocator.free(buffer);

    sink.* = .{
        .allocator = allocator,
        .io = io,
        .db = db,
        .sql_table = owned_table,
        .columns = owned_cols,
        .types = owned_types,
        .buffer = buffer,
        .queue = .init(buffer),
    };
    return sink;
}

pub fn asFrameSink(self: *PgFrameSink) FrameSink {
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

fn startFn(ptr: *anyopaque, events: *EventQueue) anyerror!void {
    const sink: *PgFrameSink = @ptrCast(@alignCast(ptr));
    sink.events = events;
    sink.writer = try sink.io.concurrent(writeLoop, .{sink});
}

fn pushFn(ptr: *anyopaque, frame: *const Frame) void {
    const sink: *PgFrameSink = @ptrCast(@alignCast(ptr));
    if (sink.state.load(.acquire) == .writing) {
        if (frame.clone(sink.allocator)) |copy| {
            const queued = sink.queue.putUncancelable(sink.io, &.{copy}, 0) catch 0;
            if (queued == 1) return;
            var unqueued = copy;
            unqueued.deinit(sink.allocator);
        } else |_| {}
        _ = sink.state.cmpxchgStrong(.writing, .full, .acq_rel, .monotonic);
    }
    _ = sink.lost.fetchAdd(1, .monotonic);
}

fn shouldStopFn(ptr: *const anyopaque) ?FrameSink.StopReason {
    const sink: *const PgFrameSink = @ptrCast(@alignCast(ptr));
    return switch (sink.state.load(.acquire)) {
        .writing => null,
        .full => .buffer_full,
        .failed => .write_failed,
    };
}

fn finishFn(ptr: *anyopaque) bool {
    const sink: *PgFrameSink = @ptrCast(@alignCast(ptr));
    const io = sink.io;
    sink.queue.close(io);
    if (sink.writer) |*writer| {
        sink.done.waitTimeout(io, .{ .duration = .{ .raw = drain_timeout, .clock = .awake } }) catch {};
        writer.cancel(io);
        sink.writer = null;
    }
    sink.discardQueued();
    const lost = sink.lost.load(.monotonic);
    if (lost == 0) return true;
    const reason = sink.reason orelse if (sink.state.load(.acquire) == .full) "BufferFull" else "Timeout";
    sink.events.push(.{ .run_error = .{ .database_write_failed = .{ .err = reason, .frames = lost } } });
    return false;
}

fn destroyFn(ptr: *anyopaque) void {
    const sink: *PgFrameSink = @ptrCast(@alignCast(ptr));
    std.debug.assert(sink.writer == null);
    sink.discardQueued();
    if (sink.reason) |r| sink.allocator.free(r);
    for (sink.columns) |c| sink.allocator.free(c);
    sink.allocator.free(sink.columns);
    sink.allocator.free(sink.types);
    sink.allocator.free(sink.sql_table);
    sink.allocator.free(sink.buffer);
    sink.allocator.destroy(sink);
}

fn discardQueued(sink: *PgFrameSink) void {
    var frames: [16]Frame = undefined;
    while (true) {
        const count = sink.queue.getUncancelable(sink.io, &frames, 0) catch break;
        if (count == 0) break;
        for (frames[0..count]) |*frame| frame.deinit(sink.allocator);
        _ = sink.lost.fetchAdd(count, .monotonic);
    }
}

fn writeLoop(sink: *PgFrameSink) void {
    defer sink.done.set(sink.io);
    const batch = sink.allocator.alloc(Frame, schema.batchRows(sink.columns.len)) catch {
        sink.fail("OutOfMemory");
        return;
    };
    defer sink.allocator.free(batch);
    var arena: std.heap.ArenaAllocator = .init(sink.allocator);
    defer arena.deinit();

    while (true) {
        const count = sink.queue.get(sink.io, batch, 1) catch return;
        defer for (batch[0..count]) |*frame| frame.deinit(sink.allocator);
        defer _ = arena.reset(.retain_capacity);
        if (sink.state.load(.acquire) == .failed) {
            _ = sink.lost.fetchAdd(count, .monotonic);
            continue;
        }
        sink.writeWithRetries(arena.allocator(), batch[0..count]) catch {
            _ = sink.lost.fetchAdd(count, .monotonic);
            if (sink.reason == null) sink.setReason("Timeout");
            return;
        };
    }
}

fn writeWithRetries(sink: *PgFrameSink, arena: std.mem.Allocator, frames: []const Frame) error{Canceled}!void {
    var delay = first_retry_delay;
    var waited = false;
    var maybe_added = false;
    while (true) {
        var failure: Database.Failure = .{};
        var sent = false;
        if (sink.writeBatch(arena, frames, &failure, &sent)) {
            return sink.added(frames.len, waited);
        } else |err| {
            if (err == error.Canceled) return error.Canceled;
            // A multi-row INSERT commits atomically; duplicate primary key
            // (`seq`) after a mid-flight disconnect means it already landed.
            if (maybe_added and failure.duplicateKey()) return sink.added(frames.len, waited);
            if (sent and failure.connectionBroke()) maybe_added = true;
            if (!failure.retryable()) {
                sink.state.store(.failed, .release);
                sink.setReason(failure.reason());
                _ = sink.lost.fetchAdd(frames.len, .monotonic);
                return;
            }
            if (!waited) sink.events.push(.{ .warning = .{ .database_unreachable = .{ .err = failure.reason() } } });
            waited = true;
            sink.setReason(failure.reason());
            try sink.io.sleep(delay, .awake);
            delay = .fromNanoseconds(@min(delay.nanoseconds * 2, max_retry_delay.nanoseconds));
        }
    }
}

fn added(sink: *PgFrameSink, count: usize, waited: bool) void {
    sink.next_seq += count;
    if (!waited) return;
    sink.events.push(.{ .warning = .database_reachable });
    if (sink.reason) |old| sink.allocator.free(old);
    sink.reason = null;
}

fn fail(sink: *PgFrameSink, reason: []const u8) void {
    sink.state.store(.failed, .release);
    sink.setReason(reason);
}

fn setReason(sink: *PgFrameSink, reason: []const u8) void {
    const copy = sink.allocator.dupe(u8, reason) catch return;
    if (sink.reason) |old| sink.allocator.free(old);
    sink.reason = copy;
}

fn writeBatch(sink: *PgFrameSink, arena: std.mem.Allocator, frames: []const Frame, failure: *Database.Failure, sent: *bool) !void {
    const conn = try sink.db.acquire(arena, failure);
    defer sink.db.release(conn);
    sink.insert(conn, arena, frames, sent) catch |err| {
        failure.* = .of(arena, conn, err);
        return err;
    };
}

fn insert(sink: *PgFrameSink, conn: *pg.Conn, arena: std.mem.Allocator, frames: []const Frame, sent: *bool) !void {
    var sql: std.Io.Writer.Allocating = .init(arena);
    try schema.writeInsertFrames(&sql.writer, sink.sql_table, sink.columns, frames.len);
    var stmt = try conn.prepare(sql.written());
    {
        errdefer stmt.deinit();
        for (frames, 0..) |*frame, i| {
            try stmt.bind(@as(i64, @intCast(sink.next_seq + i)));
            try stmt.bind(frame.time_us);
            for (sink.types, 0..) |column_type, col| {
                try bindOptionalValue(&stmt, arena, column_type, frame.getColumn(col));
            }
        }
    }
    sent.* = true;
    const result = stmt.execute() catch |err| {
        stmt.deinit();
        return err;
    };
    defer result.deinit();
    try result.drain();
}

fn bindOptionalValue(stmt: *pg.Stmt, arena: std.mem.Allocator, column_type: ColumnType, opt_value: ?Value) !void {
    const value = opt_value orelse {
        try stmt.bind(null);
        return;
    };
    switch (column_type) {
        .int => try stmt.bind(if (value == .int) value.int else return error.ValueType),
        .float => try stmt.bind(switch (value) {
            .float => |float| float,
            .int => |int| @as(f64, @floatFromInt(int)),
            else => return error.ValueType,
        }),
        .bool => try stmt.bind(if (value == .bool) value.bool else return error.ValueType),
        .string => try stmt.bind(if (value == .string) value.string.items() else return error.ValueType),
        .float_list, .bool_list, .string_list => {
            if (value != .list) return error.ValueType;
            const items = value.list.items();
            switch (column_type) {
                .float_list => {
                    const floats = try arena.alloc(f64, items.len);
                    for (items, floats) |item, *float| float.* = switch (item) {
                        .float => |f| f,
                        .int => |i| @floatFromInt(i),
                        else => return error.ValueType,
                    };
                    try stmt.bind(floats);
                },
                .bool_list => {
                    const bools = try arena.alloc(bool, items.len);
                    for (items, bools) |item, *b| b.* = if (item == .bool) item.bool else return error.ValueType;
                    try stmt.bind(bools);
                },
                .string_list => {
                    const texts = try arena.alloc([]const u8, items.len);
                    for (items, texts) |item, *t| t.* = try std.fmt.allocPrint(arena, "{f}", .{item});
                    try stmt.bind(texts);
                },
                else => unreachable,
            }
        },
    }
}
