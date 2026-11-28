//! Asynchronous batched PostgreSQL run-event archive implementing
//! `operor.RunStore.EventArchive`.
//!
//! Writes numbered run events (`run_id`, `seq`, `created_at`, `level`, `kind`,
//! `message`, `payload`) to `<meta_schema>.run_events` from a concurrent
//! `std.Io` writer task using `std.Io.Queue`. Retries transient outages with
//! exponential backoff using `ON CONFLICT (run_id, seq) DO NOTHING` for
//! idempotency, and drops events rather than blocking or aborting the run if
//! PostgreSQL is unreachable or the queue fills up.
const PgEventSink = @This();

const std = @import("std");
const pg = @import("pg");
const operor = @import("operor");
const Database = @import("Database.zig");
const schema = @import("schema.zig");

const EventArchive = operor.RunStore.EventArchive;
const Event = EventArchive.Event;
const Record = EventArchive.Record;

/// Bounded in-memory queue capacity for pending event records.
pub const queue_capacity: usize = 512;
/// Maximum time to drain remaining events after the run finishes.
pub const drain_timeout: std.Io.Duration = .fromSeconds(3);
const first_retry_delay: std.Io.Duration = .fromMilliseconds(500);
const max_retry_delay: std.Io.Duration = .fromSeconds(5);

allocator: std.mem.Allocator,
io: std.Io,
db: *Database,
/// Run identifier written into every `run_events` row. Owned.
run_id: []u8,
/// Quoted SQL table reference (`"<meta_schema>"."run_events"`). Owned.
sql_table: []u8,
buffer: []Record,
queue: std.Io.Queue(Record),
writer: ?std.Io.Future(void) = null,
done: std.Io.Event = .unset,
next_seq: std.atomic.Value(i64) = .init(1),
dropped: std.atomic.Value(u64) = .init(0),

pub fn create(
    allocator: std.mem.Allocator,
    io: std.Io,
    db: *Database,
    run_id: []const u8,
    meta_schema: []const u8,
) !*PgEventSink {
    const sink = try allocator.create(PgEventSink);
    errdefer allocator.destroy(sink);

    const owned_run_id = try allocator.dupe(u8, run_id);
    errdefer allocator.free(owned_run_id);

    var table_buf: std.Io.Writer.Allocating = .init(allocator);
    errdefer table_buf.deinit();
    try schema.writeTableRef(&table_buf.writer, meta_schema, "run_events");
    const owned_table = try table_buf.toOwnedSlice();
    errdefer allocator.free(owned_table);

    const buffer = try allocator.alloc(Record, queue_capacity);
    errdefer allocator.free(buffer);

    sink.* = .{
        .allocator = allocator,
        .io = io,
        .db = db,
        .run_id = owned_run_id,
        .sql_table = owned_table,
        .buffer = buffer,
        .queue = .init(buffer),
    };
    return sink;
}

pub fn asEventArchive(self: *PgEventSink) EventArchive {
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
    const sink: *PgEventSink = @ptrCast(@alignCast(ptr));
    sink.writer = try sink.io.concurrent(writeLoop, .{sink});
}

fn pushFn(ptr: *anyopaque, ev: *const Event) void {
    const sink: *PgEventSink = @ptrCast(@alignCast(ptr));
    if (ev.* == .live) return;

    const seq = sink.next_seq.fetchAdd(1, .monotonic);
    const now_us = std.Io.Clock.real.now(sink.io).toMicroseconds();
    var record = (Record.fromEvent(sink.allocator, ev, seq, now_us) catch {
        _ = sink.dropped.fetchAdd(1, .monotonic);
        return;
    }) orelse return;

    const queued = sink.queue.putUncancelable(sink.io, &.{record}, 0) catch 0;
    if (queued == 1) return;
    record.deinit(sink.allocator);
    _ = sink.dropped.fetchAdd(1, .monotonic);
}

fn finishFn(ptr: *anyopaque) void {
    const sink: *PgEventSink = @ptrCast(@alignCast(ptr));
    const io = sink.io;
    sink.queue.close(io);
    if (sink.writer) |*writer| {
        sink.done.waitTimeout(io, .{ .duration = .{ .raw = drain_timeout, .clock = .awake } }) catch {};
        writer.cancel(io);
        sink.writer = null;
    }
    sink.discardQueued();
}

fn destroyFn(ptr: *anyopaque) void {
    const sink: *PgEventSink = @ptrCast(@alignCast(ptr));
    std.debug.assert(sink.writer == null);
    sink.discardQueued();
    sink.allocator.free(sink.buffer);
    sink.allocator.free(sink.sql_table);
    sink.allocator.free(sink.run_id);
    sink.allocator.destroy(sink);
}

fn discardQueued(sink: *PgEventSink) void {
    var records: [16]Record = undefined;
    while (true) {
        const count = sink.queue.getUncancelable(sink.io, &records, 0) catch break;
        if (count == 0) break;
        for (records[0..count]) |*rec| rec.deinit(sink.allocator);
        _ = sink.dropped.fetchAdd(count, .monotonic);
    }
}

fn writeLoop(sink: *PgEventSink) void {
    defer sink.done.set(sink.io);
    var batch: [schema.event_batch_rows]Record = undefined;
    var arena: std.heap.ArenaAllocator = .init(sink.allocator);
    defer arena.deinit();

    while (true) {
        const count = sink.queue.get(sink.io, &batch, 1) catch return;
        defer for (batch[0..count]) |*rec| rec.deinit(sink.allocator);
        defer _ = arena.reset(.retain_capacity);

        sink.writeWithRetries(arena.allocator(), batch[0..count]) catch {
            _ = sink.dropped.fetchAdd(count, .monotonic);
            return;
        };
    }
}

fn writeWithRetries(sink: *PgEventSink, arena: std.mem.Allocator, records: []const Record) error{Canceled}!void {
    var delay = first_retry_delay;
    while (true) {
        var failure: Database.Failure = .{};
        if (sink.writeBatch(arena, records, &failure)) {
            return;
        } else |err| {
            if (err == error.Canceled) return error.Canceled;
            if (!failure.retryable()) {
                _ = sink.dropped.fetchAdd(records.len, .monotonic);
                return;
            }
            try sink.io.sleep(delay, .awake);
            delay = .fromNanoseconds(@min(delay.nanoseconds * 2, max_retry_delay.nanoseconds));
        }
    }
}

fn writeBatch(sink: *PgEventSink, arena: std.mem.Allocator, records: []const Record, failure: *Database.Failure) !void {
    const conn = try sink.db.acquire(arena, failure);
    defer sink.db.release(conn);
    sink.insert(conn, arena, records) catch |err| {
        failure.* = .of(arena, conn, err);
        return err;
    };
}

fn insert(sink: *PgEventSink, conn: *pg.Conn, arena: std.mem.Allocator, records: []const Record) !void {
    var sql: std.Io.Writer.Allocating = .init(arena);
    try schema.writeInsertRunEvents(&sql.writer, sink.sql_table, records.len);
    var stmt = try conn.prepare(sql.written());
    {
        errdefer stmt.deinit();
        for (records) |rec| {
            try stmt.bind(sink.run_id);
            try stmt.bind(rec.seq);
            try stmt.bind(rec.created_at_us);
            try stmt.bind(rec.level);
            try stmt.bind(rec.kind);
            try stmt.bind(rec.message);
            try stmt.bind(rec.payload);
        }
    }
    const result = stmt.execute() catch |err| {
        stmt.deinit();
        return err;
    };
    defer result.deinit();
    try result.drain();
}
