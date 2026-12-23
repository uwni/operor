//! Owned by the pipeline consumer. The sampler never enters SQLite.
const Writer = @This();
const std = @import("std");
const Database = @import("Database.zig");
const RunStore = @import("../RunStore.zig");
const Sink = RunStore.FrameSink;
const Allocator = std.mem.Allocator;

allocator: Allocator,
io: std.Io,
db: Database,
insert: Database.Statement,
scratch: std.Io.Writer.Allocating,
batch_size: usize,
interval_ms: i64,
batch: @import("../../executor/pipeline/Backlog.zig") = undefined,
disk_full: @import("protocol").Config.DiskFull,
abort: std.atomic.Value(bool) = .init(false),
retry_at: i64 = 0,
losses: [256]Buffer.Gap = undefined,
loss_count: usize = 0,
loss_overflow: bool = false,

deadline: i64 = 0,
failed: std.atomic.Value(bool) = .init(false),
events: ?*Sink.EventQueue = null,

pub fn init(a: Allocator, io: std.Io, db: Database, meta: *const RunStore.RunMeta) !Sink {
    if (meta.columns.len != meta.column_types.len) return error.InvalidColumns;
    try db.exec("BEGIN IMMEDIATE");
    errdefer db.exec("ROLLBACK") catch {};
    try db.exec("CREATE TABLE run(id TEXT PRIMARY KEY,recipe TEXT,owner TEXT,note TEXT,created_ms INTEGER,finished_ms INTEGER,status TEXT,error TEXT)");
    const run = try db.prepare("INSERT INTO run VALUES(?,?,?,?,?,NULL,'running',NULL)");
    defer run.deinit();
    try run.text(1, meta.run_id);
    try run.text(2, meta.recipe_name);
    try run.text(3, meta.owner);
    try run.text(4, meta.note);
    try run.integer(5, meta.created_at_ms);
    try run.execute();
    try db.exec("CREATE TABLE losses(first_seq INTEGER,last_seq INTEGER,start_us INTEGER,end_us INTEGER,count INTEGER)");
    try db.exec("CREATE TABLE columns(position INTEGER PRIMARY KEY,name TEXT UNIQUE,kind TEXT,unit TEXT)");
    const col = try db.prepare("INSERT INTO columns VALUES(?,?,?,NULL)");
    defer col.deinit();
    var ddl: std.Io.Writer.Allocating = .init(a);
    defer ddl.deinit();
    var sql: std.Io.Writer.Allocating = .init(a);
    defer sql.deinit();
    try ddl.writer.writeAll("CREATE TABLE measurements(seq INTEGER PRIMARY KEY, recorded_at INTEGER NOT NULL");
    try sql.writer.writeAll("INSERT INTO measurements VALUES(?,?");
    for (meta.columns, meta.column_types, 0..) |name, kind, i| {
        try col.reset();
        try col.integer(1, @intCast(i));
        try col.text(2, name);
        try col.text(3, @tagName(kind));
        try col.execute();
        try ddl.writer.writeAll(", \"");
        for (name) |c| {
            if (c == 0) return error.InvalidColumn;
            if (c == '"') try ddl.writer.writeByte(c);
            try ddl.writer.writeByte(c);
        }
        try ddl.writer.writeAll(switch (kind) {
            .int, .bool => "\" INTEGER",
            .float => "\" REAL",
            else => "\" TEXT",
        });
        try sql.writer.writeAll(",?");
    }
    try ddl.writer.writeByte(')');
    try sql.writer.writeByte(')');
    try db.exec(ddl.written());
    const insert = try db.prepare(sql.written());
    errdefer insert.deinit();
    const self = try a.create(Writer);
    errdefer a.destroy(self);
    try db.exec("COMMIT");
    self.* = .{ .allocator = a, .scratch = .init(a), .db = db, .io = io, .insert = insert, .batch_size = meta.batch_size, .disk_full = meta.disk_full, .interval_ms = meta.interval_ms };
    return .{ .ptr = self, .vtable = &.{ .start = start, .attach = attach, .gap = gap, .push = push, .tick = tick, .finish = finish, .destroy = destroy, .shouldStop = shouldStop } };
}

fn start(ptr: *anyopaque, events: *Sink.EventQueue) !void {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    self.events = events;
}
const Buffer = @import("../../executor/pipeline/FrameBuffer.zig");
fn attach(ptr: *anyopaque, buffer: *Buffer, policy: Buffer.Policy) void {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    self.batch = .{ .buffer = buffer, .policy = policy, .onDrop = gap, .context = ptr };
}
fn gap(ptr: *anyopaque, g: Buffer.Gap) void {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    if (self.failed.load(.acquire)) return;
    if (self.loss_count > 0) {
        const previous = &self.losses[self.loss_count - 1];
        if (previous.last + 1 == g.first) {
            previous.last = g.last;
            previous.end_us = g.end_us;
            return;
        }
    }
    if (self.loss_count == self.losses.len) {
        self.loss_overflow = true;
        return;
    }
    if (self.loss_count == 0 and self.batch.count == 0) self.deadline = self.now() + self.interval_ms;
    self.losses[self.loss_count] = g;
    self.loss_count += 1;
}
fn recordGap(self: *Writer, g: Buffer.Gap) !void {
    const q = try self.db.prepare("INSERT INTO losses VALUES (?,?,?,?,?)");
    defer q.deinit();
    try q.integer(1, @intCast(g.first));
    try q.integer(2, @intCast(g.last));
    try q.integer(3, g.start_us);
    try q.integer(4, g.end_us);
    try q.integer(5, @intCast(g.last - g.first + 1));
    try q.execute();
}
fn commit(self: *Writer) !void {
    try self.db.exec("BEGIN IMMEDIATE");
    errdefer self.db.exec("ROLLBACK") catch {};
    for (self.losses[0..self.loss_count]) |g| try self.recordGap(g);
    var it = self.batch.iterator();
    while (it.next()) |page| {
        for (page) |*frame| try self.append(frame);
    }
    try self.db.exec("COMMIT");
    self.loss_count = 0;
    self.batch.clear();
}
fn append(self: *Writer, frame: *const Sink.Frame) !void {
    const s = self.insert;
    try s.reset();
    try s.integer(1, @intCast(frame.seq));
    try s.integer(2, frame.time_us);
    for (0..frame.columns()) |col| {
        const i: c_int = @intCast(col + 3);
        const v = frame.getColumn(col) orelse continue;
        switch (v) {
            .int => |n| try s.integer(i, n),
            .float => |n| try s.real(i, n),
            .bool => |b| try s.integer(i, @intFromBool(b)),
            .string => |str| try s.text(i, str),
            .list => try s.text(i, try Sink.Frame.text(&self.scratch, v)),
        }
    }
    try s.execute();
}
fn now(self: *Writer) i64 {
    return std.Io.Clock.awake.now(self.io).toMilliseconds();
}
fn flush(self: *Writer, final: bool) void {
    if ((self.batch.count == 0 and self.loss_count == 0) or self.failed.load(.acquire)) return;
    if (!final and self.now() < self.retry_at) return;
    self.commit() catch |err| {
        if (!final and self.disk_full == .retry and (err == error.NoSpaceLeft or err == error.DatabaseBusy)) {
            if (self.retry_at == 0) if (self.events) |ev| ev.push(.{ .warning = .{ .database_unreachable = .{ .err = @errorName(err) } } });
            self.retry_at = self.now() + 1000;
            return;
        }
        self.fail(err);
        return;
    };
    if (self.retry_at != 0) if (self.events) |ev| ev.push(.{ .warning = .database_reachable });
    self.retry_at = 0;
}
fn fail(self: *Writer, err: anyerror) void {
    if (self.failed.swap(true, .acq_rel)) return;
    if (self.disk_full == .abort or err == error.BufferOverflow) self.abort.store(true, .release);
    if (self.events) |ev| ev.push(.{ .run_error = .{ .database_write_failed = .{ .err = @errorName(err), .frames = self.batch.count + self.batch.dropped } } });
}
fn push(ptr: *anyopaque, frame: *const Sink.Frame) void {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    if (self.failed.load(.acquire)) return;
    if (self.batch.count == 0) self.deadline = self.now() + self.interval_ms;
    self.batch.add(frame) catch |err| return self.fail(err);
    if (self.loss_count >= self.losses.len / 2 or self.batch.count >= self.batch_size or self.now() >= self.deadline) self.flush(false);
}
fn tick(ptr: *anyopaque) void {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    if (self.now() >= self.deadline) self.flush(false);
}
fn shouldStop(ptr: *const anyopaque) ?Sink.StopReason {
    const self: *const Writer = @ptrCast(@alignCast(ptr));
    return if (self.abort.load(.acquire)) .write_failed else null;
}
fn finish(ptr: *anyopaque) bool {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    self.flush(true);
    if (self.loss_overflow or self.batch.buffer.gaps.overflowCount() != 0) self.fail(error.IncompleteLossLog);
    if (self.batch.dropped != 0) self.fail(error.FrameLoss);
    self.batch.clear();
    return !self.failed.load(.acquire);
}
fn destroy(ptr: *anyopaque) void {
    const self: *Writer = @ptrCast(@alignCast(ptr));
    self.scratch.deinit();
    self.insert.deinit();
    self.db.close();
    self.allocator.destroy(self);
}

test "SQLite disk full retries the batch, disables the sink or aborts as configured" {
    const t = std.testing;
    var lib = try Database.Library.load();
    defer lib.lib.close();
    const value = try t.allocator.alloc(u8, 128 * 1024);
    defer t.allocator.free(value);
    @memset(value, 'x');
    const cells = [_]?@import("../../executor/pipeline/frame.zig").Value{.{ .string = .borrow(value) }};
    for (std.enums.values(@import("protocol").Config.DiskFull)) |policy| {
        const db = try lib.open(":memory:", .create);
        var queue = try Buffer.init(t.allocator, 4, 2 << 20, 1 << 30);
        defer queue.deinit();
        const sink = try init(t.allocator, t.io, db, &.{
            .run_id = "r",
            .recipe_name = "test",
            .recipe_path = "",
            .recipe_source = "",
            .adapters = &.{},
            .columns = &.{"value"},
            .column_types = &.{.string},
            .created_at_ms = 0,
            .buffer_size = 4,
            .batch_size = 1,
            .disk_full = policy,
        });
        defer sink.destroy();
        sink.vtable.attach.?(sink.ptr, &queue, .drop_newest);
        try db.exec("PRAGMA max_page_count=1");
        var frame = try Sink.Frame.fromValues(t.allocator, &cells);
        defer frame.deinit(t.allocator);
        frame.seq = 1;
        sink.push(&frame);
        try t.expectEqual(policy == .abort, sink.shouldStop() != null);
        sink.vtable.gap.?(sink.ptr, .{ .first = 2, .last = 5, .start_us = 10, .end_us = 13 });
        try db.exec("PRAGMA max_page_count=10000");
        try t.expectEqual(policy == .retry, sink.finish());
        const stmt = try db.prepare("SELECT length(value) FROM measurements");
        defer stmt.deinit();
        try t.expectEqual(policy == .retry, try stmt.next());
        if (policy == .retry) {
            try t.expectEqual(@as(i64, @intCast(value.len)), stmt.number(0));
            const loss = try db.prepare("SELECT count FROM losses WHERE first_seq=2 AND last_seq=5");
            defer loss.deinit();
            try t.expect(try loss.next());
            try t.expectEqual(4, loss.number(0));
        }
    }
}
