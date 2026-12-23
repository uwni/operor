//! A run's events in the order they happened, kept so that clients can
//! subscribe at any time, also after reconnecting or after operord restarted,
//! and receive every event exactly once. It is the run's `EventSink`.
//!
//! Events are numbered from 1 (`seq`). Once the run has its directory
//! (`persist`), each numbered event is appended to `events.jsonl` there, one
//! per line, as the params of the `run.event` notification that carries it;
//! these are the lines `operor attach --json` prints. Subscribers read the
//! events back from the file, so a long run does not fill operord's memory.
//! Until then, and in logs that only collect the events of one request, the
//! events stay in memory.
//!
//! `live` events are not numbered and not written: only the latest is kept,
//! and a subscriber receives the latest one it has not seen yet.
const EventLog = @This();

const std = @import("std");
const protocol = @import("protocol");
const executor_event = @import("../executor/event.zig");
const stored = @import("stored.zig");

const Event = protocol.event.Event;
const State = protocol.event.State;
const rpc = protocol.rpc;
/// One line of `events.jsonl`.
const Line = @FieldType(protocol.api.Notification, "run.event");

pub const file_name = "events.jsonl";

/// Most numbered events `writeNew` writes at once, so that a subscriber
/// catching up on a long log receives it in pieces.
const max_batch = 256;

allocator: std.mem.Allocator,
io: std.Io,
mutex: std.Io.Mutex = .init,
/// Broadcast whenever something is logged.
changed: std.Io.Condition = .init,
/// The numbered events, until the log is persisted.
pending: std.ArrayList(Event) = .empty,
/// Where the log is persisted.
location: ?Location = null,
/// `events.jsonl`, open for appending until the run's final event.
file: ?std.Io.File = null,
/// Length of the whole lines in the file; readers read no further.
size: u64 = 0,
/// Number of numbered events logged so far.
numbered: u64 = 0,
live: ?Event = null,
/// Incremented whenever `live` is replaced.
live_version: u64 = 0,
/// The run's final state once it is logged; nothing is logged after it.
final: ?State = null,
/// Milliseconds since the Unix epoch at which the run ended.
finished_at: ?i64 = null,
summary: ?protocol.event.Summary = null,
/// Events that could not be logged.
dropped: u64 = 0,
/// Holds the line being appended.
line: std.Io.Writer.Allocating,

const Location = struct {
    /// The directory that holds the runs' directories. Not owned.
    dir: std.Io.Dir,
    run_id: []u8,
    /// `<run_id>/events.jsonl`, relative to `dir`.
    sub_path: []u8,

    fn init(allocator: std.mem.Allocator, dir: std.Io.Dir, run_id: []const u8) !Location {
        const id = try allocator.dupe(u8, run_id);
        errdefer allocator.free(id);
        return .{ .dir = dir, .run_id = id, .sub_path = try std.Io.Dir.path.join(allocator, &.{ run_id, file_name }) };
    }

    fn deinit(location: Location, allocator: std.mem.Allocator) void {
        allocator.free(location.run_id);
        allocator.free(location.sub_path);
    }
};

/// Where a subscriber is in the log.
pub const Cursor = struct {
    /// The next numbered event to send.
    next_seq: u64,
    live_version: u64 = 0,
    /// Where event `next_seq` starts in the file, once known.
    offset: ?u64 = null,
    /// The subscriber's own handle to the file.
    file: ?std.Io.File = null,

    pub fn deinit(cursor: *Cursor, io: std.Io) void {
        if (cursor.file) |file| file.close(io);
        cursor.* = undefined;
    }
};

/// A log that keeps its events in memory until `persist` is called.
pub fn init(allocator: std.mem.Allocator, io: std.Io) EventLog {
    return .{ .allocator = allocator, .io = io, .line = .init(allocator) };
}

/// Opens the log of a run that a previous operord recorded in `dir`. A line
/// that was cut short when that operord stopped is removed, and lines that
/// an older operord wrote get the fields they lack (`stored.readLog`). Call
/// `restoreEnd` or `end` next.
pub fn open(allocator: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, run_id: []const u8) !EventLog {
    var log: EventLog = .init(allocator, io);
    errdefer log.deinit();
    log.location = try .init(allocator, dir, run_id);
    const sub_path = log.location.?.sub_path;
    const read = try stored.readLog(allocator, io, dir, sub_path);
    log.numbered = read.lines;
    log.size = read.size;
    const file = try dir.openFile(io, sub_path, .{ .mode = .read_write });
    errdefer file.close(io);
    if (try file.length(io) != log.size) try file.setLength(io, log.size);
    log.file = file;
    return log;
}

/// A ZIP-only record already owns its final state. Attach the restored
/// log without replacing the mutex or invalidating existing readers.
pub fn restoreLocation(log: *EventLog, dir: std.Io.Dir, id: []const u8) !void {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    if (log.location != null) return;
    const location = try Location.init(log.allocator, dir, id);
    errdefer location.deinit(log.allocator);
    const read = try stored.readLog(log.allocator, log.io, dir, location.sub_path);
    log.numbered = read.lines;
    log.size = read.size;
    log.location = location;
}

pub fn deinit(log: *EventLog) void {
    for (log.pending.items) |*ev| ev.deinit(log.allocator);
    log.pending.deinit(log.allocator);
    if (log.file) |file| file.close(log.io);
    if (log.location) |location| location.deinit(log.allocator);
    if (log.live) |*ev| ev.deinit(log.allocator);
    if (log.final) |state| if (state.err) |err| log.allocator.free(err);
    log.line.deinit();
    log.* = undefined;
}

pub fn sink(log: *EventLog) executor_event.EventSink {
    return .{ .ptr = log, .vtable = &.{ .emit = emit } };
}

/// Starts writing the log to `events.jsonl` in the directory of run `run_id`
/// in `dir`, beginning with the events logged so far. `dir` must stay open
/// as long as the log.
pub fn persist(log: *EventLog, dir: std.Io.Dir, run_id: []const u8) !void {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    std.debug.assert(log.location == null);
    log.location = try .init(log.allocator, dir, run_id);
    const file = try dir.createFile(log.io, log.location.?.sub_path, .{ .exclusive = true });
    errdefer file.close(log.io);
    for (log.pending.items, 1..) |ev, seq| try log.append(file, seq, ev);
    for (log.pending.items) |*ev| ev.deinit(log.allocator);
    log.pending.clearAndFree(log.allocator);
    if (log.final == null) log.file = file else file.close(log.io);
}

/// Number of numbered events logged so far.
pub fn count(log: *EventLog) u64 {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    return log.numbered;
}

/// The run's pipeline statistics, once it has stopped.
pub fn lastSummary(log: *EventLog) ?protocol.event.Summary {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    return log.summary;
}

/// Takes the end of a reopened log from the run's record.
pub fn restoreEnd(log: *EventLog, state: State, finished_at: i64, summary: ?protocol.event.Summary) void {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    log.summary = summary;
    log.finish(state, finished_at);
}

/// Logs the final state of a reopened log whose run never logged one,
/// because the operord running it stopped. `at` is when the run ended.
pub fn end(log: *EventLog, state: State, at: i64) void {
    log.logEvent(&.{ .state = state }, at);
}

/// Waits until the log has events `cursor` has not seen, writes them to
/// `out` as `run.event` notifications, and advances `cursor`. Returns false,
/// without writing anything, once every event up to the run's final one has
/// been written. Only for persisted logs.
pub fn writeNew(log: *EventLog, cursor: *Cursor, out: *std.Io.Writer) !bool {
    // The live values are taken now and sent after the numbered events that
    // were logged before them.
    var live: std.Io.Writer.Allocating = .init(log.allocator);
    defer live.deinit();
    const last_seq, const size = snapshot: {
        try log.mutex.lock(log.io);
        defer log.mutex.unlock(log.io);
        while (cursor.next_seq > log.numbered and !log.hasNewLive(cursor)) {
            if (log.final != null) return false;
            try log.changed.wait(log.io, &log.mutex);
        }
        if (log.hasNewLive(cursor)) {
            try rpc.write(&live.writer, rpc.Notification(Line){
                .method = "run.event",
                .params = .{ .run = log.location.?.run_id, .seq = null, .event = log.live.? },
            });
            cursor.live_version = log.live_version;
        }
        break :snapshot .{ log.numbered, log.size };
    };
    if (cursor.next_seq <= last_seq) try log.copyLines(cursor, last_seq, size, out);
    try out.writeAll(live.written());
    return true;
}

/// Copies events from `cursor.next_seq` to `last_seq`, at most `max_batch`,
/// from the file to `out` as notifications. The file holds `size` bytes of
/// whole lines; what follows may still be in the middle of being written.
fn copyLines(log: *EventLog, cursor: *Cursor, last_seq: u64, size: u64, out: *std.Io.Writer) !void {
    const io = log.io;
    const file = cursor.file orelse file: {
        const location = log.location.?;
        cursor.file = try location.dir.openFile(io, location.sub_path, .{});
        break :file cursor.file.?;
    };
    var buffer: [4096]u8 = undefined;
    var reader = file.reader(io, &buffer);
    if (cursor.offset) |offset| {
        try reader.seekTo(offset);
    } else {
        var skip = cursor.next_seq - 1;
        while (skip > 0) : (skip -= 1) _ = try reader.interface.discardDelimiterInclusive('\n');
    }

    const batch_end = @min(last_seq, cursor.next_seq + max_batch - 1);
    while (cursor.next_seq <= batch_end) : (cursor.next_seq += 1) {
        try out.writeAll(rpc.notificationStart("run.event"));
        _ = try reader.interface.streamDelimiterLimit(out, '\n', .limited64(size - reader.logicalPos()));
        if (try reader.interface.takeByte() != '\n') return error.InvalidLog;
        try out.writeAll(rpc.notification_end);
    }
    cursor.offset = reader.logicalPos();
}

/// A finished run has no live values to show.
fn hasNewLive(log: *const EventLog, cursor: *const Cursor) bool {
    return log.final == null and cursor.live_version != log.live_version;
}

fn emit(ctx: *anyopaque, ev: *const Event) void {
    const log: *EventLog = @ptrCast(@alignCast(ctx));
    log.logEvent(ev, std.Io.Clock.real.now(log.io).toMilliseconds());
}

fn logEvent(log: *EventLog, ev: *const Event, now: i64) void {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    defer log.changed.broadcast(log.io);

    log.add(ev) catch {
        log.dropped += 1;
    };
    switch (ev.*) {
        .summary => |summary| log.summary = summary,
        // Subscribers wait for the final state, so it is recorded even when
        // the event itself could not be logged.
        .state => |state| if (state.status.isFinal()) log.finish(state, now),
        else => {},
    }
}

fn add(log: *EventLog, ev: *const Event) !void {
    if (ev.* == .live) {
        const copy = try ev.clone(log.allocator);
        if (log.live) |*old| old.deinit(log.allocator);
        log.live = copy;
        log.live_version += 1;
        return;
    }
    if (log.file) |file| {
        try log.append(file, log.numbered + 1, ev.*);
    } else {
        try log.pending.ensureUnusedCapacity(log.allocator, 1);
        log.pending.appendAssumeCapacity(try ev.clone(log.allocator));
    }
    log.numbered += 1;
}

/// Writes event `seq` at the end of the file. A line that could not be
/// written completely is overwritten by the next one.
fn append(log: *EventLog, file: std.Io.File, seq: u64, ev: Event) !void {
    log.line.clearRetainingCapacity();
    try rpc.write(&log.line.writer, Line{ .run = log.location.?.run_id, .seq = seq, .event = ev });
    try file.writePositionalAll(log.io, log.line.written(), log.size);
    log.size += log.line.written().len;
}

fn finish(log: *EventLog, state: State, at: i64) void {
    if (log.final != null) return;
    log.final = .{
        .status = state.status,
        .err = if (state.err) |err| log.allocator.dupe(u8, err) catch null else null,
    };
    log.finished_at = at;
    if (log.file) |file| {
        file.close(log.io);
        log.file = null;
    }
}

const testing = std.testing;

fn expectLines(text: []const u8, expected: usize) !void {
    try testing.expectEqual(expected, std.mem.count(u8, text, "\n"));
}

test "subscribers read every numbered event once, the latest live values, and an end" {
    const gpa = testing.allocator;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    var log: EventLog = .init(gpa, io);
    defer log.deinit();
    const s = log.sink();
    // Logged before the run has its directory.
    s.emit(&.{ .plan = .{ .expected_iterations = 2 } });
    try tmp.dir.createDir(io, "r1", .default_dir);
    try log.persist(tmp.dir, "r1");

    s.emit(&.{ .state = .{ .status = .running } });
    const first_values = [_]protocol.event.Live.Value{.{ .name = "v", .value = "1" }};
    const second_values = [_]protocol.event.Live.Value{.{ .name = "v", .value = "2" }};
    s.emit(&.{ .live = .{ .task_index = 0, .task_name = "t", .values = &first_values } });
    s.emit(&.{ .live = .{ .task_index = 0, .task_name = "t", .values = &second_values } });

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var cursor: Cursor = .{ .next_seq = 1 };
    defer cursor.deinit(io);
    try testing.expect(try log.writeNew(&cursor, &out.writer));
    const written = out.written();
    try expectLines(written, 3);
    try testing.expect(std.mem.startsWith(u8, written, "{\"jsonrpc\":\"2.0\",\"method\":\"run.event\",\"params\":{\"run\":\"r1\",\"seq\":1,\"event\":{\"type\":\"plan\""));
    try testing.expect(std.mem.containsAtLeast(u8, written, 1, "\"seq\":null,\"event\":{\"type\":\"live\""));
    try testing.expect(std.mem.containsAtLeast(u8, written, 1, "\"value\":\"2\""));
    try testing.expect(!std.mem.containsAtLeast(u8, written, 1, "\"value\":\"1\""));

    s.emit(&.{ .summary = .{ .buffer_capacity = 4, .max_buffer_usage = 1, .current_buffer_usage = 0, .frame_buffer_overflows = 0, .max_usage_percent = 25, .current_usage_percent = 0 } });
    s.emit(&.{ .state = .{ .status = .failed, .err = "FileSinkFailed" } });
    out.clearRetainingCapacity();
    try testing.expect(try log.writeNew(&cursor, &out.writer));
    try expectLines(out.written(), 2);
    try testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\"seq\":4,"));

    out.clearRetainingCapacity();
    try testing.expect(!try log.writeNew(&cursor, &out.writer));
    try testing.expectEqual(@as(usize, 0), out.written().len);
    try testing.expectEqualStrings("FileSinkFailed", log.final.?.err.?);
    try testing.expectEqual(@as(usize, 4), log.summary.?.buffer_capacity);

    // A late subscriber starting in the middle gets the rest, without live values.
    var late: Cursor = .{ .next_seq = 3 };
    defer late.deinit(io);
    try testing.expect(try log.writeNew(&late, &out.writer));
    try expectLines(out.written(), 2);
    try testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, "\"type\":\"live\""));

    // The file holds the params of the numbered events, one per line.
    const file = try tmp.dir.readFileAlloc(io, "r1/" ++ file_name, gpa, .limited(1 << 16));
    defer gpa.free(file);
    try expectLines(file, 4);
    try testing.expect(std.mem.startsWith(u8, file, "{\"run\":\"r1\",\"seq\":1,\"event\":{\"type\":\"plan\""));
}

test "a reopened log drops a cut-off line and ends with the state it is given" {
    const gpa = testing.allocator;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "r1", .default_dir);
    try tmp.dir.writeFile(io, .{
        .sub_path = "r1/" ++ file_name,
        .data = "{\"run\":\"r1\",\"seq\":1,\"event\":{\"type\":\"plan\",\"data\":{\"expected_iterations\":null}}}\n" ++
            "{\"run\":\"r1\",\"seq\":2,\"event\":{\"type\":\"state\",\"data\":{\"status\":\"running\",\"err\":null}}}\n" ++
            "{\"run\":\"r1\",\"seq\":3,\"ev",
    });

    var log: EventLog = try .open(gpa, io, tmp.dir, "r1");
    defer log.deinit();
    try testing.expectEqual(@as(u64, 2), log.count());
    log.end(.{ .status = .failed, .err = "OperordExited" }, 1234);
    try testing.expectEqual(@as(?i64, 1234), log.finished_at);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var cursor: Cursor = .{ .next_seq = 1 };
    defer cursor.deinit(io);
    try testing.expect(try log.writeNew(&cursor, &out.writer));
    try expectLines(out.written(), 3);
    try testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\"seq\":3,\"event\":{\"type\":\"state\",\"data\":{\"status\":\"failed\",\"err\":\"OperordExited\"}}"));
    out.clearRetainingCapacity();
    try testing.expect(!try log.writeNew(&cursor, &out.writer));

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const file = try tmp.dir.readFileAlloc(io, "r1/" ++ file_name, arena.allocator(), .limited(1 << 16));
    try expectLines(file, 3);
    try testing.expect(std.mem.endsWith(u8, file, "\"OperordExited\"}}}\n"));
}
