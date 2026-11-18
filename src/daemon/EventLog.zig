//! A run's events in the order they happened, kept so that clients can
//! subscribe at any time, also after reconnecting, and receive every event
//! exactly once. It is the run's `EventSink`.
//!
//! Events are numbered from 1 (`seq`). `live` events are not numbered: only
//! the latest is kept, and a subscriber receives the latest one it has not
//! seen yet.
const EventLog = @This();

const std = @import("std");
const protocol = @import("protocol");
const executor_event = @import("../executor/event.zig");

const Event = protocol.event.Event;
const rpc = protocol.rpc;

/// Most numbered events `writeNew` writes at once, so that a subscriber
/// catching up on a long log receives it in pieces.
const max_batch = 256;

allocator: std.mem.Allocator,
io: std.Io,
mutex: std.Io.Mutex = .init,
/// Broadcast whenever something is logged.
changed: std.Io.Condition = .init,
/// Event `seq` is at index `seq - 1`.
events: std.ArrayList(Event) = .empty,
live: ?Event = null,
/// Incremented whenever `live` is replaced.
live_version: u64 = 0,
/// The run's final state once it is logged; nothing is logged after it.
final: ?protocol.event.State = null,
/// Milliseconds since the Unix epoch at which `final` was logged.
finished_at: ?i64 = null,
summary: ?protocol.event.Summary = null,
/// Events that could not be logged because copying them failed.
dropped: u64 = 0,

/// Where a subscriber is in the log.
pub const Cursor = struct {
    /// The next numbered event to send.
    next_seq: u64,
    live_version: u64 = 0,
};

pub fn init(allocator: std.mem.Allocator, io: std.Io) EventLog {
    return .{ .allocator = allocator, .io = io };
}

pub fn deinit(log: *EventLog) void {
    for (log.events.items) |*ev| ev.deinit(log.allocator);
    log.events.deinit(log.allocator);
    if (log.live) |*ev| ev.deinit(log.allocator);
    log.* = undefined;
}

pub fn sink(log: *EventLog) executor_event.EventSink {
    return .{ .ptr = log, .vtable = &.{ .emit = emit } };
}

/// Number of numbered events logged so far.
pub fn count(log: *EventLog) u64 {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    return log.events.items.len;
}

/// The run's pipeline statistics, once it has stopped.
pub fn lastSummary(log: *EventLog) ?protocol.event.Summary {
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    return log.summary;
}

/// Waits until the log has events `cursor` has not seen, writes them to
/// `out` as `run.event` notifications, and advances `cursor`. Returns false,
/// without writing anything, once every event up to the run's final one has
/// been written.
pub fn writeNew(log: *EventLog, run_id: []const u8, cursor: *Cursor, out: *std.Io.Writer) !bool {
    try log.mutex.lock(log.io);
    defer log.mutex.unlock(log.io);

    while (true) {
        if (cursor.next_seq <= log.events.items.len or log.hasNewLive(cursor)) break;
        if (log.final != null) return false;
        try log.changed.wait(log.io, &log.mutex);
    }

    const first: usize = @intCast(cursor.next_seq - 1);
    const end = @min(log.events.items.len, first + max_batch);
    if (first < end) {
        for (log.events.items[first..end], first + 1..) |ev, seq| try writeEvent(out, run_id, seq, ev);
        cursor.next_seq = end + 1;
    }
    if (log.hasNewLive(cursor)) {
        try writeEvent(out, run_id, null, log.live.?);
        cursor.live_version = log.live_version;
    }
    return true;
}

/// A finished run has no live values to show.
fn hasNewLive(log: *const EventLog, cursor: *const Cursor) bool {
    return log.final == null and cursor.live_version != log.live_version;
}

fn writeEvent(out: *std.Io.Writer, run_id: []const u8, seq: ?u64, ev: Event) !void {
    const Params = @FieldType(protocol.api.Notification, "run.event");
    try rpc.write(out, rpc.Notification(Params){
        .method = "run.event",
        .params = .{ .run = run_id, .seq = seq, .event = ev },
    });
}

fn emit(ctx: *anyopaque, ev: *const Event) void {
    const log: *EventLog = @ptrCast(@alignCast(ctx));
    const now = std.Io.Clock.real.now(log.io).toMilliseconds();

    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    defer log.changed.broadcast(log.io);

    log.add(ev, now) catch {
        log.dropped += 1;
        // Subscribers wait for the final state, so it must be recorded even
        // when the event itself could not be copied.
        if (ev.* == .state and ev.state.status.isFinal()) {
            log.final = .{ .status = ev.state.status };
            log.finished_at = now;
        }
    };
}

fn add(log: *EventLog, ev: *const Event, now: i64) !void {
    if (ev.* == .live) {
        const copy = try ev.clone(log.allocator);
        if (log.live) |*old| old.deinit(log.allocator);
        log.live = copy;
        log.live_version += 1;
        return;
    }

    try log.events.ensureUnusedCapacity(log.allocator, 1);
    const copy = try ev.clone(log.allocator);
    log.events.appendAssumeCapacity(copy);
    switch (copy) {
        .summary => |summary| log.summary = summary,
        .state => |state| if (state.status.isFinal()) {
            log.final = state;
            log.finished_at = now;
        },
        else => {},
    }
}

test "subscribers get every numbered event once, the latest live values, and an end" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var log: EventLog = .init(gpa, io);
    defer log.deinit();
    const s = log.sink();

    s.emit(&.{ .plan = .{ .expected_iterations = 2 } });
    s.emit(&.{ .state = .{ .status = .running } });
    const first_values = [_]protocol.event.Live.Value{.{ .name = "v", .value = "1" }};
    const second_values = [_]protocol.event.Live.Value{.{ .name = "v", .value = "2" }};
    s.emit(&.{ .live = .{ .task_index = 0, .task_name = "t", .values = &first_values } });
    s.emit(&.{ .live = .{ .task_index = 0, .task_name = "t", .values = &second_values } });

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var cursor: Cursor = .{ .next_seq = 1 };
    try std.testing.expect(try log.writeNew("r1", &cursor, &out.writer));
    const written = out.written();
    try std.testing.expectEqual(@as(usize, 3), std.mem.count(u8, written, "\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, written, 1, "\"seq\":1,\"event\":{\"type\":\"plan\""));
    try std.testing.expect(std.mem.containsAtLeast(u8, written, 1, "\"seq\":null,\"event\":{\"type\":\"live\""));
    try std.testing.expect(std.mem.containsAtLeast(u8, written, 1, "\"value\":\"2\""));
    try std.testing.expect(!std.mem.containsAtLeast(u8, written, 1, "\"value\":\"1\""));

    s.emit(&.{ .summary = .{ .buffer_capacity = 4, .max_buffer_usage = 1, .current_buffer_usage = 0, .frame_buffer_overflows = 0 } });
    s.emit(&.{ .state = .{ .status = .failed, .err = "FileSinkFailed" } });
    out.clearRetainingCapacity();
    try std.testing.expect(try log.writeNew("r1", &cursor, &out.writer));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, out.written(), "\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\"seq\":4,"));

    out.clearRetainingCapacity();
    try std.testing.expect(!try log.writeNew("r1", &cursor, &out.writer));
    try std.testing.expectEqual(@as(usize, 0), out.written().len);
    try std.testing.expectEqualStrings("FileSinkFailed", log.final.?.err.?);
    try std.testing.expectEqual(@as(usize, 4), log.summary.?.buffer_capacity);

    // A late subscriber starting in the middle sees the rest, without live values.
    var late: Cursor = .{ .next_seq = 3 };
    try std.testing.expect(try log.writeNew("r1", &late, &out.writer));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, out.written(), "\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, "\"type\":\"live\""));
}
