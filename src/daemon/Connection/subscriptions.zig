//! What a client subscribed to: the events and frames of a run
//! (`run.subscribe`) and the changes to the list of runs (`runs.subscribe`),
//! each pushed to it by a task of its own.
const std = @import("std");
const protocol = @import("protocol");
const Connection = @import("../Connection.zig");
const Runs = @import("../Runs.zig");
const Record = @import("../Runs/Record.zig");
const EventLog = @import("../EventLog.zig");
const pipeline = @import("../../executor/pipeline/root.zig");

const api = protocol.api;
const rpc = protocol.rpc;

/// Tells the client how the list of runs changes.
pub const RunsFeed = struct {
    follower: Runs.Follower = .{},
    /// Set once the response to `runs.subscribe` is written.
    ready: std.Io.Event = .unset,
    task: std.Io.Future(void) = undefined,
};

pub const Subscription = struct {
    record: *Record,
    from_seq: u64,
    frames: ?*pipeline.Subscription,
    /// Set once the response to `run.subscribe` is written, so that no
    /// notification arrives before it.
    ready: std.Io.Event = .unset,
    event_task: std.Io.Future(void) = undefined,
    frame_task: ?std.Io.Future(void) = null,
};

pub fn subscribe(conn: *Connection, arena: std.mem.Allocator, params: api.run_subscribe.Params) !api.Reply(.@"run.subscribe") {
    if (params.from_seq == 0) return .{ .failure = .{ .code = .invalid_params, .message = "events are numbered from 1" } };
    if (findSubscription(conn, params.run) != null) return .{ .failure = .{
        .code = .already_subscribed,
        .message = try arena.print("already subscribed to run '{s}'", .{params.run}),
    } };
    const server = conn.server;
    const record = server.runs.get(params.run) orelse return .{ .failure = try Connection.runNotFound(arena, params.run) };
    errdefer record.release();
    if (record.finalResult()) |final| if (final.run.archived) {
        record.release();
        return .{ .failure = .{ .code = .invalid_params, .message = "Unarchive this run to read events" } };
    };

    const sub = try server.gpa.create(Subscription);
    errdefer server.gpa.destroy(sub);
    sub.* = .{ .record = record, .from_seq = params.from_seq, .frames = null };
    // A run found on disk has ended and has no frames to send.
    if (params.frames) {
        if (record.run) |run| sub.frames = try run.subscribeFrames(pipeline.default_subscription_buffer_size);
    }
    errdefer if (sub.frames) |frames| record.run.?.unsubscribeFrames(frames);

    try conn.subscriptions.ensureUnusedCapacity(server.gpa, 1);
    sub.event_task = try server.io.concurrent(pushEvents, .{ conn, sub });
    errdefer sub.event_task.cancel(server.io);
    if (sub.frames != null) sub.frame_task = try server.io.concurrent(pushFrames, .{ conn, sub });
    conn.subscriptions.appendAssumeCapacity(sub);
    return .{ .result = .{ .seq = record.log.count() } };
}

pub fn unsubscribe(conn: *Connection, params: api.RunRef) !api.Reply(.@"run.unsubscribe") {
    if (findSubscription(conn, params.run)) |index| stop(conn, conn.subscriptions.orderedRemove(index));
    return .{ .result = .{} };
}

fn findSubscription(conn: *const Connection, run_id: []const u8) ?usize {
    for (conn.subscriptions.items, 0..) |sub, i| {
        if (std.mem.eql(u8, sub.record.id, run_id)) return i;
    }
    return null;
}

pub fn stop(conn: *Connection, sub: *Subscription) void {
    const io = conn.server.io;
    sub.event_task.cancel(io);
    if (sub.frame_task) |*task| task.cancel(io);
    if (sub.frames) |frames| sub.record.run.?.unsubscribeFrames(frames);
    sub.record.release();
    conn.server.gpa.destroy(sub);
}

pub fn unsubscribeAll(conn: *Connection) void {
    for (conn.subscriptions.items) |sub| stop(conn, sub);
    conn.subscriptions.deinit(conn.server.gpa);
}

pub fn followRuns(conn: *Connection, arena: std.mem.Allocator) !api.Reply(.@"runs.subscribe") {
    if (conn.runs_feed != null) return .{ .failure = .{ .code = .already_subscribed, .message = "already following the runs" } };
    const server = conn.server;
    const feed = try server.gpa.create(RunsFeed);
    errdefer server.gpa.destroy(feed);
    feed.* = .{};
    // Before listing, so that every change after the list is sent.
    try server.runs.follow(&feed.follower);
    errdefer server.runs.unfollow(&feed.follower);
    const runs = try server.runs.list(arena);
    feed.task = try server.io.concurrent(pushRunChanges, .{ conn, feed });
    conn.runs_feed = feed;
    return .{ .result = .{ .runs = runs } };
}

pub fn stopFollowingRuns(conn: *Connection) void {
    const feed = conn.runs_feed orelse return;
    const server = conn.server;
    feed.task.cancel(server.io);
    server.runs.unfollow(&feed.follower);
    server.gpa.destroy(feed);
    conn.runs_feed = null;
}

/// Sends `run.updated` or `run.removed` for each run that changed, until
/// the task is canceled.
fn pushRunChanges(conn: *Connection, feed: *RunsFeed) void {
    const server = conn.server;
    feed.ready.wait(server.io) catch return;
    var arena: std.heap.ArenaAllocator = .init(server.gpa);
    defer arena.deinit();
    while (true) {
        var changes = server.runs.nextChanges(&feed.follower) catch return;
        defer changes.deinit(server.gpa);
        _ = arena.reset(.retain_capacity);
        sendRunChanges(conn, arena.allocator(), changes.ids.keys()) catch return;
    }
}

fn sendRunChanges(conn: *Connection, arena: std.mem.Allocator, ids: []const []const u8) !void {
    var out: std.Io.Writer.Allocating = .init(arena);
    for (ids) |id| {
        const record = conn.server.runs.get(id) orelse {
            try rpc.write(&out.writer, rpc.Notification(api.RunRef){ .method = "run.removed", .params = .{ .run = id } });
            continue;
        };
        defer record.release();
        const Updated = @FieldType(api.Notification, "run.updated");
        try rpc.write(&out.writer, rpc.Notification(Updated){ .method = "run.updated", .params = .{ .run = try record.info(arena) } });
    }
    try conn.sendBytes(out.written());
}

/// Sends the run's events, starting at `from_seq`, until the final one.
fn pushEvents(conn: *Connection, sub: *Subscription) void {
    sub.ready.wait(conn.server.io) catch return;
    var cursor: EventLog.Cursor = .{ .next_seq = sub.from_seq };
    defer cursor.deinit(conn.server.io);
    var out: std.Io.Writer.Allocating = .init(conn.server.gpa);
    defer out.deinit();
    while (true) {
        out.clearRetainingCapacity();
        const more = sub.record.log.writeNew(&cursor, &out.writer) catch return;
        if (!more) return;
        conn.sendBytes(out.written()) catch return;
    }
}

/// Sends the run's frames as they are produced, until the run has finished.
fn pushFrames(conn: *Connection, sub: *Subscription) void {
    sub.ready.wait(conn.server.io) catch return;
    const gpa = conn.server.gpa;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var frames: [64]pipeline.Frame = undefined;
    while (true) {
        // Fails with error.Closed after the run's last frame.
        const count = sub.frames.?.receive(&frames) catch return;
        defer for (frames[0..count]) |*frame| frame.deinit(gpa);
        _ = arena.reset(.retain_capacity);
        sendFrames(conn, arena.allocator(), sub, frames[0..count]) catch return;
    }
}

fn sendFrames(conn: *Connection, arena: std.mem.Allocator, sub: *Subscription, frames: []const pipeline.Frame) !void {
    const columns = sub.record.run.?.frameColumns();
    const converted = try arena.alloc(api.Frame, frames.len);
    for (frames, converted) |*frame, *out| out.* = try frame.toApi(arena, columns);

    var out: std.Io.Writer.Allocating = .init(arena);
    const Params = @FieldType(api.Notification, "run.frames");
    try rpc.write(&out.writer, rpc.Notification(Params){
        .method = "run.frames",
        .params = .{ .run = sub.record.id, .dropped = sub.frames.?.droppedCount(), .frames = converted },
    });
    try conn.sendBytes(out.written());
}
