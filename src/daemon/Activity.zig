//! What keeps operord busy: connected clients and runs that have not ended.
//! operord exits once it has been idle for its idle timeout, and waits for
//! the runs to end when it shuts down.
const Activity = @This();

const std = @import("std");

mutex: std.Io.Mutex = .init,
/// Broadcast whenever a count changes.
changed: std.Io.Condition = .init,
clients: usize = 0,
runs: usize = 0,

pub fn clientConnected(activity: *Activity, io: std.Io) void {
    activity.update(io, &activity.clients, .add);
}

pub fn clientDisconnected(activity: *Activity, io: std.Io) void {
    activity.update(io, &activity.clients, .sub);
}

pub fn runStarted(activity: *Activity, io: std.Io) void {
    activity.update(io, &activity.runs, .add);
}

pub fn runEnded(activity: *Activity, io: std.Io) void {
    activity.update(io, &activity.runs, .sub);
}

pub fn clientCount(activity: *Activity, io: std.Io) usize {
    activity.mutex.lockUncancelable(io);
    defer activity.mutex.unlock(io);
    return activity.clients;
}

/// Returns once there have been no clients and no runs for `timeout` in a
/// row. Any change starts the timeout again.
pub fn waitIdle(activity: *Activity, io: std.Io, timeout: std.Io.Duration) std.Io.Cancelable!void {
    try activity.mutex.lock(io);
    defer activity.mutex.unlock(io);
    while (true) {
        if (!activity.isIdle()) {
            try activity.changed.wait(io, &activity.mutex);
            continue;
        }
        activity.changed.waitTimeout(io, &activity.mutex, .{ .duration = .{ .raw = timeout, .clock = .awake } }) catch |err| switch (err) {
            error.Timeout => if (activity.isIdle()) return,
            error.Canceled => |e| return e,
        };
    }
}

/// Waits at most `timeout` for every run to end. Returns whether they did.
pub fn waitForRuns(activity: *Activity, io: std.Io, timeout: std.Io.Duration) bool {
    activity.mutex.lockUncancelable(io);
    defer activity.mutex.unlock(io);
    const deadline: std.Io.Timeout = .{ .deadline = .fromNow(io, .{ .raw = timeout, .clock = .awake }) };
    while (activity.runs > 0) {
        activity.changed.waitTimeout(io, &activity.mutex, deadline) catch return activity.runs == 0;
    }
    return true;
}

fn isIdle(activity: *const Activity) bool {
    return activity.clients == 0 and activity.runs == 0;
}

fn update(activity: *Activity, io: std.Io, count: *usize, comptime op: enum { add, sub }) void {
    activity.mutex.lockUncancelable(io);
    defer activity.mutex.unlock(io);
    switch (op) {
        .add => count.* += 1,
        .sub => count.* -= 1,
    }
    activity.changed.broadcast(io);
}

test "being idle for the whole timeout ends the wait, and activity starts it again" {
    const io = std.testing.io;
    var activity: Activity = .{};
    const timeout: std.Io.Duration = .fromMilliseconds(50);

    const start = std.Io.Clock.awake.now(io);
    activity.clientConnected(io);
    var waiter = try io.concurrent(waitIdle, .{ &activity, io, timeout });
    try io.sleep(.fromMilliseconds(100), .awake);
    activity.clientDisconnected(io);
    try waiter.await(io);
    // The client kept operord busy for 100 ms, and the timeout began after it left.
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() >= 150);

    activity.runStarted(io);
    try std.testing.expect(!activity.waitForRuns(io, .fromMilliseconds(10)));
    activity.runEnded(io);
    try std.testing.expect(activity.waitForRuns(io, .fromMilliseconds(10)));
}
