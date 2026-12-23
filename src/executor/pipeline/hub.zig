//! Fans a run's frames out to subscribers such as operord's clients and the
//! API server. Every subscription has its own bounded queue; while it is
//! full, new frames for that subscriber are dropped and counted, so a slow
//! subscriber never slows the run or other subscribers down.
const std = @import("std");
const frame_mod = @import("frame.zig");

const Frame = frame_mod.Frame;

pub const default_subscription_buffer_size: usize = 256;

/// A bounded queue of frames that never makes the sender wait: a frame that
/// does not fit is dropped and counted.
pub const Subscription = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    buffer: []Frame,
    queue: std.Io.Queue(Frame),
    /// Frames that were not queued because the queue was full or copying failed.
    dropped: std.atomic.Value(u64) = .init(0),

    fn init(allocator: std.mem.Allocator, io: std.Io, capacity: usize) !Subscription {
        const buffer = try allocator.alloc(Frame, @max(capacity, 1));
        return .{
            .allocator = allocator,
            .io = io,
            .buffer = buffer,
            .queue = .init(buffer),
        };
    }

    /// Frees the queue and the frames still in it.
    fn deinit(self: *Subscription) void {
        self.close();
        var frames: [16]Frame = undefined;
        while (true) {
            const count = self.queue.getUncancelable(self.io, &frames, 0) catch break;
            if (count == 0) break;
            for (frames[0..count]) |*frame| frame.deinit(self.allocator);
        }
        self.allocator.free(self.buffer);
    }

    /// Waits for at least one frame, then moves as many queued frames as fit
    /// into `buffer` and returns how many. The caller owns them. Returns
    /// `error.Closed` once the subscription is closed and every frame was taken.
    pub fn receive(self: *Subscription, buffer: []Frame) (std.Io.QueueClosedError || std.Io.Cancelable)!usize {
        return self.queue.get(self.io, buffer, 1);
    }

    /// Like `receive`, but returns at once with the frames already queued,
    /// possibly none.
    pub fn receiveQueued(self: *Subscription, buffer: []Frame) std.Io.QueueClosedError!usize {
        return self.queue.getUncancelable(self.io, buffer, 0);
    }

    /// Number of frames this subscriber did not receive.
    pub fn droppedCount(self: *const Subscription) u64 {
        return self.dropped.load(.monotonic);
    }

    /// Stops new frames from being queued. Safe to call from any thread, more than once.
    pub fn close(self: *Subscription) void {
        self.queue.close(self.io);
    }

    /// Retains one immutable snapshot, or counts it as dropped.
    fn send(self: *Subscription, frame: *const Frame) void {
        var copy = frame.retain(self.allocator) catch {
            _ = self.dropped.fetchAdd(1, .monotonic);
            return;
        };
        const queued = self.queue.putUncancelable(self.io, &.{copy}, 0) catch 0;
        if (queued == 0) {
            copy.deinit(self.allocator);
            _ = self.dropped.fetchAdd(1, .monotonic);
        }
    }
};

pub const Hub = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    /// Frames from the pipeline's consumer thread, waiting for the broadcaster.
    inbound: Subscription,
    broadcaster_thread: ?std.Thread = null,

    subscriptions_mutex: std.Io.Mutex = .init,
    subscriptions: std.ArrayList(*Subscription) = .empty,
    /// False once every frame of the run has been delivered.
    running: std.atomic.Value(bool) = .init(true),

    latest_mutex: std.Io.Mutex = .init,
    latest_frame: Frame = .{},
    frame_count: std.atomic.Value(u64) = .init(0),

    pub fn create(allocator: std.mem.Allocator, io: std.Io, buffer_size: usize) !*Hub {
        const hub = try allocator.create(Hub);
        errdefer allocator.destroy(hub);
        hub.* = .{
            .allocator = allocator,
            .io = io,
            .inbound = try .init(allocator, io, buffer_size),
        };
        return hub;
    }

    /// Frees the hub. Every subscription must have been removed with `unsubscribe`.
    pub fn destroy(self: *Hub) void {
        std.debug.assert(self.broadcaster_thread == null);
        std.debug.assert(self.subscriptions.items.len == 0);
        self.subscriptions.deinit(self.allocator);
        self.latest_frame.deinit(self.allocator);
        self.inbound.deinit();
        self.allocator.destroy(self);
    }

    pub fn start(self: *Hub) !void {
        self.broadcaster_thread = try std.Thread.spawn(.{}, broadcasterMain, .{self});
    }

    /// Delivers the remaining frames, then closes every subscription. Call
    /// after the last `push`.
    pub fn stopAndJoin(self: *Hub) void {
        self.inbound.close();
        if (self.broadcaster_thread) |thread| {
            thread.join();
            self.broadcaster_thread = null;
        }

        self.subscriptions_mutex.lockUncancelable(self.io);
        defer self.subscriptions_mutex.unlock(self.io);
        self.running.store(false, .release);
        for (self.subscriptions.items) |subscription| subscription.close();
    }

    /// Queues `frame` for the subscribers. Only the pipeline's
    /// consumer thread may call this.
    pub fn push(self: *Hub, frame: *const Frame) void {
        self.inbound.send(frame);
    }

    /// Adds a subscriber that receives every frame from now on, keeping up
    /// to `buffer_size` frames it has not taken yet. After the run has
    /// finished, the new subscription starts closed.
    pub fn subscribe(self: *Hub, buffer_size: usize) !*Subscription {
        const subscription = try self.allocator.create(Subscription);
        errdefer self.allocator.destroy(subscription);
        subscription.* = try .init(self.allocator, self.io, buffer_size);
        errdefer subscription.deinit();

        self.subscriptions_mutex.lockUncancelable(self.io);
        defer self.subscriptions_mutex.unlock(self.io);
        try self.subscriptions.append(self.allocator, subscription);
        if (!self.running.load(.acquire)) subscription.close();
        return subscription;
    }

    /// Removes and frees `subscription`. Its subscriber must not use it afterwards.
    pub fn unsubscribe(self: *Hub, subscription: *Subscription) void {
        {
            self.subscriptions_mutex.lockUncancelable(self.io);
            defer self.subscriptions_mutex.unlock(self.io);
            for (self.subscriptions.items, 0..) |item, i| {
                if (item == subscription) {
                    _ = self.subscriptions.swapRemove(i);
                    break;
                }
            }
        }
        subscription.deinit();
        self.allocator.destroy(subscription);
    }

    /// Returns a copy of the latest frame, or null before the first frame.
    pub fn latest(self: *Hub, allocator: std.mem.Allocator) !?Frame {
        self.latest_mutex.lockUncancelable(self.io);
        defer self.latest_mutex.unlock(self.io);
        if (self.latest_frame.columns() == 0) return null;
        return try self.latest_frame.clone(allocator);
    }

    pub fn frameCount(self: *const Hub) u64 {
        return self.frame_count.load(.monotonic);
    }

    pub fn isRunning(self: *const Hub) bool {
        return self.running.load(.acquire);
    }

    fn broadcasterMain(self: *Hub) void {
        var frames: [64]Frame = undefined;
        while (true) {
            const count = self.inbound.queue.getUncancelable(self.io, &frames, 1) catch break;
            for (frames[0..count]) |*frame| {
                self.fanOut(frame);
                frame.deinit(self.allocator);
            }
        }
    }

    fn fanOut(self: *Hub, frame: *const Frame) void {
        _ = self.frame_count.fetchAdd(1, .monotonic);

        if (frame.retain(self.allocator)) |copy| {
            self.latest_mutex.lockUncancelable(self.io);
            defer self.latest_mutex.unlock(self.io);
            self.latest_frame.deinit(self.allocator);
            self.latest_frame = copy;
        } else |_| {}

        self.subscriptions_mutex.lockUncancelable(self.io);
        defer self.subscriptions_mutex.unlock(self.io);
        for (self.subscriptions.items) |subscription| subscription.send(frame);
    }
};

fn testFrame(allocator: std.mem.Allocator, value: []const u8) !Frame {
    return Frame.fromValues(allocator, &.{.{ .string = .borrow(value) }});
}

test "subscribers receive frames until the hub stops" {
    const gpa = std.testing.allocator;
    const hub: *Hub = try .create(gpa, std.testing.io, 64);
    defer hub.destroy();

    const first = try hub.subscribe(16);
    defer hub.unsubscribe(first);
    const second = try hub.subscribe(16);
    defer hub.unsubscribe(second);

    try hub.start();
    for ([_][]const u8{ "1", "2", "3" }) |value| {
        var frame = try testFrame(gpa, value);
        defer frame.deinit(gpa);
        hub.push(&frame);
    }
    hub.stopAndJoin();

    for ([_]*Subscription{ first, second }) |subscription| {
        var frames: [8]Frame = undefined;
        const count = try subscription.receive(&frames);
        defer for (frames[0..count]) |*frame| frame.deinit(gpa);
        try std.testing.expectEqual(@as(usize, 3), count);
        for (frames[0..count], [_][]const u8{ "1", "2", "3" }) |frame, expected| {
            try std.testing.expectEqualStrings(expected, frame.getColumn(0).?.string);
        }
        try std.testing.expectError(error.Closed, subscription.receive(&frames));
        try std.testing.expectEqual(@as(u64, 0), subscription.droppedCount());
    }

    try std.testing.expectEqual(@as(u64, 3), hub.frameCount());
    try std.testing.expect(!hub.isRunning());
    var latest = (try hub.latest(gpa)).?;
    defer latest.deinit(gpa);
    try std.testing.expectEqualStrings("3", latest.getColumn(0).?.string);

    // A late subscriber sees the end of the stream immediately.
    const late = try hub.subscribe(4);
    defer hub.unsubscribe(late);
    var buffer: [1]Frame = undefined;
    try std.testing.expectError(error.Closed, late.receive(&buffer));
}

test "a full subscription drops and counts frames" {
    const gpa = std.testing.allocator;
    const hub: *Hub = try .create(gpa, std.testing.io, 64);
    defer hub.destroy();
    const subscription = try hub.subscribe(2);
    defer hub.unsubscribe(subscription);

    try hub.start();
    for (0..5) |_| {
        var frame = try testFrame(gpa, "x");
        defer frame.deinit(gpa);
        hub.push(&frame);
    }
    hub.stopAndJoin();

    try std.testing.expectEqual(@as(u64, 3), subscription.droppedCount());
}

test "closing a subscription wakes its waiting thread" {
    const gpa = std.testing.allocator;
    const hub: *Hub = try .create(gpa, std.testing.io, 64);
    defer hub.destroy();
    const subscription = try hub.subscribe(4);
    defer hub.unsubscribe(subscription);

    const waiter = try std.Thread.spawn(.{}, expectClosed, .{subscription});
    subscription.close();
    waiter.join();
}

fn expectClosed(subscription: *Subscription) !void {
    var buffer: [1]Frame = undefined;
    try std.testing.expectError(error.Closed, subscription.receive(&buffer));
}

test "compact rows share a snapshot across subscriptions without retaining the sampler slot" {
    const t = std.testing;
    const a = t.allocator;
    const h = try Hub.create(a, t.io, 4);
    defer h.destroy();
    const first = try h.subscribe(1);
    defer h.unsubscribe(first);
    const second = try h.subscribe(1);
    defer h.unsubscribe(second);
    try h.start();
    {
        var q = try @import("FrameBuffer.zig").initRows(a, 2, 8192, 1 << 30, 1, 24);
        defer q.deinit();
        try t.expect(try q.capture(.{ .values = &.{.{ .int = 31 }} }, 1, 0, .abort));
        var f: Frame = undefined;
        try t.expect(q.pop(&f));
        defer f.deinit(a);
        h.push(&f);
    }
    h.stopAndJoin();
    var one: [1]Frame = undefined;
    var two: [1]Frame = undefined;
    try t.expectEqual(1, try first.receive(&one));
    defer one[0].deinit(a);
    try t.expectEqual(1, try second.receive(&two));
    defer two[0].deinit(a);
    try t.expectEqual(31, one[0].getColumn(0).?.int);
    try t.expect(one[0].storage == two[0].storage);
    try t.expect(one[0].storage == h.latest_frame.storage);
}
