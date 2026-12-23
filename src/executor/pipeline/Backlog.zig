//! Consumer-owned FIFO of immutable snapshots. Store descriptors in pages
//! so retrying a batch visits sequential memory. A page is charged once,
//! and released as soon as its last live frame has been consumed.
const Backlog = @This();
const std = @import("std");
const Buffer = @import("FrameBuffer.zig");
const Frame = @import("frame.zig").Frame;

const Page = struct {
    frames: [32]Frame = undefined,
    begin: usize = 0,
    end: usize = 0,
    next: ?*Page = null,
};

head: ?*Page = null,
tail: ?*Page = null,
count: usize = 0,
charged: usize = 0,
buffer: *Buffer,
policy: Buffer.Policy,
dropped: u64 = 0,
onDrop: ?*const fn (*anyopaque, Buffer.Gap) void = null,
context: ?*anyopaque = null,

pub const Iterator = struct {
    page: ?*Page,
    pub fn next(self: *Iterator) ?[]const Frame {
        const p = self.page orelse return null;
        self.page = p.next;
        return p.frames[p.begin..p.end];
    }
};
pub fn iterator(self: *const Backlog) Iterator {
    return .{ .page = self.head };
}
pub fn front(self: *const Backlog) ?*const Frame {
    const p = self.head orelse return null;
    return &p.frames[p.begin];
}

fn lost(self: *Backlog, frame: *const Frame) void {
    self.dropped += 1;
    if (self.onDrop) |notify| notify(self.context.?, .{ .first = frame.seq, .last = frame.seq, .start_us = frame.time_us, .end_us = frame.time_us });
}
pub fn add(self: *Backlog, frame: *const Frame) !void {
    while (true) {
        // With room for just one page, a retry must be able to reuse the
        // vacated prefix instead of evicting the entire page.
        if (self.head) |page| {
            if (page == self.tail and page.end == page.frames.len and page.begin != 0) {
                const live = page.end - page.begin;
                std.mem.copyForwards(Frame, page.frames[0..live], page.frames[page.begin..page.end]);
                page.begin = 0;
                page.end = live;
            }
        }
        const new_page = self.tail == null or self.tail.?.end == self.tail.?.frames.len;
        const n = frame.ownedBytes() + if (new_page) @sizeOf(Page) else @as(usize, 0);
        if (self.buffer.reserve(n)) {
            errdefer self.buffer.release(n);
            var snapshot = try frame.retain(self.buffer.a);
            errdefer snapshot.deinit(self.buffer.a);
            if (new_page) {
                const page = try self.buffer.a.create(Page);
                page.* = .{};
                if (self.tail) |tail| tail.next = page else self.head = page;
                self.tail = page;
            }
            const tail = self.tail.?;
            tail.frames[tail.end] = snapshot;
            tail.end += 1;
            self.charged += n;
            self.count += 1;
            return;
        }
        if (self.policy == .abort) return error.BufferOverflow;
        if (self.policy == .drop_newest or self.head == null or !self.buffer.canReplace(self.charged, frame.ownedBytes() + @sizeOf(Page))) return self.lost(frame);
        self.lost(self.front().?);
        self.pop();
    }
}
pub fn pop(self: *Backlog) void {
    const page = self.head.?;
    const frame = &page.frames[page.begin];
    self.charged -= frame.ownedBytes();
    self.buffer.release(frame.ownedBytes());
    frame.deinit(self.buffer.a);
    self.count -= 1;
    page.begin += 1;
    if (page.begin == page.end) {
        self.head = page.next;
        if (self.head == null) self.tail = null;
        self.buffer.a.destroy(page);
        self.charged -= @sizeOf(Page);
        self.buffer.release(@sizeOf(Page));
    }
}
pub fn clear(self: *Backlog) void {
    while (self.head != null) self.pop();
}

test "compact rows are retained in order across pages and released on clear" {
    const t = std.testing;
    var q = try Buffer.initRows(t.allocator, 4, 1 << 20, 1 << 30, 1, 9);
    defer q.deinit();
    const initial = q.local.used.load(.monotonic);
    var batch: Backlog = .{ .buffer = &q, .policy = .drop_oldest };
    defer batch.clear();
    for (1..82) |i| {
        try t.expect(try q.capture(.{ .values = &.{.{ .int = @intCast(i) }} }, i, 0, .abort));
        var f: Frame = undefined;
        try t.expect(q.pop(&f));
        defer f.deinit(t.allocator);
        try batch.add(&f);
    }
    for (0..19) |_| batch.pop();
    var iter = batch.iterator();
    var expected: i64 = 20;
    while (iter.next()) |page| {
        for (page) |*f| {
            try t.expectEqual(expected, f.getColumn(0).?.int);
            expected += 1;
        }
    }
    try t.expectEqual(82, expected);
    batch.clear();
    try t.expectEqual(initial, q.local.used.load(.monotonic));
}

test "compact rows at one-page limit replace only the oldest descriptor" {
    const t = std.testing;
    var q = try Buffer.init(t.allocator, 4, 1 << 20, 1 << 30);
    defer q.deinit();
    var f = try Frame.fromValues(t.allocator, &.{.{ .bool = true }});
    defer f.deinit(t.allocator);
    q.limit = q.local.used.load(.monotonic) + @sizeOf(Page) + 32 * f.ownedBytes();
    var batch: Backlog = .{ .buffer = &q, .policy = .drop_oldest };
    defer batch.clear();
    for (1..51) |i| {
        f.seq = i;
        try batch.add(&f);
    }
    try t.expectEqual(32, batch.count);
    try t.expectEqual(18, batch.dropped);
    try t.expectEqual(19, batch.front().?.seq);
}

test "compact rows keep the backlog when a new row cannot fit even after clearing" {
    const t = std.testing;
    var q = try Buffer.init(t.allocator, 4, 4096, 1 << 30);
    defer q.deinit();
    var batch: Backlog = .{ .buffer = &q, .policy = .drop_oldest };
    defer batch.clear();
    var small = try Frame.fromValues(t.allocator, &.{.{ .int = 1 }});
    defer small.deinit(t.allocator);
    try batch.add(&small);
    try batch.add(&small);
    q.limit = q.local.used.load(.monotonic);
    const payload: [128]u8 = @splat('x');
    var large = try Frame.fromValues(t.allocator, &.{.{ .string = .borrow(&payload) }});
    defer large.deinit(t.allocator);
    try batch.add(&large);
    try t.expectEqual(2, batch.count);
    try t.expectEqual(1, batch.dropped);
    batch.clear();
    try t.expectEqual(0, batch.charged);
}
