//! A circular list of slots with one unpublished producer sentinel. Only
//! the producer can splice a prepared block after that sentinel. The
//! consumer reads links only after publication, before releasing the slot.
//! No live frame moves during growth and the sampler never waits for a lock.
const Buffer = @This();
const std = @import("std");
const Frame = @import("frame.zig").Frame;
const Storage = @import("frame.zig").Storage;
const Row = @import("Row.zig");

const Atomic = std.atomic.Value;
const Allocator = std.mem.Allocator;
const Budget = struct {
    used: Atomic(usize) = .init(0),
    fn reserve(self: *Budget, n: usize, limit: usize) bool {
        var old = self.used.load(.monotonic);
        while (n <= limit -| old) {
            old = self.used.cmpxchgWeak(old, old + n, .monotonic, .monotonic) orelse return true;
        }
        return false;
    }
    fn release(self: *Budget, n: usize) void {
        _ = self.used.fetchSub(n, .monotonic);
    }
};
var global: Budget = .{};
const Slot = struct {
    ready: Atomic(bool) = .init(false),
    next: *Slot,
    frame: Frame = undefined,
    row: ?[*]align(@alignOf(Storage)) u8 = null,
};
const Block = struct {
    slots: []Slot,
    rows: Storage.Bytes,
    previous: ?*Block = null,
};
pub const Policy = @import("protocol").Config.Overflow;
pub const Gap = struct {
    first: u64,
    last: u64,
    start_us: i64,
    end_us: i64,
    pub fn deinit(_: *@This(), _: Allocator) void {}
};
const GapQueue = @import("ring_buffer.zig").SpscRingBuffer(Gap);

a: Allocator,
stride: usize = 0,
/// One extra row lets the consumer release a slot before doing I/O.
/// Only the consumer swaps this pointer. Eviction never touches it.
scratch: ?[*]align(@alignOf(Storage)) u8 = null,
input: *Slot,
output: *Slot,
blocks: ?*Block = null,
spare: Atomic(?*Block) = .init(null),
taking: Atomic(bool) = .init(false),
local: Budget = .{},
limit: usize,
global_limit: usize,
used: Atomic(usize) = .init(0),
capacity: Atomic(usize),
peak: usize = 0,
lost: Atomic(u64) = .init(0),
gaps: GapQueue,
pending: ?Gap = null,

pub fn init(a: Allocator, size: usize, limit: usize, global_limit: usize) !Buffer {
    return initRows(a, size, limit, global_limit, 0, 0);
}

pub fn initRows(a: Allocator, size: usize, limit: usize, global_limit: usize, columns: usize, hint: usize) !Buffer {
    var self: Buffer = .{ .a = a, .limit = limit, .global_limit = global_limit, .capacity = .init(size), .input = undefined, .output = undefined, .gaps = try GapQueue.init(a, 256) };
    errdefer self.gaps.deinit();
    // Reserve at most two thirds of the budget for the two initial blocks. A large
    // initial list should not crowd out batching or prevent a run starting.
    const per_slot = (limit - limit / 3) / (2 * size + 2);
    const room = per_slot -| @sizeOf(Slot);
    const fixed = Row.fixedBytes(columns);
    if (columns != 0 and fixed <= Storage.max_size and Storage.stride(fixed) <= room) {
        self.stride = if (hint >= fixed and hint <= Storage.max_size and Storage.stride(hint) <= room) Storage.stride(hint) else Storage.stride(fixed);
    }
    const first = self.allocate(size + 1, true) catch |err| blk: {
        if (err != error.BufferBudgetExceeded or self.stride == 0) return err;
        self.stride = 0;
        break :blk try self.allocate(size + 1, true);
    };
    self.blocks = first;
    self.input = &first.slots[0];
    first.slots[size].next = self.input;
    self.output = self.input;
    self.grow();
    return self;
}
pub fn reserve(self: *Buffer, n: usize) bool {
    if (!self.local.reserve(n, self.limit)) return false;
    if (global.reserve(n, self.global_limit)) return true;
    self.local.release(n);
    return false;
}
/// A consumer can reclaim its own backlog, but not another sink's
/// snapshots or the slabs reserved for acquisition.
pub fn canReplace(self: *Buffer, credit: usize, cost: usize) bool {
    return cost <= self.limit -| (self.local.used.load(.monotonic) -| credit) and
        cost <= self.global_limit -| (global.used.load(.monotonic) -| credit);
}
pub fn release(self: *Buffer, n: usize) void {
    self.local.release(n);
    global.release(n);
}
fn allocate(self: *Buffer, size: usize, initial: bool) !*Block {
    const bytes = (size + @as(usize, @intFromBool(initial))) * self.stride;
    const cost = @sizeOf(Block) + size * @sizeOf(Slot) + bytes;
    if (!self.reserve(cost)) return error.BufferBudgetExceeded;
    errdefer self.release(cost);
    const block = try self.a.create(Block);
    errdefer self.a.destroy(block);
    const slots = try self.a.alloc(Slot, size);
    errdefer self.a.free(slots);
    const rows = try self.a.alignedAlloc(u8, Storage.alignment, bytes);
    // Commit pages on the setup or monitor thread. Leaving the slab lazy
    // puts first-write faults on the sampler, even after allocator warmup.
    const page_size = std.heap.pageSize();
    var offset: usize = 0;
    while (offset < rows.len) : (offset += page_size) rows[offset] = 0;
    if (rows.len != 0) rows[rows.len - 1] = 0;
    for (slots, 0..) |*slot, i| {
        slot.* = .{ .next = &slots[(i + 1) % size] };
        if (bytes != 0) slot.row = @alignCast(rows.ptr + i * self.stride);
    }
    if (initial and bytes != 0) self.scratch = @alignCast(rows.ptr + size * self.stride);
    block.* = .{ .slots = slots, .rows = rows };
    return block;
}
fn freeBlock(self: *Buffer, b: *Block) void {
    self.release(@sizeOf(Block) + b.slots.len * @sizeOf(Slot) + b.rows.len);
    self.a.free(b.rows);
    self.a.free(b.slots);
    self.a.destroy(b);
}
/// Called only by initialization and the monitor.
pub fn grow(self: *Buffer) void {
    if (self.spare.load(.acquire) != null) return;
    const current = self.capacity.load(.acquire);
    if (current >= 1 << 20) return;
    const next = self.allocate(current, false) catch return;
    self.spare.store(next, .release);
}
pub fn deinit(self: *Buffer) void {
    var frame: Frame = .{};
    while (self.pop(&frame)) frame.deinit(self.a);
    while (self.blocks) |b| {
        self.blocks = b.previous;
        self.freeBlock(b);
    }
    if (self.spare.load(.acquire)) |b| self.freeBlock(b);
    self.gaps.deinit();
}
pub fn usage(self: *const Buffer) usize {
    return self.used.load(.monotonic);
}
pub fn overflowCount(self: *const Buffer) u64 {
    return self.lost.load(.monotonic);
}
fn report(self: *Buffer, frame: *Frame) void {
    _ = self.lost.fetchAdd(1, .monotonic);
    defer frame.deinit(self.a);
    if (self.pending) |*g| {
        if (g.last + 1 == frame.seq) {
            g.last = frame.seq;
            g.end_us = frame.time_us;
            return;
        }
        self.gaps.push(g) catch {};
    }
    self.pending = .{ .first = frame.seq, .last = frame.seq, .start_us = frame.time_us, .end_us = frame.time_us };
}
/// The consumer can only free space. Once the producer has a free slot
/// or has evicted a frame, no recheck is needed before publication.
fn hasSpace(self: *Buffer) bool {
    const slot = self.input;
    if (!slot.next.ready.load(.acquire)) return true;
    const more = self.spare.swap(null, .acq_rel) orelse return false;
    more.previous = self.blocks;
    self.blocks = more;
    more.slots[more.slots.len - 1].next = slot.next;
    slot.next = &more.slots[0];
    _ = self.capacity.fetchAdd(more.slots.len, .release);
    return true;
}

fn drop(self: *Buffer, frame: *Frame, policy: Policy) bool {
    self.report(frame);
    return policy != .abort;
}

/// Encode directly in the unpublished sentinel. A row exceeding the slot
/// uses one bounded allocation, only after space and budget are secured.
pub fn capture(self: *Buffer, source: Row.Source, seq: u64, time_us: i64, policy: Policy) !bool {
    var frame: Frame = .{ .seq = seq, .time_us = time_us };
    const space = self.hasSpace();
    if (!space and policy != .drop_oldest) return self.drop(&frame, policy);

    const slot = self.input;
    if (slot.row) |ptr| frame.storage = Storage.writeSlot(ptr[0..self.stride], source);
    const cost = if (frame.storage == null and source.len() != 0) blk: {
        const size = source.size();
        if (size > Storage.max_size) return self.drop(&frame, policy);
        break :blk size + @sizeOf(Storage);
    } else 0;
    // The consumer may have freed a full ring while a long trace was encoded.
    if ((!space and slot.next.ready.load(.acquire)) or (cost != 0 and !self.reserve(cost))) {
        var old: Frame = undefined;
        if (policy != .drop_oldest or !self.take(&old, cost)) return self.drop(&frame, policy);
        self.report(&old);
    }
    if (cost != 0) {
        errdefer self.release(cost);
        frame.storage = try Storage.create(self.a, source, cost - @sizeOf(Storage));
    }
    slot.frame = frame;
    self.input = slot.next;
    self.peak = @max(self.peak, self.used.fetchAdd(1, .monotonic) + 1);
    slot.ready.store(true, .release);
    return true;
}

/// Result remains valid up to the consumer's next pop. Retain to outlive it.
pub fn pop(self: *Buffer, out: *Frame) bool {
    return self.take(out, null);
}
fn take(self: *Buffer, out: *Frame, replacement: ?usize) bool {
    if (self.taking.swap(true, .acquire)) return false;
    defer self.taking.store(false, .release);
    const slot = self.output;
    if (!slot.ready.load(.acquire)) return false;
    // A preallocated row frees no budget. Reserve the difference before
    // evicting, so an oversized replacement cannot lose both frames.
    const borrowed = slot.frame.borrowed();
    const credit = if (borrowed) 0 else slot.frame.ownedBytes();
    const cost = replacement orelse 0;
    if (cost > credit and !self.reserve(cost - credit)) return false;
    if (credit > cost) self.release(credit - cost);
    out.* = slot.frame;
    if (borrowed and replacement == null) std.mem.swap(@TypeOf(slot.row), &slot.row, &self.scratch);
    self.output = slot.next;
    _ = self.used.fetchSub(1, .monotonic);
    slot.ready.store(false, .release);
    return true;
}
test "buffer grows without reordering and reports trailing losses" {
    var q = try init(std.testing.allocator, 2, 4096, 1 << 30);
    defer q.deinit();
    for (1..7) |i| {
        try std.testing.expect(try q.capture(.{ .values = &.{} }, i, @intCast(i), .drop_newest));
    }
    try std.testing.expectEqual(2, q.overflowCount());
    try std.testing.expectEqual(5, q.pending.?.first);
    try std.testing.expectEqual(6, q.pending.?.last);
    var out: Frame = .{};
    for (1..5) |i| {
        try std.testing.expect(q.pop(&out));
        try std.testing.expectEqual(i, out.seq);
    }
    try std.testing.expect(!q.pop(&out));
}

test "drop oldest recycles slots across block boundaries, abort stops" {
    var q = try init(std.testing.allocator, 2, 4096, 1 << 30);
    defer q.deinit();
    for (1..17) |i| {
        try std.testing.expect(try q.capture(.{ .values = &.{} }, i, @intCast(i), .drop_oldest));
    }
    try std.testing.expectEqual(12, q.overflowCount());
    try std.testing.expect(!try q.capture(.{ .values = &.{} }, 17, 0, .abort));
    var out: Frame = .{};
    for (13..17) |i| {
        try std.testing.expect(q.pop(&out));
        try std.testing.expectEqual(i, out.seq);
    }
    try std.testing.expect(!q.pop(&out));
}

test "buffer grows within a shared limit while a stalled consumer takes no frames" {
    const t = std.testing;
    const budget = 32768;
    var q = try init(t.allocator, 8, budget, budget);
    defer q.deinit();
    var sibling = try init(t.allocator, 8, budget, budget);
    defer sibling.deinit();
    for (1..100001) |i| {
        if (i % 1024 == 0) q.grow();
        try t.expect(try q.capture(.{ .values = &.{} }, i, 0, .drop_newest));
    }
    try t.expectEqual(100000, q.usage() + q.overflowCount());
    try t.expect(q.overflowCount() > 0);
    try t.expect(q.local.used.load(.monotonic) + sibling.local.used.load(.monotonic) <= budget);
    try t.expect(!try q.capture(.{ .values = &.{} }, 100001, 0, .abort));
    try t.expectEqual(100001, q.pending.?.last);
}

test "compact rows wrap with zero sampler allocations and survive eviction" {
    const t = std.testing;
    var meter = std.testing.FailingAllocator.init(t.allocator, .{});
    const a = meter.allocator();
    const trace: [1024]RowValue = @splat(.{ .float = 1.25 });
    var values = [_]?RowValue{ .{ .int = 0 }, .{ .list = .borrow(&trace) }, .{ .string = .borrow("sample") } };
    const source: Row.Source = .{ .values = &values };
    var q = try initRows(a, 4, 1 << 20, 1 << 30, values.len, source.size());
    defer q.deinit();
    const before = meter.allocations;
    var frame: Frame = undefined;
    for (1..101) |seq| {
        values[0] = .{ .int = @intCast(seq) };
        try t.expect(try q.capture(source, seq, @intCast(seq), .abort));
        try t.expect(q.pop(&frame));
        defer frame.deinit(a);
        try t.expectEqual(seq, frame.seq);
        try t.expectEqual(@as(i64, @intCast(seq)), frame.getColumn(0).?.int);
        try t.expectEqual(1.25, frame.getColumn(1).?.list.get(1023).?.float);
    }
    try t.expect(try q.capture(source, 101, 101, .drop_oldest));
    try t.expect(q.pop(&frame));
    defer frame.deinit(a);
    for (102..200) |seq| {
        values[0] = .{ .int = @intCast(seq) };
        try t.expect(try q.capture(source, seq, @intCast(seq), .drop_oldest));
    }
    try t.expectEqual(100, frame.getColumn(0).?.int);
    try t.expectEqual(before, meter.allocations);
    try t.expectEqual(90, q.overflowCount());
}

const RowValue = @import("frame.zig").Value;

test "compact rows use bounded fallback when initial values grow" {
    const t = std.testing;
    const a = t.allocator;
    var q = try initRows(a, 4, 4096, 1 << 30, 1, 9);
    defer q.deinit();
    const initial = q.local.used.load(.monotonic);
    const label = "longer than the slot padding";
    try t.expect(try q.capture(.{ .values = &.{.{ .string = .borrow(label) }} }, 1, 2, .abort));
    try t.expect(q.local.used.load(.monotonic) > initial);
    const huge: [4096]u8 = @splat('x');
    try t.expect(try q.capture(.{ .values = &.{.{ .string = .borrow(&huge) }} }, 2, 3, .drop_oldest));
    try t.expectEqual(1, q.overflowCount());
    var f: Frame = undefined;
    try t.expect(q.pop(&f));
    defer f.deinit(a);
    try t.expectEqualStrings(label, f.getColumn(0).?.string);
    try t.expectEqual(initial, q.local.used.load(.monotonic));
    try t.expect(!f.borrowed());
    var kept = try f.retain(a);
    defer kept.deinit(a);
    try t.expect(kept.storage == f.storage);
}

test "compact rows remain coherent under concurrent wrap and drop oldest" {
    const State = struct {
        q: *Buffer,
        done: Atomic(bool) = .init(false),
        seen: u64 = 0,
        valid: bool = true,
        fn read(self: *@This()) void {
            var last: u64 = 0;
            var f: Frame = undefined;
            while (true) {
                if (self.q.pop(&f)) {
                    defer f.deinit(self.q.a);
                    if (f.seq <= last or f.getColumn(0).?.int != f.time_us or f.getColumn(1).?.int != -f.time_us) self.valid = false;
                    last = f.seq;
                    self.seen += 1;
                } else if (self.done.load(.acquire) and self.q.usage() == 0) break;
            }
        }
    };
    var q = try initRows(std.testing.allocator, 16, 1 << 20, 1 << 30, 2, 18);
    defer q.deinit();
    var state = State{ .q = &q };
    {
        const worker = try std.Thread.spawn(.{}, State.read, .{&state});
        defer worker.join();
        defer state.done.store(true, .release);
        for (1..20001) |i| {
            const n: i64 = @intCast(i);
            try std.testing.expect(try q.capture(.{ .values = &.{ .{ .int = n }, .{ .int = -n } } }, i, n, .drop_oldest));
        }
    }
    try std.testing.expect(state.valid);
    try std.testing.expectEqual(20000, state.seen + q.overflowCount());
}

test "compact rows reserve replacement bytes before evicting a valid sample" {
    const t = std.testing;
    var q = try initRows(t.allocator, 4, 4096, 1 << 30, 1, 9);
    defer q.deinit();
    const initial = q.local.used.load(.monotonic);
    const long: [96]u8 = @splat('x');
    const large: Row.Source = .{ .values = &.{.{ .string = .borrow(&long) }} };
    q.limit = initial + large.size() + @sizeOf(Storage) - 1;
    try t.expect(try q.capture(.{ .values = &.{.{ .int = 1 }} }, 1, 0, .drop_oldest));
    try t.expect(try q.capture(large, 2, 0, .drop_oldest));
    try t.expectEqual(1, q.overflowCount());
    var frame: Frame = undefined;
    try t.expect(q.pop(&frame));
    try t.expectEqual(1, frame.seq);
    frame.deinit(t.allocator);

    // An equally sized dynamic frame can reuse the previous reservation.
    q.limit += 1;
    try t.expect(try q.capture(large, 3, 0, .drop_oldest));
    try t.expect(try q.capture(large, 4, 0, .drop_oldest));
    try t.expectEqual(2, q.overflowCount());
    try t.expect(q.pop(&frame));
    defer frame.deinit(t.allocator);
    try t.expectEqual(4, frame.seq);
    try t.expectEqualStrings(&long, frame.getColumn(0).?.string);
    try t.expectEqual(initial, q.local.used.load(.monotonic));
}
