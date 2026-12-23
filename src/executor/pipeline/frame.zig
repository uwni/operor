const std = @import("std");
const protocol = @import("protocol");
const Row = @import("Row.zig");
const Allocator = std.mem.Allocator;
pub const Value = @import("../../recipe/compiled.zig").Value;

/// The sampler writes into a slot with refs=0. Such a row cannot escape
/// the consumer's next pop. Sinks retain independent, immutable snapshots.
pub const Storage = struct {
    refs: std.atomic.Value(usize),
    size: u32,
    count: u32,

    pub const alignment = std.mem.Alignment.of(Storage);
    pub const Bytes = []align(@alignOf(Storage)) u8;
    pub const max_size = std.math.maxInt(u32) - @sizeOf(Storage);
    pub fn stride(payload: usize) usize {
        return std.mem.alignForward(usize, @sizeOf(Storage) + payload, @alignOf(Storage));
    }
    fn bytes(self: *Storage) Bytes {
        const ptr: [*]align(@alignOf(Storage)) u8 = @ptrCast(self);
        return ptr[0 .. @sizeOf(Storage) + @as(usize, self.size)];
    }
    fn data(self: *Storage) []u8 {
        return self.bytes()[@sizeOf(Storage)..];
    }
    fn alloc(a: Allocator, size: usize, count: usize) !*Storage {
        if (size > max_size) return error.FrameTooLarge;
        const buf = try a.alignedAlloc(u8, alignment, @sizeOf(Storage) + size);
        const s: *Storage = @ptrCast(buf.ptr);
        s.* = .{ .refs = .init(1), .size = @intCast(size), .count = @intCast(count) };
        return s;
    }
    pub fn writeSlot(buf: Bytes, source: Row.Source) ?*Storage {
        if (buf.len < @sizeOf(Storage)) return null;
        const len = Row.encode(buf[@sizeOf(Storage)..], source) orelse return null;
        const s: *Storage = @ptrCast(buf.ptr);
        s.* = .{ .refs = .init(0), .size = @intCast(len), .count = @intCast(source.len()) };
        return s;
    }
    pub fn create(a: Allocator, source: Row.Source, size: usize) !*Storage {
        const s = try alloc(a, size, source.len());
        const written = Row.encode(s.data(), source).?;
        std.debug.assert(written == size);
        return s;
    }
};

pub const Frame = struct {
    time_us: i64 = 0,
    seq: u64 = 0,
    storage: ?*Storage = null,

    pub fn fromValues(a: Allocator, values: []const ?Value) !Frame {
        const src: Row.Source = .{ .values = values };
        return .{ .storage = try Storage.create(a, src, src.size()) };
    }
    pub fn ownedBytes(self: *const Frame) usize {
        const s = self.storage orelse return 0;
        return s.bytes().len;
    }
    pub fn borrowed(self: *const Frame) bool {
        const s = self.storage orelse return false;
        return s.refs.load(.monotonic) == 0;
    }
    pub fn deinit(self: *Frame, a: Allocator) void {
        if (self.storage) |s| {
            if (!self.borrowed() and s.refs.fetchSub(1, .acq_rel) == 1) a.free(s.bytes());
        }
        self.* = .{};
    }
    /// For API results with an independent allocator and lifetime.
    pub fn clone(self: *const Frame, a: Allocator) !Frame {
        const src = self.storage orelse return self.*;
        const dest = try Storage.alloc(a, src.size, src.count);
        @memcpy(dest.data(), src.data());
        return .{ .seq = self.seq, .time_us = self.time_us, .storage = dest };
    }
    /// Within a run all sinks use the same allocator. Never share a slot
    /// with subscribers: a stalled reader must not pin the acquisition ring.
    pub fn retain(self: *const Frame, a: Allocator) !Frame {
        const s = self.storage orelse return self.*;
        if (self.borrowed()) return self.clone(a);
        _ = s.refs.fetchAdd(1, .monotonic);
        return self.*;
    }
    pub fn columns(self: *const Frame) usize {
        return if (self.storage) |s| s.count else 0;
    }
    pub fn fieldCount(self: *const Frame) usize {
        var count: usize = 0;
        for (0..self.columns()) |i| if (self.getColumn(i) != null) {
            count += 1;
        };
        return count;
    }
    pub fn getColumn(self: *const Frame, column: usize) ?Row.Cell {
        const s = self.storage orelse return null;
        return (Row{ .bytes = s.data(), .count = s.count }).get(column);
    }
    pub fn text(scratch: *std.Io.Writer.Allocating, value: Row.Cell) ![]const u8 {
        scratch.clearRetainingCapacity();
        value.format(&scratch.writer) catch return error.OutOfMemory;
        return scratch.written();
    }
    pub fn toApi(self: *const Frame, a: Allocator, names: []const []const u8) !protocol.api.Frame {
        var fields: std.ArrayList(protocol.api.Frame.Field) = try .initCapacity(a, names.len);
        for (names, 0..) |name, i| {
            const value = self.getColumn(i) orelse continue;
            fields.appendAssumeCapacity(.{ .name = name, .value = try a.print("{f}", .{value}) });
        }
        return .{ .fields = fields.items };
    }
};
test "frame looks up typed values by column index and formats for API" {
    const gpa = std.testing.allocator;
    var frame = try Frame.fromValues(gpa, &.{ .{ .float = 1.25 }, .{ .string = .borrow("ok") }, null });
    frame.time_us = 1_700_000_000_000_000;
    defer frame.deinit(gpa);

    try std.testing.expectEqual(@as(usize, 2), frame.fieldCount());
    try std.testing.expectEqual(@as(f64, 1.25), frame.getColumn(0).?.float);
    try std.testing.expectEqualStrings("ok", frame.getColumn(1).?.string);
    try std.testing.expect(frame.getColumn(2) == null);
    try std.testing.expect(frame.getColumn(3) == null);

    var copy = try frame.clone(gpa);
    defer copy.deinit(gpa);
    try std.testing.expectEqual(frame.time_us, copy.time_us);
    try std.testing.expectEqualStrings("ok", copy.getColumn(1).?.string);

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const api_frame = try frame.toApi(arena.allocator(), &.{ "v", "status", "missing" });
    try std.testing.expectEqual(@as(usize, 2), api_frame.fields.len);
    try std.testing.expectEqualStrings("1.25", api_frame.fields[0].value);
    try std.testing.expectEqualStrings("ok", api_frame.fields[1].value);
}

test "compact rows preserve mixed and uniform list types and detach from source data" {
    const t = std.testing;
    const big = 9_007_199_254_740_993;
    var label = [_]u8{ 'a', 0, 'b' };
    const mixed = [_]Value{ .{ .int = big }, .{ .float = 1.25 }, .{ .bool = false }, .{ .string = .borrow(&label) } };
    const integers = [_]Value{ .{ .int = big }, .{ .int = std.math.minInt(i64) } };
    const floats = [_]Value{ .{ .float = -0.0 }, .{ .float = std.math.inf(f64) } };
    const values = [_]?Value{ .{ .list = .borrow(&mixed) }, .{ .string = .borrow("") }, null, .{ .list = .borrow(&integers) }, .{ .list = .borrow(&floats) }, .{ .list = .borrow(&.{}) } };
    var frame = try Frame.fromValues(t.allocator, &values);
    defer frame.deinit(t.allocator);
    var clone = try frame.clone(t.allocator);
    defer clone.deinit(t.allocator);
    var actual: std.Io.Writer.Allocating = .init(t.allocator);
    defer actual.deinit();
    var expected: std.Io.Writer.Allocating = .init(t.allocator);
    defer expected.deinit();
    for (values, 0..) |maybe, i| {
        const original = maybe orelse {
            try t.expect(clone.getColumn(i) == null);
            continue;
        };
        expected.clearRetainingCapacity();
        try original.format(&expected.writer);
        try t.expectEqualStrings(expected.written(), try Frame.text(&actual, clone.getColumn(i).?));
    }
    label[0] = 'x';
    try t.expectEqualStrings("a\x00b", frame.getColumn(0).?.list.get(3).?.string);
    try t.expectEqual(big, frame.getColumn(3).?.list.get(0).?.int);
    try t.expect(std.math.signbit(frame.getColumn(4).?.list.get(0).?.float));
    try t.expect(frame.getColumn(5).?.list.get(0) == null);
}
