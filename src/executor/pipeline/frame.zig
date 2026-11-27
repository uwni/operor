const std = @import("std");
const protocol = @import("protocol");
const recipe_compiled = @import("../../recipe/compiled.zig");
const ring_buffer = @import("ring_buffer.zig");

pub const Value = recipe_compiled.Value;

/// Structured task-level frame persisted by sinks and suitable for analysis.
/// Values are typed (`recipe.compiled.Value`) and indexed by pipeline column
/// position assigned during precompile. Owns `values` when non-empty; keep a
/// single logical owner.
pub const Frame = struct {
    /// UTC capture timestamp in microseconds since the Unix epoch.
    time_us: i64 = 0,
    values: []?Value = &.{},

    /// Releases every owned value and the backing slice.
    pub fn deinit(self: *Frame, allocator: std.mem.Allocator) void {
        for (self.values) |*v| {
            if (v.*) |*owned| owned.free(allocator);
        }
        if (self.values.len > 0) allocator.free(self.values);
        self.* = .{};
    }

    /// Returns a deep copy that owns its values.
    pub fn clone(self: *const Frame, allocator: std.mem.Allocator) !Frame {
        if (self.values.len == 0) return .{ .time_us = self.time_us };
        const values = try allocator.alloc(?Value, self.values.len);
        var cloned: usize = 0;
        errdefer {
            for (values[0..cloned]) |*value| {
                if (value.*) |*owned| owned.free(allocator);
            }
            allocator.free(values);
        }
        for (self.values, values) |src, *dst| {
            dst.* = if (src) |val| try val.dupe(allocator) else null;
            cloned += 1;
        }
        return .{ .time_us = self.time_us, .values = values };
    }

    pub fn fieldCount(self: *const Frame) usize {
        var count: usize = 0;
        for (self.values) |v| {
            if (v != null) count += 1;
        }
        return count;
    }

    pub fn getColumn(self: *const Frame, column: usize) ?Value {
        if (column >= self.values.len) return null;
        return self.values[column];
    }

    /// Formats `value` as text into `scratch`, resetting it first.
    pub fn text(scratch: *std.Io.Writer.Allocating, value: Value) ![]const u8 {
        scratch.clearRetainingCapacity();
        value.format(&scratch.writer) catch return error.OutOfMemory;
        return scratch.written();
    }

    /// The frame as operord's clients and the `api_port` server get it: the
    /// values of `columns`, formatted as text by name and in their order,
    /// without the columns the frame has none for. Allocated in `allocator`.
    pub fn toApi(self: *const Frame, allocator: std.mem.Allocator, columns: []const []const u8) !protocol.api.Frame {
        var fields: std.ArrayList(protocol.api.Frame.Field) = try .initCapacity(allocator, columns.len);
        for (columns, 0..) |name, column| {
            const value = self.getColumn(column) orelse continue;
            const formatted = try std.fmt.allocPrint(allocator, "{f}", .{value});
            fields.appendAssumeCapacity(.{ .name = name, .value = formatted });
        }
        return .{ .fields = fields.items };
    }
};

pub const FrameQueue = ring_buffer.SpscRingBuffer(Frame);

test "frame looks up typed values by column index and formats for API" {
    const gpa = std.testing.allocator;
    const values = try gpa.alloc(?Value, 3);
    values[0] = .{ .float = 1.25 };
    values[1] = try (Value{ .string = .borrow("ok") }).dupe(gpa);
    values[2] = null;

    var frame: Frame = .{ .time_us = 1_700_000_000_000_000, .values = values };
    defer frame.deinit(gpa);

    try std.testing.expectEqual(@as(usize, 2), frame.fieldCount());
    try std.testing.expectEqual(@as(f64, 1.25), frame.getColumn(0).?.float);
    try std.testing.expectEqualStrings("ok", frame.getColumn(1).?.string.items());
    try std.testing.expect(frame.getColumn(2) == null);
    try std.testing.expect(frame.getColumn(3) == null);

    var copy = try frame.clone(gpa);
    defer copy.deinit(gpa);
    try std.testing.expectEqual(frame.time_us, copy.time_us);
    try std.testing.expectEqualStrings("ok", copy.getColumn(1).?.string.items());

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const api_frame = try frame.toApi(arena.allocator(), &.{ "v", "status", "missing" });
    try std.testing.expectEqual(@as(usize, 2), api_frame.fields.len);
    try std.testing.expectEqualStrings("1.25", api_frame.fields[0].value);
    try std.testing.expectEqualStrings("ok", api_frame.fields[1].value);
}
