const std = @import("std");
const protocol = @import("protocol");
const ring_buffer = @import("ring_buffer.zig");

/// Structured task-level frame persisted by sinks and suitable for analysis.
/// Values are indexed by pipeline column position assigned during precompile.
/// Owns `values` when non-empty; keep a single logical owner.
pub const Frame = struct {
    values: []?[]u8 = &.{},

    pub fn deinit(self: *Frame, allocator: std.mem.Allocator) void {
        for (self.values) |v| {
            if (v) |owned| allocator.free(owned);
        }
        if (self.values.len > 0) allocator.free(self.values);
    }

    /// Returns a copy that owns its values.
    pub fn clone(self: *const Frame, allocator: std.mem.Allocator) !Frame {
        if (self.values.len == 0) return .{};
        const values = try allocator.alloc(?[]u8, self.values.len);
        var cloned: usize = 0;
        errdefer {
            for (values[0..cloned]) |value| if (value) |owned| allocator.free(owned);
            allocator.free(values);
        }
        for (self.values, values) |src, *dst| {
            dst.* = if (src) |bytes| try allocator.dupe(u8, bytes) else null;
            cloned += 1;
        }
        return .{ .values = values };
    }

    pub fn fieldCount(self: *const Frame) usize {
        var count: usize = 0;
        for (self.values) |v| {
            if (v != null) count += 1;
        }
        return count;
    }

    pub fn getColumn(self: *const Frame, column: usize) ?[]const u8 {
        if (column >= self.values.len) return null;
        return self.values[column];
    }

    /// The frame as operord's clients and the `api_port` server get it: the
    /// values of `columns`, by name and in their order, without the columns
    /// the frame has none for. The list is allocated in `allocator`; the
    /// names and values are not copied.
    pub fn toApi(self: *const Frame, allocator: std.mem.Allocator, columns: []const []const u8) !protocol.api.Frame {
        var fields: std.ArrayList(protocol.api.Frame.Field) = try .initCapacity(allocator, columns.len);
        for (columns, 0..) |name, column| {
            const value = self.getColumn(column) orelse continue;
            fields.appendAssumeCapacity(.{ .name = name, .value = value });
        }
        return .{ .fields = fields.items };
    }
};

pub const FrameQueue = ring_buffer.SpscRingBuffer(Frame);

test "frame looks up values by column index" {
    const values = try std.testing.allocator.alloc(?[]u8, 2);
    values[0] = try std.testing.allocator.dupe(u8, "1.23");
    values[1] = try std.testing.allocator.dupe(u8, "0.45");

    var frame: Frame = .{
        .values = values,
    };
    defer frame.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 2), frame.fieldCount());
    try std.testing.expectEqualStrings("1.23", frame.getColumn(0).?);
    try std.testing.expectEqualStrings("0.45", frame.getColumn(1).?);
    try std.testing.expect(frame.getColumn(2) == null);
}
