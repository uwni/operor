//! A read-only view of one measurement or list. The fixed part has eight
//! bytes per datum followed by one tag per datum. Strings and lists refer
//! to the trailing bytes by offset. No address in the encoding needs fixing
//! up when a row is copied. Types come from the sample, not initial values.
const Row = @This();
const std = @import("std");
const Value = @import("../../recipe/compiled.zig").Value;
const Context = @import("../Context.zig");
const Binding = @import("../../expr.zig").VariableBinding;

bytes: []const u8,
count: usize,
uniform: ?Tag = null,

pub const Source = union(enum) {
    context: struct { ctx: *const Context, bindings: []const Binding },
    values: []const ?Value,
    list: []const Value,

    pub fn record(ctx: *const Context, bindings: []const Binding) Source {
        return .{ .context = .{ .ctx = ctx, .bindings = bindings } };
    }
    pub fn len(self: Source) usize {
        return switch (self) {
            .context => |s| s.bindings.len,
            .values => |v| v.len,
            .list => |v| v.len,
        };
    }
    fn value(self: Source, i: usize) ?Value {
        return switch (self) {
            .context => |s| s.ctx.resolveBinding(s.bindings[i]),
            .values => |v| v[i],
            .list => |v| v[i],
        };
    }
    /// Only needed at setup and when the normal slot is too small.
    pub fn size(self: Source) usize {
        var total = fixedBytes(self.len());
        for (0..self.len()) |i| {
            const v = self.value(i) orelse continue;
            total +|= switch (v) {
                .string => |s| s.items().len,
                .list => |l| if (numericList(l.items(), null) != null) l.len() *| 8 else (Source{ .list = l.items() }).size(),
                else => 0,
            };
        }
        return total;
    }
};

/// Initial values can be empty even when the adapter specifies a fixed
/// response length. This hint never constrains a later measurement.
pub fn initialSize(ctx: *const Context, bindings: []const Binding, capacities: []const usize) usize {
    var size = Source.record(ctx, bindings).size();
    for (bindings) |binding| switch (binding) {
        .slot => |i| if (i < capacities.len and capacities[i] > 0) {
            const value = ctx.getSlot(i);
            if (value == .list) size +|= fixedBytes(capacities[i] -| value.list.len());
        },
        .builtin => {},
    };
    return size;
}

pub fn fixedBytes(n: usize) usize {
    return n *| 9;
}

const Tag = enum(u8) { missing, int, float, boolean, string, list, floats, integers };
const Range = packed struct(u64) { offset: u32, len: u32 };

/// A view is valid until the frame is released. List elements are decoded
/// on demand, including heterogeneous lists and integers beyond 2^53.
pub const Cell = union(enum) {
    int: i64,
    float: f64,
    bool: bool,
    string: []const u8,
    list: Row,

    pub fn format(self: Cell, w: *std.Io.Writer) std.Io.Writer.Error!void {
        const v: Value = switch (self) {
            .int => |n| .{ .int = n },
            .float => |n| .{ .float = n },
            .bool => |b| .{ .bool = b },
            .string => |s| .{ .string = .borrow(s) },
            .list => |list| {
                for (0..list.count) |i| {
                    if (i > 0) try w.writeAll(", ");
                    try list.get(i).?.format(w);
                }
                return;
            },
        };
        try v.format(w);
    }
};

pub fn get(self: Row, i: usize) ?Cell {
    if (i >= self.count) return null;
    const tag: Tag = self.uniform orelse @fromBackingInt(@intCast(self.bytes[self.count * 8 + i]));
    const bits = std.mem.readInt(u64, self.bytes[i * 8 ..][0..8], .little);
    const r: Range = @bitCast(bits);
    return switch (tag) {
        .missing => null,
        .int => .{ .int = @bitCast(bits) },
        .float => .{ .float = @bitCast(bits) },
        .boolean => .{ .bool = bits != 0 },
        .string => .{ .string = self.bytes[r.offset..][0..r.len] },
        .list, .floats, .integers => .{ .list = .{ .bytes = self.bytes[r.offset..], .count = r.len, .uniform = switch (tag) {
            .floats => .float,
            .integers => .int,
            else => null,
        } } },
    };
}

/// Spectra normally have one type for the entire trace. Check while
/// copying, falling back to tagged cells on the first unlike element.
fn numericList(items: []const Value, dst: ?[]u8) ?Tag {
    if (items.len == 0) return null;
    if (dst) |out| if (items.len > out.len / 8) return null;
    switch (items[0]) {
        inline .int, .float => |_, kind| {
            for (items, 0..) |*item, i| {
                if (item.* != kind) return null;
                if (dst) |out| std.mem.writeInt(u64, out[i * 8 ..][0..8], @bitCast(@field(item.*, @tagName(kind))), .little);
            }
            return if (kind == .float) .floats else .integers;
        },
        else => return null,
    }
}

pub fn encode(dst: []u8, source: Source) ?usize {
    const n = source.len();
    var end = fixedBytes(n);
    if (end > dst.len) return null;
    for (0..n) |i| {
        var tag: Tag = .missing;
        const bits: u64 = if (source.value(i)) |v| switch (v) {
            .int => |x| blk: {
                tag = .int;
                break :blk @bitCast(x);
            },
            .float => |x| blk: {
                tag = .float;
                break :blk @bitCast(x);
            },
            .bool => |x| blk: {
                tag = .boolean;
                break :blk @intFromBool(x);
            },
            .string => |s| blk: {
                tag = .string;
                const bytes = s.items();
                if (bytes.len > dst.len - end) return null;
                const r: Range = .{ .offset = @intCast(end), .len = @intCast(bytes.len) };
                @memcpy(dst[end..][0..bytes.len], bytes);
                end += bytes.len;
                break :blk @bitCast(r);
            },
            .list => |l| blk: {
                tag = numericList(l.items(), dst[end..]) orelse .list;
                const written = if (tag == .list) encode(dst[end..], .{ .list = l.items() }) orelse return null else l.len() * 8;
                const r: Range = .{ .offset = @intCast(end), .len = @intCast(l.len()) };
                end += written;
                break :blk @bitCast(r);
            },
        } else 0;
        dst[8 * n + i] = @backingInt(tag);
        std.mem.writeInt(u64, dst[i * 8 ..][0..8], bits, .little);
    }
    return end;
}
