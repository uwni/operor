//! Deep copies of protocol values, such as events and run descriptions: a
//! copy owns every slice it references.
const std = @import("std");

const Allocator = std.mem.Allocator;

/// Returns a copy of `value` that owns every slice it references. Free it
/// with `free`, or allocate it in an arena.
pub fn clone(comptime T: type, allocator: Allocator, value: T) Allocator.Error!T {
    var copy: T = undefined;
    try cloneInto(T, allocator, &copy, value);
    return copy;
}

/// Frees a copy returned by `clone`.
pub fn free(comptime T: type, allocator: Allocator, value: T) void {
    switch (@typeInfo(T)) {
        .void, .bool, .int, .float, .@"enum" => {},
        .optional => |info| if (value) |child| free(info.child, allocator, child),
        .pointer => |info| {
            if (info.child != u8) {
                for (value) |item| free(info.child, allocator, item);
            }
            allocator.free(value);
        },
        .@"struct" => |info| inline for (info.field_names, info.field_types) |name, Field| {
            free(Field, allocator, @field(value, name));
        },
        .@"union" => switch (value) {
            inline else => |payload| free(@TypeOf(payload), allocator, payload),
        },
        else => @compileError("protocol values cannot hold " ++ @typeName(T)),
    }
}

fn cloneInto(comptime T: type, allocator: Allocator, dest: *T, value: T) Allocator.Error!void {
    switch (@typeInfo(T)) {
        .void, .bool, .int, .float, .@"enum" => dest.* = value,
        .optional => |info| {
            if (value) |child| {
                var copy: info.child = undefined;
                try cloneInto(info.child, allocator, &copy, child);
                dest.* = copy;
            } else {
                dest.* = null;
            }
        },
        .pointer => |info| {
            if (info.size != .slice) @compileError("protocol values cannot hold " ++ @typeName(T));
            if (info.child == u8) {
                dest.* = try allocator.dupe(u8, value);
                return;
            }
            const items = try allocator.alloc(info.child, value.len);
            var cloned: usize = 0;
            errdefer {
                for (items[0..cloned]) |item| free(info.child, allocator, item);
                allocator.free(items);
            }
            for (value, items) |item, *out| {
                try cloneInto(info.child, allocator, out, item);
                cloned += 1;
            }
            dest.* = items;
        },
        .@"struct" => |info| {
            // Fields that are not cloned yet still borrow from `value`.
            dest.* = value;
            var cloned: usize = 0;
            errdefer inline for (info.field_names, info.field_types, 0..) |name, Field, i| {
                if (i < cloned) free(Field, allocator, @field(dest.*, name));
            };
            inline for (info.field_names, info.field_types, 0..) |name, Field, i| {
                try cloneInto(Field, allocator, &@field(dest.*, name), @field(value, name));
                cloned = i + 1;
            }
        },
        .@"union" => switch (value) {
            inline else => |payload, tag| {
                var copy: @TypeOf(payload) = undefined;
                try cloneInto(@TypeOf(payload), allocator, &copy, payload);
                dest.* = @unionInit(T, @tagName(tag), copy);
            },
        },
        else => @compileError("protocol values cannot hold " ++ @typeName(T)),
    }
}
