//! Single-owner definitions of the recipe-language rules shared between
//! precompile validation (`steps.zig`, `args.zig`, `cross_join.zig`) and
//! outline extraction (`outline.zig`).
const std = @import("std");

/// Whether a `parallel` step may contain another `parallel` step.
pub const allows_nested_parallel = false;

/// Parsed `instrument.command` target of a `call` step.
pub const CallTarget = struct {
    instrument: []const u8,
    command: []const u8,
};

/// Splits a `call` string at the first dot into instrument and command names;
/// returns null when there is no dot or either side is empty.
pub fn splitCall(call: []const u8) ?CallTarget {
    const dot_pos = std.mem.findScalar(u8, call, '.') orelse return null;
    const instrument = call[0..dot_pos];
    const command = call[dot_pos + 1 ..];
    if (instrument.len == 0 or command.len == 0) return null;
    return .{ .instrument = instrument, .command = command };
}

/// Formats `instrument` and `command` as a `call` step writes them (`instrument.command`).
pub fn formatCall(arena: std.mem.Allocator, instrument: []const u8, command: []const u8) std.mem.Allocator.Error![]const u8 {
    return arena.print("{s}.{s}", .{ instrument, command });
}

/// Variable name bound for field `field` of an object response assigned to `assign`.
pub fn objectFieldVariable(arena: std.mem.Allocator, assign: []const u8, field: []const u8) std.mem.Allocator.Error![]const u8 {
    return arena.print("{s}.{s}", .{ assign, field });
}

/// Formats a variable name as an expression reference (`${name}`).
pub fn formatVarRef(arena: std.mem.Allocator, name: []const u8) std.mem.Allocator.Error![]const u8 {
    return arena.print("${{{s}}}", .{name});
}

/// Whether an argument scalar string is parsed as an expression rather than a literal.
pub fn isArgExpression(text: []const u8) bool {
    return std.mem.indexOf(u8, text, "${") != null;
}
