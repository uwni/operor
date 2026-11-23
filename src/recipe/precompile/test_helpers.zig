//! What the precompile tests share: an adapter for their recipes and a check
//! that a recipe fails analysis with the expected messages.
const std = @import("std");
const precompilePath = @import("root.zig").precompilePath;

/// An adapter whose `set_voltage` command takes a voltage and a list of
/// channels.
pub const vendor_psu_adapter =
    \\metadata: {}
    \\commands:
    \\  set_voltage:
    \\    write: "VOLT {voltage:float},(@{channels:list})"
    \\    args:
    \\      channels:
    \\        separator: ","
;

/// Expects precompiling `recipe_path` to fail analysis and to report each of
/// `expected_messages`.
pub fn expectPrecompileAnalysisFail(
    allocator: std.mem.Allocator,
    adapter_dir_path: []const u8,
    recipe_path: []const u8,
    expected_messages: []const []const u8,
) !void {
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir_path, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();

    _ = precompilePath(allocator, std.testing.io, recipe_path, dir, &out.writer) catch |err| {
        try std.testing.expectEqual(error.AnalysisFail, err);
        for (expected_messages) |message| {
            try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, message));
        }
        return;
    };

    return error.TestUnexpectedResult;
}
