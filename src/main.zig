const std = @import("std");
const operor = @import("operor");
const cli = @import("cli/root.zig");

pub fn main(minimal: std.process.Init.Minimal) void {
    operor.process_init.run(minimal, run);
}

/// User-facing errors (bad commands, missing args, etc.) are printed by the
/// CLI layer before being returned; we catch them here to suppress the Zig
/// runtime error trace and exit with code 1 instead.
fn run(init: std.process.Init) void {
    cli.main(init) catch |err| switch (err) {
        error.Diagnosed => std.process.exit(1),
        // stdout went away, e.g. `operor ps | head -1`; nobody is left to tell.
        error.WriteFailed => std.process.exit(1),
        else => {
            std.debug.print("Unexpected error: {s}\n", .{@errorName(err)});
            std.process.exit(1);
        },
    };
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("cli/root.zig");
    _ = @import("reach_test.zig");
}
