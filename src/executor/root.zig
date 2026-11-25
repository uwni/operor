const std = @import("std");
const session = @import("session.zig");
const execute_mod = @import("execute.zig");

pub const event = @import("event.zig");
pub const Env = @import("Env.zig");
pub const InstrumentRegistry = @import("InstrumentRegistry.zig");
pub const InstrumentSession = @import("InstrumentSession.zig");
pub const Run = @import("Run.zig");
pub const TextRenderer = @import("TextRenderer.zig");

/// Options for `execute`.
pub const ExecOptions = session.ExecOptions;
/// What a `Run` executes and how.
pub const RunSpec = session.RunSpec;

/// Executes a recipe against its referenced instruments.
pub fn execute(allocator: std.mem.Allocator, opts: ExecOptions) !void {
    try execute_mod.execute(allocator, opts);
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("run_test.zig");
    _ = @import("cross_join_test.zig");
    _ = @import("data_file_test.zig");
}
