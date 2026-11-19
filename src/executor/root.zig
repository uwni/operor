const std = @import("std");
const session = @import("session.zig");
const execute_mod = @import("execute.zig");
const parallel = @import("parallel.zig");
const pipeline = @import("pipeline/root.zig");
const scheduler = @import("scheduler.zig");
const step = @import("step.zig");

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
}
