//! operord: the daemon that runs recipes for `operor` and GUI clients, so
//! that runs survive client crashes (docs/daemon.md).
const std = @import("std");

pub const Server = @import("Server.zig");
pub const RuntimeDir = @import("RuntimeDir.zig");

test {
    std.testing.refAllDecls(@This());
    _ = @import("Connection.zig");
    _ = @import("EventLog.zig");
    _ = @import("Runs.zig");
}
