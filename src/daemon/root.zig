//! operord: the daemon that runs recipes for `operor` and the web UI, so
//! that runs survive client crashes (docs/daemon.md).
const std = @import("std");

pub const Server = @import("Server.zig");
pub const RuntimeDir = @import("RuntimeDir.zig");
pub const LogFile = @import("LogFile.zig");
pub const activation = @import("activation.zig");

test {
    std.testing.refAllDecls(@This());
    _ = @import("Activity.zig");
    _ = @import("adapter_info.zig");
    _ = @import("Connection.zig");
    _ = @import("connection_test.zig");
    _ = @import("EventLog.zig");
    _ = @import("Runs.zig");
    _ = @import("run_files_test.zig");
    _ = @import("session_test.zig");
    _ = @import("stored.zig");
    _ = @import("stored_test.zig");
}
