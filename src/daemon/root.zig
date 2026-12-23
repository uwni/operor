//! operord: the daemon that runs recipes for `operor` and the web UI, so
//! that runs survive client crashes (docs/daemon.md).
const std = @import("std");

pub const LocalRun = @import("LocalRun.zig");
pub const Server = @import("Server.zig");
pub const RuntimeDir = @import("RuntimeDir.zig");
pub const LogFile = @import("LogFile.zig");
pub const activation = @import("activation.zig");
pub const peer_user = @import("peer_user.zig");

test {
    std.testing.refAllDecls(@This());
    _ = @import("Activity.zig");
    _ = @import("adapter_info.zig");
    _ = @import("Connection.zig");
    _ = @import("Connection/runs.zig");
    _ = @import("connection_test.zig");
    _ = @import("EventLog.zig");
    _ = @import("peer_user.zig");
    _ = @import("Runs.zig");
    _ = @import("Runs/packaging.zig");
    _ = @import("Runs/csv_read.zig");
    _ = @import("run_data_test.zig");
    _ = @import("run_files_test.zig");
    _ = @import("session_test.zig");
    _ = @import("stored.zig");
    _ = @import("stored_test.zig");
}
