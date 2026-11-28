//! The web UI's server side: the gateway that `operor web` runs between the
//! browser and operord (docs/daemon/web-ui.md). The page itself is in
//! `web/` at the top of the repository.
const std = @import("std");

pub const api = @import("api.zig");
pub const Gateway = @import("Gateway.zig");

test {
    std.testing.refAllDecls(@This());
    _ = @import("gateway_test.zig");
    _ = @import("gateway_api_test.zig");
    _ = @import("run_archive_test.zig");
    _ = @import("Gateway/auth.zig");
    _ = @import("Gateway/bridge.zig");
    _ = @import("Gateway/files.zig");
    _ = @import("Gateway/run_archive.zig");
    _ = @import("Gateway/settings.zig");
    _ = @import("ts_emit.zig");
    _ = @import("websocket.zig");
    _ = @import("ZipWriter.zig");
}
