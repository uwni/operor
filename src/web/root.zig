//! The web UI's server side: the gateway that `operor web` runs between the
//! browser and operord (docs/daemon.md, section 8.3). The page itself is in
//! `web/` at the top of the repository.
const std = @import("std");

pub const Gateway = @import("Gateway.zig");
pub const websocket = @import("websocket.zig");

test {
    std.testing.refAllDecls(@This());
    _ = @import("gateway_test.zig");
}
