//! What operord and its clients exchange: JSON-RPC 2.0 over a Unix domain
//! socket, one message per line (docs/daemon/protocol.md). It does not
//! depend on the execution engine. The web UI gets these types as TypeScript
//! (src/web/protocol_ts.zig).
const std = @import("std");

pub const api = @import("api.zig");
pub const Config = @import("Config.zig");
pub const outline = @import("outline.zig");
pub const rpc = @import("rpc.zig");
pub const event = @import("event.zig");
pub const diagnostic = @import("diagnostic.zig");
pub const paths = @import("paths.zig");
pub const value = @import("value.zig");
pub const Utc = @import("Utc.zig");
pub const Client = @import("Client.zig");

/// The number text shows for the index of a task or step. Indices count from
/// 0, in the protocol as in the recipe's lists; people count from 1, so step
/// 0 is "step 1" wherever operor or the page writes it (`ordinal` in
/// web/src/lib/format.ts).
pub fn ordinal(index: usize) usize {
    return index + 1;
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("config_test.zig");
}
