//! What operord and its clients exchange: JSON-RPC 2.0 over a Unix domain
//! socket, one message per line (docs/daemon.md, section 5). It does not
//! depend on the execution engine. The web UI gets these types as TypeScript
//! (src/web/protocol_ts.zig).
const std = @import("std");

pub const api = @import("api.zig");
pub const rpc = @import("rpc.zig");
pub const event = @import("event.zig");
pub const diagnostic = @import("diagnostic.zig");
pub const paths = @import("paths.zig");
pub const value = @import("value.zig");
pub const Utc = @import("Utc.zig");
pub const Client = @import("Client.zig");

test {
    std.testing.refAllDecls(@This());
}
