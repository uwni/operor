//! Stub module compiled in place of `src/store/postgres/` when built with
//! `-Dpg=false`. Imports no database driver.
const std = @import("std");
const protocol = @import("protocol");
const operor = @import("operor");

pub fn open(_: std.mem.Allocator, _: std.Io, _: protocol.Config.Database) error{PostgresDisabled}!operor.RunStore {
    return error.PostgresDisabled;
}
