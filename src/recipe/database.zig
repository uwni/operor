//! Names used by the SQLite measurement schema.
const std = @import("std");

pub fn isFixedColumn(name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "seq") or std.ascii.eqlIgnoreCase(name, "recorded_at");
}
