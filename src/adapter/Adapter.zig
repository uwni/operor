const std = @import("std");
const schema = @import("schema.zig");
const instrument_types = @import("../instrument.zig");

/// Loaded adapter document with parsed command templates and metadata.
/// Owns arena-backed data and should have a single logical owner until `deinit`.
const Adapter = @This();

arena: std.heap.ArenaAllocator,
path: []const u8,
/// The document's text, as it was read.
source: []const u8,
meta: schema.AdapterMeta,
instrument: schema.InstrumentSpec,
/// In the order the adapter declares them.
commands: std.array_hash_map.String(Command),
/// Suffix appended to every write command (e.g. "\n", "\r\n"); empty for
/// none.
write_termination: instrument_types.Termination,
/// Resolved session options derived from adapter metadata, excluding write termination.
options: instrument_types.InstrumentOptions,

/// Parsed command entry from a adapter document.
pub const Command = schema.Command;

/// Releases all arena-owned memory associated with a parsed adapter.
pub fn deinit(self: *Adapter) void {
    self.arena.deinit();
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("parse.zig");
    _ = @import("template.zig");
}
