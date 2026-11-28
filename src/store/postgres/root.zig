//! Optional PostgreSQL storage backend (`-Dpg=true`).
//!
//! This module is the ONLY place in operor that imports `pg`. Everything else
//! interacts with it exclusively through `operor.RunStore` and
//! `operor.executor.pipeline.FrameSink`.
const std = @import("std");
const protocol = @import("protocol");
const operor = @import("operor");

pub const Database = @import("Database.zig");
pub const schema = @import("schema.zig");
pub const FrameSink = @import("FrameSink.zig");
pub const EventSink = @import("EventSink.zig");
pub const read = @import("read.zig");
pub const Store = @import("Store.zig");

/// Opens a lazy PostgreSQL `RunStore` from `[database]` settings.
pub fn open(allocator: std.mem.Allocator, io: std.Io, settings: protocol.Config.Database) !operor.RunStore {
    const store = try Store.create(allocator, io, settings);
    return store.asRunStore();
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("store_test.zig");
}
