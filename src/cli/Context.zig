//! Shared context passed from CLI root dispatch to every subcommand:
//! allocator, I/O, process environment, and loaded `config.toml` settings.
const Context = @This();

const std = @import("std");
const protocol = @import("protocol");

allocator: std.mem.Allocator,
io: std.Io,
environ: *const std.process.Environ.Map,
settings: protocol.Config.Loaded,

pub fn config(self: *const Context) *const protocol.Config {
    return &self.settings.config;
}
