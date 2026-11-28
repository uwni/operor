//! POSIX dynamic library loader for VISA (`dlopen`/`dlsym` via `std.DynLib`).
const std = @import("std");

pub const Handle = std.DynLib;

pub fn open(path: ?[]const u8, default_names: []const []const u8) ?Handle {
    if (path) |p| {
        return std.DynLib.open(p) catch null;
    }
    for (default_names) |name| {
        return std.DynLib.open(name) catch continue;
    }
    return null;
}

pub fn lookup(handle: *Handle, comptime T: type, comptime name: [:0]const u8) ?T {
    return handle.lookup(T, name);
}
