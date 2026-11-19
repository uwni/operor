//! Talking to operord from the `operor` commands that use it.
const std = @import("std");
const operor = @import("operor");
const protocol = @import("protocol");
const args_mod = @import("args.zig");

const api = protocol.api;

/// Connects to operord and says hello. Problems are printed, followed by
/// `error.Diagnosed`.
pub fn connect(gpa: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map) !protocol.Client {
    const dir = try protocol.paths.runtimeDir(io, gpa, environ);
    defer gpa.free(dir);
    const socket_path = protocol.paths.socketPath(gpa, dir) catch |err| switch (err) {
        error.NameTooLong => return printError(io, "the socket path in '{s}' is too long; set {s} to a shorter directory", .{
            dir,
            protocol.paths.runtime_dir_env,
        }),
        else => |e| return e,
    };
    defer gpa.free(socket_path);

    var client = protocol.Client.connect(io, gpa, socket_path) catch |err| switch (err) {
        error.FileNotFound, error.ConnectionRefused => return printError(io, "{s} is not running (no socket at '{s}'). Start it with '{s}'.", .{
            args_mod.daemon_exe_name,
            socket_path,
            args_mod.daemon_exe_name,
        }),
        else => |e| return e,
    };
    errdefer client.deinit();

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const reply = try client.call(arena.allocator(), .hello, .{
        .protocol = api.version,
        .client = args_mod.exe_name ++ " " ++ args_mod.version,
    });
    switch (reply) {
        .result => {},
        .failure => |failure| return reportFailure(io, failure),
    }
    return client;
}

/// Prints the error operord reported, then returns `error.Diagnosed`. The
/// events of a `setup_failed` error are printed as `operor run` prints them.
pub fn reportFailure(io: std.Io, failure: protocol.rpc.Error(api.ErrorData)) error{Diagnosed} {
    const events = if (failure.data) |data| data.events else &.{};
    if (events.len == 0) return printError(io, "{s}", .{failure.message});

    var buffer: [1024]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    for (events) |ev| operor.TextRenderer.write(&stdout.interface, ev) catch break;
    stdout.interface.flush() catch {};
    return error.Diagnosed;
}

pub fn printError(io: std.Io, comptime format: []const u8, args: anytype) error{Diagnosed} {
    var buffer: [512]u8 = undefined;
    var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
    stderr.interface.print(operor.tty.error_prefix ++ format ++ "\n", args) catch {};
    stderr.interface.flush() catch {};
    return error.Diagnosed;
}
