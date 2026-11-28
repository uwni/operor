//! Talking to operord from the `operor` commands that use it
//! (docs/daemon/process.md, section 6.2). On Linux and macOS the service
//! manager starts operord when a client connects (`operor daemon install`).
//! Windows has no service manager for Unix sockets, so there `operor` starts
//! operord itself.
const std = @import("std");
const builtin = @import("builtin");
const operor = @import("operor");
const protocol = @import("protocol");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");

const api = protocol.api;
const paths = protocol.paths;
const daemon_name = args_mod.daemon_exe_name;

/// Whether `operor` starts operord itself when it is not running.
pub const starts_daemon = builtin.os.tag == .windows;

/// How long an operord that was just started, or the service manager that
/// was just told to listen for it, may take to accept connections.
const start_timeout_ms = 2000;

/// Where operord is, as this process sees it.
pub const Location = struct {
    runtime_dir: []u8,
    socket_path: []u8,

    /// Problems are printed, followed by `error.Diagnosed`.
    pub fn init(ctx: *const Context) !Location {
        const gpa = ctx.allocator;
        const io = ctx.io;
        const runtime_dir = paths.runtimeDir(io, gpa, ctx.environ, ctx.config()) catch |err| switch (err) {
            error.RelativePath => return printError(io, paths.relative_path_message, .{paths.runtime_dir_env}),
            else => |e| return e,
        };
        errdefer gpa.free(runtime_dir);
        const socket_path = paths.socketPath(gpa, runtime_dir) catch |err| switch (err) {
            error.NameTooLong => return printError(io, paths.socket_path_too_long_message, .{runtime_dir}),
            else => |e| return e,
        };
        return .{ .runtime_dir = runtime_dir, .socket_path = socket_path };
    }

    pub fn deinit(location: Location, gpa: std.mem.Allocator) void {
        gpa.free(location.runtime_dir);
        gpa.free(location.socket_path);
    }
};

/// Connects to operord and says hello. When operord is not running, starts
/// it where `operor` does that (`starts_daemon`), and otherwise says how to
/// get it started. Problems are printed, followed by `error.Diagnosed`.
pub fn connect(ctx: *const Context) !protocol.Client {
    const gpa = ctx.allocator;
    const io = ctx.io;
    const location: Location = try .init(ctx);
    defer location.deinit(gpa);
    var client = connectExisting(gpa, io, location) catch |err| switch (err) {
        error.NotRunning => if (starts_daemon) try start(ctx, location) else return notRunning(io),
        else => |e| return e,
    };
    errdefer client.deinit();

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    _ = try hello(io, arena.allocator(), &client);
    return client;
}

/// Says hello on a new connection. Its strings are allocated in `arena`.
/// Problems are printed, followed by `error.Diagnosed`.
pub fn hello(io: std.Io, arena: std.mem.Allocator, client: *protocol.Client) !api.hello.Result {
    const failure = switch (try client.call(arena, .hello, .{
        .protocol = api.version,
        .client = args_mod.exe_name ++ " " ++ args_mod.version,
    })) {
        .result => |result| return result,
        .failure => |failure| failure,
    };
    if (failure.code != .protocol_mismatch) return reportFailure(io, failure);
    // `daemon.status` works whatever protocol operord speaks.
    const status = switch (try client.call(arena, .@"daemon.status", .{})) {
        .result => |status| status,
        .failure => return reportFailure(io, failure),
    };
    return printError(io, "{s} {s} (pid {d}) speaks protocol {d}, but this {s} speaks protocol {d}. Stop it with '{s} daemon stop' and try again.", .{
        daemon_name,
        status.version,
        status.pid,
        status.protocol,
        args_mod.exe_name,
        api.version,
        args_mod.exe_name,
    });
}

/// Connects to a running operord without saying hello, which is enough for
/// `daemon.status` and `daemon.shutdown`. Fails with `error.NotRunning`
/// when nothing accepts connections on its socket.
pub fn connectExisting(gpa: std.mem.Allocator, io: std.Io, location: Location) !protocol.Client {
    return protocol.Client.init(io, gpa, try openSocket(io, location));
}

/// Connects to operord's socket. Fails with `error.NotRunning` when nothing
/// accepts connections on it.
pub fn openSocket(io: std.Io, location: Location) !std.Io.net.Stream {
    return try paths.connectSocket(io, location.socket_path) orelse error.NotRunning;
}

/// Like `openSocket`, but starts operord where `operor` does that
/// (`starts_daemon`). Elsewhere fails with `error.NotRunning` without
/// printing anything, so that a caller that connects again and again does
/// not repeat itself.
pub fn openSocketStarting(ctx: *const Context, location: Location) !std.Io.net.Stream {
    return openSocket(ctx.io, location) catch |err| switch (err) {
        error.NotRunning => {
            if (!starts_daemon) return err;
            try launch(ctx);
            return waitForSocket(ctx, location);
        },
        else => |e| return e,
    };
}

/// Says that the connection to operord broke while a command used it.
pub fn lostConnection(io: std.Io) error{Diagnosed} {
    return printError(io, "lost the connection to {s}", .{daemon_name});
}

/// Says how to get operord running where the service manager starts it.
pub fn notRunning(io: std.Io) error{Diagnosed} {
    return printError(io, "{s} is not running. Run '{s} daemon install' to have the service manager start it when needed, or run '{s}' in a terminal.", .{
        daemon_name,
        args_mod.exe_name,
        daemon_name,
    });
}

/// Starts operord and connects to it once it accepts connections; only
/// where `starts_daemon`. Problems are printed, followed by `error.Diagnosed`.
pub fn start(ctx: *const Context, location: Location) !protocol.Client {
    try launch(ctx);
    return connectStarting(ctx, location);
}

/// Connects to an operord that is starting, or to a service manager that
/// starts to listen for it, once its socket accepts connections. Problems
/// are printed, followed by `error.Diagnosed`.
pub fn connectStarting(ctx: *const Context, location: Location) !protocol.Client {
    return protocol.Client.init(ctx.io, ctx.allocator, try waitForSocket(ctx, location));
}

/// Connects to operord's socket once it accepts connections, waiting a
/// little for an operord that is starting. Problems are printed, followed by
/// `error.Diagnosed`.
fn waitForSocket(ctx: *const Context, location: Location) !std.Io.net.Stream {
    const gpa = ctx.allocator;
    const io = ctx.io;
    // Another client may be starting operord at the same time; then that one
    // keeps running and this one exits, and either way the socket appears.
    var waited_ms: i64 = 0;
    var delay_ms: i64 = 5;
    while (true) {
        if (openSocket(io, location)) |stream| return stream else |err| switch (err) {
            error.NotRunning => {},
            else => |e| return e,
        }
        if (waited_ms >= start_timeout_ms) break;
        try io.sleep(.fromMilliseconds(delay_ms), .awake);
        waited_ms += delay_ms;
        delay_ms = @min(delay_ms * 2, 200);
    }
    const log_dir = paths.logDir(io, gpa, ctx.environ, ctx.config()) catch
        return printError(io, "{s} did not start within {d} s. Run '{s}' in a terminal to see why.", .{ daemon_name, start_timeout_ms / 1000, daemon_name });
    defer gpa.free(log_dir);
    return printError(io, "{s} did not start within {d} s. Run '{s}' in a terminal to see why, or look at its log {s}{c}{s}.", .{
        daemon_name,
        start_timeout_ms / 1000,
        daemon_name,
        log_dir,
        std.Io.Dir.path.sep,
        paths.log_name,
    });
}

/// The idle timeout of an operord that a service manager starts, which
/// `launch` gives the operord it starts as well.
const idle_timeout_arg = std.fmt.comptimePrint("{d}", .{operor.daemon.Server.default_idle_timeout.toSeconds()});

/// Starts the operord installed with this operor: without a console window,
/// so that it does not share this one, and in its own directory, so that it
/// does not keep this process's working directory in use.
fn launch(ctx: *const Context) !void {
    const gpa = ctx.allocator;
    const io = ctx.io;
    const exe_dir = try std.process.executableDirPathAlloc(io, gpa);
    defer gpa.free(exe_dir);
    const program = try std.Io.Dir.path.join(gpa, &.{ exe_dir, daemon_name ++ comptime builtin.target.exeFileExt() });
    defer gpa.free(program);
    var argv_buf: [5][]const u8 = undefined;
    var argc: usize = 0;
    argv_buf[argc] = program;
    argc += 1;
    if (ctx.settings.given) if (ctx.settings.path) |cfg_path| {
        argv_buf[argc] = "--config";
        argv_buf[argc + 1] = cfg_path;
        argc += 2;
    };
    if (ctx.config().operord.idle_timeout == null) {
        argv_buf[argc] = "--idle-timeout";
        argv_buf[argc + 1] = idle_timeout_arg;
        argc += 2;
    }
    // operord outlives this process, so nobody waits for it.
    _ = std.process.spawn(io, .{
        .argv = argv_buf[0..argc],
        .cwd = .{ .path = exe_dir },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .create_no_window = true,
    }) catch |err| return printError(io, "could not start '{s}': {t}", .{ program, err });
}

/// Waits until an operord that was asked to shut down has exited, as long as
/// it may take (`Server.exit_timeout`). Problems are printed, followed by
/// `error.Diagnosed`.
pub fn awaitExit(gpa: std.mem.Allocator, io: std.Io, location: Location) !void {
    const timeout = operor.daemon.Server.exit_timeout;
    waitForExit(gpa, io, location, timeout) catch |err| switch (err) {
        error.Timeout => return printError(io, "{s} did not exit within {d} s", .{ daemon_name, timeout.toSeconds() }),
        else => |e| return e,
    };
}

/// Waits until the operord that holds the lock in the runtime directory has
/// exited, at most `timeout`. Fails with `error.Timeout` when it has not.
fn waitForExit(gpa: std.mem.Allocator, io: std.Io, location: Location, timeout: std.Io.Duration) !void {
    const lock_path = try std.Io.Dir.path.join(gpa, &.{ location.runtime_dir, paths.lock_name });
    defer gpa.free(lock_path);
    const file = std.Io.Dir.cwd().openFile(io, lock_path, .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => |e| return e,
    };
    defer file.close(io);

    // operord holds the lock until it exits, so getting it means it is gone.
    const Outcome = union(enum) {
        locked: std.Io.File.LockError!void,
        timeout: std.Io.Cancelable!void,
    };
    var buffer: [2]Outcome = undefined;
    var select: std.Io.Select(Outcome) = .init(io, &buffer);
    defer select.cancelDiscard();
    try select.concurrent(.locked, std.Io.File.lock, .{ file, io, .exclusive });
    try select.concurrent(.timeout, std.Io.sleep, .{ io, timeout, .awake });
    switch (try select.await()) {
        .locked => |locked| {
            try locked;
            file.unlock(io);
        },
        .timeout => return error.Timeout,
    }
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
