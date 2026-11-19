//! operord: runs recipes for `operor` and GUI clients, so that a run keeps
//! going when its client exits or crashes (docs/daemon.md). It runs until it
//! receives Ctrl-C, SIGTERM or a `daemon.shutdown` request, or until it has
//! had no clients and no runs for its idle timeout. `operor` starts it in the
//! background when it is not running.
const std = @import("std");
const clap = @import("clap");
const operor = @import("operor");
const protocol = @import("protocol");
const build_options = @import("build_options");

const exe_name = build_options.daemon_exe_name;
const paths = protocol.paths;
const Server = operor.daemon.Server;

pub const std_options: std.Options = .{
    .log_level = .info,
    .logFn = logFn,
};

/// operord's log file once it is open; until then messages go to stderr.
var log_file: ?*operor.daemon.LogFile = null;

fn logFn(comptime level: std.log.Level, comptime scope: @EnumLiteral(), comptime format: []const u8, args: anytype) void {
    if (log_file) |file| return file.log(level, scope, format, args);
    std.log.defaultLog(level, scope, format, args);
}

const parsers = .{
    .path = clap.parsers.string,
    .seconds = clap.parsers.int(u32, 10),
};

const params = clap.parseParamsComptime(
    \\-h, --help                     Display this help and exit.
    \\    --visa-lib <path>          Path to the VISA shared library (overrides the platform default).
    \\    --idle-timeout <seconds>   Exit after this long without clients and runs (default: 600; 0: never).
    \\
);

pub fn main(minimal: std.process.Init.Minimal) void {
    operor.process_init.run(minimal, runOrExit);
}

fn runOrExit(init: std.process.Init) void {
    run(init) catch |err| switch (err) {
        error.Diagnosed => std.process.exit(1),
        else => {
            std.log.err("unexpected error: {t}", .{err});
            std.process.exit(1);
        },
    };
}

fn run(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;

    var iter = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer iter.deinit();
    _ = iter.next();
    var diag: clap.Diagnostic = .{};
    var args = clap.parseEx(clap.Help, &params, parsers, &iter, .{
        .allocator = gpa,
        .diagnostic = &diag,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return error.Diagnosed;
    };
    defer args.deinit();

    if (args.args.help != 0) {
        var buffer: [512]u8 = undefined;
        var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
        const w = &stdout.interface;
        try w.print("{s} runs recipes for operor clients and keeps them running when clients exit. ({s})\n\n", .{ exe_name, build_options.version });
        try w.print("Usage: {s} ", .{exe_name});
        try clap.usage(w, clap.Help, &params);
        try w.writeAll("\n\n");
        try clap.help(w, clap.Help, &params, .{});
        try w.print(
            \\
            \\operor starts {s} in the background when it is not running. The socket and the
            \\lock file are in the directory named by {s}, the log and the run records
            \\in the directory named by {s}, or in the platform's directories when
            \\these are not set.
            \\
        , .{ exe_name, paths.runtime_dir_env, paths.state_dir_env });
        try w.flush();
        return;
    }
    const idle_timeout: ?std.Io.Duration = if (args.args.@"idle-timeout") |seconds|
        if (seconds == 0) null else .fromSeconds(seconds)
    else
        Server.default_idle_timeout;

    // operor starts operord in the background, and it must outlive the
    // terminal that operor ran in.
    operor.interrupt.ignoreHangup();

    const dir_path = try paths.runtimeDir(io, gpa, init.environ_map);
    defer gpa.free(dir_path);
    var runtime_dir = operor.daemon.RuntimeDir.open(io, gpa, dir_path) catch |err| return reportOpenError(err, dir_path);
    defer runtime_dir.close(io, gpa);

    // Only one operord writes the log: the one that holds the lock.
    const log_dir = try paths.logDir(io, gpa, init.environ_map);
    defer gpa.free(log_dir);
    var file: operor.daemon.LogFile = operor.daemon.LogFile.open(io, log_dir) catch |err| {
        std.debug.print(operor.tty.error_prefix ++ "cannot open the log in '{s}': {t}\n", .{ log_dir, err });
        return error.Diagnosed;
    };
    defer file.close();
    file.echo = true;
    log_file = &file;
    defer log_file = null;
    const log_path = try std.fs.path.join(gpa, &.{ log_dir, paths.log_name });
    defer gpa.free(log_path);

    const runs_dir = try paths.runsDir(io, gpa, init.environ_map);
    defer gpa.free(runs_dir);
    var env: operor.Env = .init(io, args.args.@"visa-lib");
    defer env.deinit();
    var server: Server = try .init(gpa, io, &env, .{
        .socket_path = runtime_dir.socket_path,
        .runs_dir = runs_dir,
        .log_file = log_path,
        .version = build_options.version,
        .idle_timeout = idle_timeout,
    });
    defer server.deinit();

    operor.interrupt.watch(Server, &server, Server.requestShutdown, .{ .terminate = true });
    defer operor.interrupt.unwatch();

    std.log.info("{s} {s} started (pid {d}), listening on {s}", .{ exe_name, build_options.version, server.pid, runtime_dir.socket_path });
    server.serve() catch |err| switch (err) {
        error.RunsDidNotStop => {
            std.log.err("the runs did not stop within {d} s; exiting anyway", .{Server.shutdown_timeout.toSeconds()});
            std.process.exit(1);
        },
        else => |e| return e,
    };
    std.log.info("{s} stopped", .{exe_name});
}

fn reportOpenError(err: anyerror, dir_path: []const u8) anyerror {
    const prefix = operor.tty.error_prefix;
    switch (err) {
        error.AlreadyRunning => std.debug.print(prefix ++ "{s} is already running (it holds '{s}{c}{s}')\n", .{
            exe_name,
            dir_path,
            std.fs.path.sep,
            paths.lock_name,
        }),
        error.NotOwner => std.debug.print(prefix ++ "'{s}' belongs to another user\n", .{dir_path}),
        error.NameTooLong => std.debug.print(prefix ++ "the socket path in '{s}' is too long; set {s} to a shorter directory\n", .{
            dir_path,
            paths.runtime_dir_env,
        }),
        else => return err,
    }
    return error.Diagnosed;
}

test {
    std.testing.refAllDecls(@This());
}
