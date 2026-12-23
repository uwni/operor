//! operord: runs recipes for `operor` and the web UI, so that a run keeps
//! going when its client exits or crashes (docs/daemon.md). It never puts
//! itself into the background: the platform's service manager starts it
//! when a client connects (`operor daemon install`), or it runs in the
//! terminal it was started from. It runs until Ctrl-C, SIGTERM, SIGHUP or a
//! `daemon.shutdown` request, or until it has had no clients and no runs for
//! its idle timeout.
const std = @import("std");
const clap = @import("clap");
const operor = @import("operor");
const protocol = @import("protocol");
const settings_mod = @import("settings");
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

const params = clap.parseParamsComptime(std.fmt.comptimePrint(
    \\-h, --help                     Display this help and exit.
    \\    --config <path>            Settings file (default: config.toml in operor's settings directory).
    \\    --visa-lib <path>          Path to the VISA shared library (overrides the platform default).
    \\    --idle-timeout <seconds>   Exit after this long without clients and runs (default: {d} when the
    \\                               service manager started it, otherwise never; 0: never).
    \\
, .{Server.default_idle_timeout.toSeconds()}));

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
            \\'operor daemon install' lets the service manager (systemd, launchd) start {s}
            \\when a client connects. The socket and the lock file are in the directory
            \\named by {s}, the log and the run records in the directory named by
            \\{s}, or in the platform's directories when these are not set.
            \\
        , .{ exe_name, paths.runtime_dir_env, paths.state_dir_env });
        try w.flush();
        return;
    }

    var settings_arena: std.heap.ArenaAllocator = .init(gpa);
    defer settings_arena.deinit();
    const loaded_settings = try settings_mod.load(settings_arena.allocator(), io, init.environ_map, args.args.config);
    const config = &loaded_settings.config;

    // A service manager that started operord passes the socket it listens
    // on, and starts operord again after it exited.
    const activated = operor.daemon.activation.listener(init.environ_map, Server.processId()) catch |err| {
        std.debug.print(operor.tty.error_prefix ++ "cannot take the socket from the service manager: {t}\n", .{err});
        return error.Diagnosed;
    };
    const configured_timeout = args.args.@"idle-timeout" orelse config.operord.idle_timeout;
    const idle_timeout: ?std.Io.Duration = if (configured_timeout) |seconds|
        if (seconds == 0) null else .fromSeconds(seconds)
    else if (activated != null)
        Server.default_idle_timeout
    else
        null;

    const dir_path = paths.runtimeDir(io, gpa, init.environ_map, config) catch |err| return reportPathError(err, paths.runtime_dir_env);
    defer gpa.free(dir_path);
    var runtime_dir = operor.daemon.RuntimeDir.open(io, gpa, dir_path, if (activated != null) .service_manager else .operord) catch |err|
        return reportOpenError(err, dir_path);
    defer runtime_dir.close(io, gpa);
    const listener = activated orelse try runtime_dir.listen(io);

    // Only one operord writes the log: the one that holds the lock.
    const log_dir = paths.logDir(io, gpa, init.environ_map, config) catch |err| return reportPathError(err, paths.state_dir_env);
    defer gpa.free(log_dir);
    var file: operor.daemon.LogFile = operor.daemon.LogFile.open(io, log_dir) catch |err| {
        std.debug.print(operor.tty.error_prefix ++ "cannot open the log in '{s}': {t}\n", .{ log_dir, err });
        return error.Diagnosed;
    };
    defer file.close();
    file.echo = true;
    log_file = &file;
    defer log_file = null;
    const log_path = try std.Io.Dir.path.join(gpa, &.{ log_dir, paths.log_name });
    defer gpa.free(log_path);

    const runs_dir = paths.runsDir(io, gpa, init.environ_map, config) catch |err| return reportPathError(err, paths.state_dir_env);
    defer gpa.free(runs_dir);
    var env = try settings_mod.env(gpa, io, &loaded_settings, .{ .library = args.args.@"visa-lib" orelse config.visa_lib }, runs_dir);
    defer env.deinit();
    var server: Server = try .init(gpa, io, &env, listener, .{
        .runs_dir = runs_dir,
        .backup_dir = config.backup_dir,
        .log_file = log_path,
        .settings_file = loaded_settings.path orelse "",
        .version = build_options.version,
        .idle_timeout = idle_timeout,
        .managed = activated != null,
    });
    defer server.deinit();

    var probe_task: ?std.Io.Future(void) = if (env.store) |store|
        io.concurrent(probeDatabase, .{ io, store }) catch null
    else
        null;
    defer if (probe_task) |*task| task.cancel(io);

    operor.interrupt.watch(Server, &server, Server.requestShutdown, .{ .terminate = true });
    defer operor.interrupt.unwatch();

    std.log.info("{s} {s} started (pid {d}), listening on {s}{s}", .{
        exe_name,
        build_options.version,
        server.pid,
        runtime_dir.socket_path,
        if (activated != null) " (started by the service manager)" else "",
    });
    server.serve() catch |err| switch (err) {
        error.RunsDidNotStop => {
            std.log.err("the runs did not stop within {d} s; exiting anyway", .{Server.shutdown_timeout.toSeconds()});
            std.process.exit(1);
        },
        else => |e| return e,
    };
    std.log.info("{s} stopped", .{exe_name});
}

fn probeDatabase(io: std.Io, store: operor.RunStore) void {
    var buffer: [256]u8 = undefined;
    var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
    store.logReachability(io, &stderr.interface);
}

fn reportOpenError(err: anyerror, dir_path: []const u8) anyerror {
    const prefix = operor.tty.error_prefix;
    switch (err) {
        error.AlreadyRunning => std.debug.print(prefix ++ "{s} is already running (it holds '{s}{c}{s}')\n", .{
            exe_name,
            dir_path,
            std.Io.Dir.path.sep,
            paths.lock_name,
        }),
        error.NotOwner => std.debug.print(prefix ++ "'{s}' belongs to another user\n", .{dir_path}),
        error.NameTooLong => std.debug.print(prefix ++ paths.socket_path_too_long_message ++ "\n", .{dir_path}),
        error.SocketInUse => std.debug.print(prefix ++ "something already accepts connections on '{s}{c}{s}': another {s}, or the service manager ('operor daemon uninstall' removes that)\n", .{
            dir_path,
            std.Io.Dir.path.sep,
            paths.socket_name,
            exe_name,
        }),
        else => return err,
    }
    return error.Diagnosed;
}

fn reportPathError(err: anyerror, variable: []const u8) anyerror {
    switch (err) {
        error.RelativePath => std.debug.print(operor.tty.error_prefix ++ paths.relative_path_message ++ "\n", .{variable}),
        else => return err,
    }
    return error.Diagnosed;
}

test {
    std.testing.refAllDecls(@This());
}
