//! operord: runs recipes for `operor` and GUI clients, so that a run keeps
//! going when its client exits or crashes (docs/daemon.md). It runs in the
//! foreground until it receives Ctrl-C, SIGTERM or a `daemon.shutdown` request.
const std = @import("std");
const clap = @import("clap");
const operor = @import("operor");
const protocol = @import("protocol");
const build_options = @import("build_options");

const exe_name = build_options.daemon_exe_name;

const parsers = .{
    .path = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help              Display this help and exit.
    \\    --visa-lib <path>   Path to the VISA shared library (overrides the platform default).
    \\
);

pub fn main(minimal: std.process.Init.Minimal) void {
    operor.process_init.run(minimal, runOrExit);
}

fn runOrExit(init: std.process.Init) void {
    run(init) catch |err| switch (err) {
        error.Diagnosed => std.process.exit(1),
        else => {
            std.debug.print("{s}: unexpected error: {s}\n", .{ exe_name, @errorName(err) });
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
        try w.print("\nThe socket and lock file are in the directory named by {s}, or in the platform's\nruntime directory when it is not set.\n", .{protocol.paths.runtime_dir_env});
        try w.flush();
        return;
    }

    const dir_path = try protocol.paths.runtimeDir(io, gpa, init.environ_map);
    defer gpa.free(dir_path);
    var runtime_dir = operor.daemon.RuntimeDir.open(io, gpa, dir_path) catch |err| return reportOpenError(err, dir_path);
    defer runtime_dir.close(io, gpa);

    var env: operor.Env = .init(io, args.args.@"visa-lib");
    defer env.deinit();
    var server: operor.daemon.Server = try .init(gpa, io, &env, runtime_dir.socket_path, build_options.version);
    defer server.deinit();

    operor.interrupt.watch(operor.daemon.Server, &server, operor.daemon.Server.requestShutdown, .{ .terminate = true });
    defer operor.interrupt.unwatch();

    std.debug.print("{s} {s} listening on {s}\n", .{ exe_name, build_options.version, runtime_dir.socket_path });
    try server.serve();
    std.debug.print("{s}: stopping; waiting for runs to finish\n", .{exe_name});
}

fn reportOpenError(err: anyerror, dir_path: []const u8) anyerror {
    const prefix = operor.tty.error_prefix;
    switch (err) {
        error.AlreadyRunning => std.debug.print(prefix ++ "{s} is already running (it holds '{s}{c}{s}')\n", .{
            exe_name,
            dir_path,
            std.fs.path.sep,
            protocol.paths.lock_name,
        }),
        error.NotOwner => std.debug.print(prefix ++ "'{s}' belongs to another user\n", .{dir_path}),
        error.NameTooLong => std.debug.print(prefix ++ "the socket path in '{s}' is too long; set {s} to a shorter directory\n", .{
            dir_path,
            protocol.paths.runtime_dir_env,
        }),
        else => return err,
    }
    return error.Diagnosed;
}

test {
    std.testing.refAllDecls(@This());
}
