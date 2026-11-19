//! `operor daemon start|stop|status|install|uninstall`: starts operord,
//! stops it, shows whether it is running, or has the service manager start
//! it when a client connects (see `service`).
const std = @import("std");
const clap = @import("clap");
const protocol = @import("protocol");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");
const service = @import("service.zig");

const api = protocol.api;
const daemon_name = args_mod.daemon_exe_name;

pub const Subcommand = enum { start, stop, status, install, uninstall };

const parsers = .{
    .command = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help  Display this help and exit.
    \\<command>
    \\        start, stop, status, install or uninstall.
    \\
);

const stop_params = clap.parseParamsComptime(
    \\-h, --help         Display this help and exit.
    \\    --cancel-runs  Cancel the runs in progress instead of refusing to stop while there are any.
    \\
);

const help_params = clap.parseParamsComptime(
    \\-h, --help  Display this help and exit.
    \\
);

pub fn handle(
    gpa: std.mem.Allocator,
    io: std.Io,
    environ: *const std.process.Environ.Map,
    iter: *std.process.Args.Iterator,
    cli_diag: *args_mod.CliDiagnostic,
) !void {
    var diag: clap.Diagnostic = .{};
    var res = clap.parseEx(clap.Help, &params, parsers, iter, .{
        .allocator = gpa,
        .diagnostic = &diag,
        .terminating_positional = 0,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();

    if (res.args.help != 0) {
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " daemon", clap.Help, &params);
        return;
    }
    const raw = res.positionals[0] orelse return error.MissingCommand;
    const subcommand = std.meta.stringToEnum(Subcommand, raw) orelse {
        cli_diag.command = raw;
        return error.UnknownCommand;
    };
    switch (subcommand) {
        .start => try start(gpa, io, environ, iter),
        .stop => try stop(gpa, io, environ, iter),
        .status => try status(gpa, io, environ, iter),
        .install => if (!try parseHelp(gpa, io, iter, "install")) try service.install(gpa, io, environ),
        .uninstall => if (!try parseHelp(gpa, io, iter, "uninstall")) try service.uninstall(gpa, io, environ),
    }
}

fn start(gpa: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map, iter: *std.process.Args.Iterator) !void {
    if (try parseHelp(gpa, io, iter, "start")) return;
    const location: daemon_client.Location = try .init(gpa, io, environ);
    defer location.deinit(gpa);

    // Where the service manager starts operord, connecting is enough.
    var client = daemon_client.connectExisting(gpa, io, location) catch |err| switch (err) {
        error.NotRunning => if (daemon_client.starts_daemon)
            try daemon_client.start(gpa, io, environ, location)
        else
            return daemon_client.notRunning(io),
        else => |e| return e,
    };
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const info = try getStatus(io, &client, arena.allocator());
    try printOut(io, "{s} is running (pid {d})\n", .{ daemon_name, info.pid });
}

fn stop(gpa: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map, iter: *std.process.Args.Iterator) !void {
    var diag: clap.Diagnostic = .{};
    var res = clap.parseEx(clap.Help, &stop_params, clap.parsers.default, iter, .{
        .allocator = gpa,
        .diagnostic = &diag,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();
    if (res.args.help != 0) {
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " daemon stop", clap.Help, &stop_params);
        return;
    }

    const location: daemon_client.Location = try .init(gpa, io, environ);
    defer location.deinit(gpa);
    var managed = false;
    {
        var client = daemon_client.connectExisting(gpa, io, location) catch |err| switch (err) {
            error.NotRunning => return printOut(io, "{s} is not running\n", .{daemon_name}),
            else => |e| return e,
        };
        defer client.deinit();
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        managed = (try getStatus(io, &client, arena.allocator())).managed;
        switch (try client.call(arena.allocator(), .@"daemon.shutdown", .{ .cancel_runs = res.args.@"cancel-runs" != 0 })) {
            .result => {},
            .failure => |failure| {
                if (failure.code != .run_active) return daemon_client.reportFailure(io, failure);
                const info = try getStatus(io, &client, arena.allocator());
                return daemon_client.printError(io, "{d} run(s) are still in progress. Wait for them, stop them with '{s} stop <run>', or pass --cancel-runs.", .{
                    info.active_runs,
                    args_mod.exe_name,
                });
            },
        }
    }
    daemon_client.waitForExit(gpa, io, location, daemon_client.stop_timeout) catch |err| switch (err) {
        error.Timeout => return daemon_client.printError(io, "{s} did not exit within {d} s", .{ daemon_name, daemon_client.stop_timeout.toSeconds() }),
        else => |e| return e,
    };
    if (managed) {
        try printOut(io, "{s} stopped; the service manager starts it again when a client connects\n", .{daemon_name});
    } else {
        try printOut(io, "{s} stopped\n", .{daemon_name});
    }
}

fn status(gpa: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map, iter: *std.process.Args.Iterator) !void {
    if (try parseHelp(gpa, io, iter, "status")) return;
    const location: daemon_client.Location = try .init(gpa, io, environ);
    defer location.deinit(gpa);
    var client = daemon_client.connectExisting(gpa, io, location) catch |err| switch (err) {
        error.NotRunning => {
            try printOut(io, "{s} is not running\n", .{daemon_name});
            return error.Diagnosed;
        },
        else => |e| return e,
    };
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const info = try getStatus(io, &client, arena.allocator());

    var buffer: [1024]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    const w = &stdout.interface;
    try w.print("{s} {s} is running (pid {d}, protocol {d})\n", .{ daemon_name, info.version, info.pid, info.protocol });
    try w.print("  started:       {f}\n", .{protocol.Utc.fromMilliseconds(info.started_at)});
    try w.print("  active runs:   {d}\n", .{info.active_runs});
    // Not counting this connection.
    try w.print("  other clients: {d}\n", .{info.clients -| 1});
    try w.print("  socket:        {s}\n", .{location.socket_path});
    if (info.managed) try w.print("  started by:    the service manager, when a client connected\n", .{});
    if (info.log_file.len > 0) try w.print("  log:           {s}\n", .{info.log_file});
    if (info.protocol != api.version or !std.mem.eql(u8, info.version, args_mod.version)) {
        try w.print("This {s} is {s} (protocol {d}). Stop {s} with '{s} daemon stop' to use the same version.\n", .{
            args_mod.exe_name,
            args_mod.version,
            api.version,
            daemon_name,
            args_mod.exe_name,
        });
    }
    try w.flush();
}

/// Parses a subcommand that only takes `--help`. Returns whether help was printed.
fn parseHelp(gpa: std.mem.Allocator, io: std.Io, iter: *std.process.Args.Iterator, comptime name: []const u8) !bool {
    var diag: clap.Diagnostic = .{};
    var res = clap.parseEx(clap.Help, &help_params, clap.parsers.default, iter, .{
        .allocator = gpa,
        .diagnostic = &diag,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();
    if (res.args.help == 0) return false;
    try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " daemon " ++ name, clap.Help, &help_params);
    return true;
}

/// `daemon.status` works without hello, whatever protocol operord speaks.
fn getStatus(io: std.Io, client: *protocol.Client, arena: std.mem.Allocator) !api.daemon_status.Result {
    return switch (try client.call(arena, .@"daemon.status", .{})) {
        .result => |result| result,
        .failure => |failure| daemon_client.reportFailure(io, failure),
    };
}

fn printOut(io: std.Io, comptime format: []const u8, args: anytype) !void {
    var buffer: [256]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    try stdout.interface.print(format, args);
    try stdout.interface.flush();
}
