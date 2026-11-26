//! `operor web`: serves the web UI on 127.0.0.1 and opens it in the
//! browser (docs/daemon/web-ui.md). Runs until Ctrl-C; runs that
//! operord executes keep going.
const std = @import("std");
const builtin = @import("builtin");
const clap = @import("clap");
const operor = @import("operor");
const web_assets = @import("web_assets");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");
const browser = @import("browser.zig");

const Gateway = operor.web.Gateway;

const parsers = .{
    .port = clap.parsers.int(u16, 10),
};

const params = clap.parseParamsComptime(
    \\-h, --help          Display this help and exit.
    \\-p, --port <port>   Port to listen on. By default the system picks a free one.
    \\    --no-browser    Only print the address; do not open the browser.
    \\
);

pub fn handle(gpa: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map, iter: *std.process.Args.Iterator) !void {
    var diag: clap.Diagnostic = .{};
    var res = clap.parseEx(clap.Help, &params, parsers, iter, .{
        .allocator = gpa,
        .diagnostic = &diag,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();

    if (res.args.help != 0) {
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " web", clap.Help, &params);
        return;
    }

    // Says why, the way the other commands do, when operord cannot be reached.
    {
        var client = try daemon_client.connect(gpa, io, environ);
        client.deinit();
    }
    var connector: Connector = .{
        .gpa = gpa,
        .io = io,
        .environ = environ,
        .location = try .init(gpa, io, environ),
    };
    defer connector.location.deinit(gpa);

    const cwd = try std.process.currentPathAlloc(io, gpa);
    defer gpa.free(cwd);
    var gateway: Gateway = undefined;
    try gateway.init(gpa, io, .{
        .port = res.args.port orelse 0,
        .assets = &web_assets.assets,
        .operord = .{ .context = &connector, .connectFn = Connector.connect },
        .exe_name = args_mod.exe_name,
        .daemon_exe_name = args_mod.daemon_exe_name,
        .version = args_mod.version,
        .cwd = cwd,
    });
    defer gateway.deinit();

    const address = try gateway.url(gpa);
    defer gpa.free(address);
    var stdout_buffer: [512]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &stdout_buffer);
    if (!web_assets.complete) {
        try stdout.interface.print(operor.tty.warning_prefix ++ "this {s} was built without the web UI (-Dweb=false); the page only says so.\n", .{args_mod.exe_name});
    }
    try stdout.interface.print("{s} web: {s}\nPress Ctrl-C to stop. Runs in {s} keep going.\n", .{ args_mod.exe_name, address, args_mod.daemon_exe_name });
    try stdout.interface.flush();

    var redirect: ?Redirect = null;
    defer if (redirect) |r| r.remove(gpa, io);
    if (res.args.@"no-browser" == 0) open: {
        redirect = Redirect.write(gpa, io, connector.location.runtime_dir, address) catch |err| {
            reportOpenFailure(io, err);
            break :open;
        };
        browser.open(gpa, io, redirect.?.path) catch |err| reportOpenFailure(io, err);
    }

    operor.interrupt.watch(Gateway, &gateway, Gateway.requestShutdown, .{});
    defer operor.interrupt.unwatch();
    try gateway.serve();
}

/// How the gateway reaches operord: through its socket, starting it where
/// `operor` does that.
const Connector = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    environ: *const std.process.Environ.Map,
    location: daemon_client.Location,

    fn connect(context: *anyopaque) anyerror!std.Io.net.Stream {
        const connector: *Connector = @ptrCast(@alignCast(context));
        return daemon_client.openSocketStarting(connector.gpa, connector.io, connector.environ, connector.location);
    }
};

/// A page in the runtime directory that sends the browser on to the
/// address. Opening it instead of the address keeps the token off the
/// command line of the program that opens the browser, which other users
/// can see.
const Redirect = struct {
    /// Owned.
    path: []u8,

    fn write(gpa: std.mem.Allocator, io: std.Io, runtime_dir: []const u8, address: []const u8) !Redirect {
        var name_buffer: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buffer, "web-{d}.html", .{operor.daemon.Server.processId()});
        const path = try std.fs.path.join(gpa, &.{ runtime_dir, name });
        errdefer gpa.free(path);

        const content = try gpa.print(
            \\<!doctype html>
            \\<meta charset="utf-8">
            \\<meta http-equiv="refresh" content="0;url={0s}">
            \\<title>{1s} web</title>
            \\<p><a href="{0s}">Open {1s} web</a></p>
            \\
        , .{ address, args_mod.exe_name });
        defer gpa.free(content);
        const permissions: std.Io.File.Permissions = if (builtin.os.tag == .windows) .default_file else .fromMode(0o600);
        const file = try std.Io.Dir.cwd().createFile(io, path, .{ .permissions = permissions });
        defer file.close(io);
        try file.writeStreamingAll(io, content);
        return .{ .path = path };
    }

    fn remove(redirect: Redirect, gpa: std.mem.Allocator, io: std.Io) void {
        std.Io.Dir.cwd().deleteFile(io, redirect.path) catch {};
        gpa.free(redirect.path);
    }
};

fn reportOpenFailure(io: std.Io, err: anyerror) void {
    var buffer: [256]u8 = undefined;
    var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
    stderr.interface.print(operor.tty.warning_prefix ++ "could not open the browser ({t}); open the address yourself.\n", .{err}) catch {};
    stderr.interface.flush() catch {};
}
