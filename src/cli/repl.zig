const std = @import("std");
const clap = @import("clap");
const operor = @import("operor");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

/// Parser table for the `repl` command.
const parsers = .{
    .str = clap.parsers.string,
};

/// Parameter definitions for the `repl` command.
const params = clap.parseParamsComptime(
    \\-h, --help              Display this help and exit.
    \\    --visa-lib <str>    Path to VISA shared library (overrides platform default).
    \\-r, --resource <str>    VISA resource address to connect to.
    \\
);

/// Parsed result type for the `repl` command.
const Args = clap.ResultEx(clap.Help, &params, parsers);

/// Parses and executes the `repl` command. When operord is running, or the
/// service manager starts it on demand, operord opens the instruments, so
/// that the REPL never uses one that a run uses; otherwise this process
/// opens them.
pub fn handle(ctx: *const Context, iter: *std.process.Args.Iterator) !void {
    const allocator = ctx.allocator;
    const io = ctx.io;
    var diag = clap.Diagnostic{};
    var res: Args = clap.parseEx(clap.Help, &params, parsers, iter, .{
        .allocator = allocator,
        .diagnostic = &diag,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();

    if (res.args.help != 0) {
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " repl", clap.Help, &params);
        return;
    }

    var stdin_buffer: [operor.repl.stdin_buffer_bytes]u8 = undefined;
    var stdin_reader = std.Io.File.stdin().reader(io, &stdin_buffer);
    var stdout_buffer: [1024]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buffer);
    const in = &stdin_reader.interface;
    const out = &stdout_writer.interface;
    defer out.flush() catch {};
    const resource = res.args.resource;
    const visa_lib = res.args.@"visa-lib";
    const keys: ?operor.repl.LineEditor.Keys = if (std.Io.File.stdin().isTty(io) catch false)
        .{ .terminal = .{ .file = .stdin(), .reader = in } }
    else
        null;

    const location: daemon_client.Location = try .init(ctx);
    defer location.deinit(allocator);
    var client = daemon_client.connectExisting(allocator, io, location) catch |err| switch (err) {
        error.NotRunning => {
            var env: operor.Env = try .init(allocator, io, .{
                .visa = .{ .library = visa_lib orelse ctx.config().visa_lib },
            });
            defer env.deinit();
            var renderer: operor.TextRenderer = .init(allocator, out, false);
            defer renderer.deinit();
            var backend: operor.repl.LocalBackend = try .init(allocator, &env, renderer.sink());
            return operor.repl.run(allocator, &backend, resource, in, out, keys);
        },
        else => |e| return e,
    };
    defer client.deinit();

    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();
    const greeting = try daemon_client.hello(io, arena.allocator(), &client);
    const daemon = args_mod.daemon_exe_name;
    if (visa_lib != null) printWarning(io, "{s} is running and loads VISA itself, so --visa-lib is ignored", .{daemon});
    try out.print("Instruments are opened by {s} {s} (pid {d}).\n", .{ daemon, greeting.version, greeting.pid });

    var backend: operor.repl.RemoteBackend = .{ .gpa = allocator, .client = &client };
    operor.repl.run(allocator, &backend, resource, in, out, keys) catch |err| switch (err) {
        error.Disconnected => {
            out.flush() catch {};
            return daemon_client.lostConnection(io);
        },
        else => |e| return e,
    };
}

fn printWarning(io: std.Io, comptime format: []const u8, args: anytype) void {
    var buffer: [256]u8 = undefined;
    var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
    stderr.interface.print(operor.tty.warning_prefix ++ format ++ "\n", args) catch {};
    stderr.interface.flush() catch {};
}

test "main parses repl command with resource flag" {
    const gpa = std.testing.allocator;

    var iter = args_mod.SliceArgIter{ .items = &.{
        "repl",
        "--resource",
        "USB0::0x0957::0x1798::MY12345678::INSTR",
    } };

    var root = try clap.parseEx(clap.Help, &args_mod.root_params, args_mod.root_parsers, &iter, .{
        .allocator = gpa,
        .terminating_positional = 0,
    });
    defer root.deinit();

    try std.testing.expectEqual(@as(usize, 0), root.args.help);
    try std.testing.expectEqualStrings("repl", root.positionals[0].?);

    var repl = try clap.parseEx(clap.Help, &params, parsers, &iter, .{
        .allocator = gpa,
    });
    defer repl.deinit();

    try std.testing.expectEqual(@as(usize, 0), repl.args.help);
    try std.testing.expectEqualStrings(
        "USB0::0x0957::0x1798::MY12345678::INSTR",
        repl.args.resource.?,
    );
}

test "main parses repl command without resource" {
    const gpa = std.testing.allocator;

    var iter = args_mod.SliceArgIter{ .items = &.{
        "repl",
    } };

    var root = try clap.parseEx(clap.Help, &args_mod.root_params, args_mod.root_parsers, &iter, .{
        .allocator = gpa,
        .terminating_positional = 0,
    });
    defer root.deinit();

    try std.testing.expectEqualStrings("repl", root.positionals[0].?);

    var repl = try clap.parseEx(clap.Help, &params, parsers, &iter, .{
        .allocator = gpa,
    });
    defer repl.deinit();

    try std.testing.expectEqual(@as(?[]const u8, null), repl.args.resource);
}
