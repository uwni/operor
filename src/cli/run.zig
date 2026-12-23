const std = @import("std");
const clap = @import("clap");
const operor = @import("operor");
const settings_mod = @import("settings");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");

const parsers = .{
    .adapter_dir = clap.parsers.string,
    .recipe = clap.parsers.string,
    .str = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help                          Display this help and exit.
    \\-d, --adapter-dir <adapter_dir>       Path to adapter directory.
    \\    --preview                       Preview the recipe without instrument I/O.
    \\    --dry-run                       Force dry-run even in run mode.
    \\    --note <str>                    Optional human note attached to the run.
    \\    --visa-lib <str>                Path to VISA shared library (overrides platform default).
    \\<recipe>
    \\
);

const Args = clap.ResultEx(clap.Help, &params, parsers);

/// Parses and executes the `run` command, including preview mode.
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
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " run", clap.Help, &params);
        return;
    }

    const adapter_dir = res.args.@"adapter-dir" orelse ctx.config().adapter_dir orelse return error.MissingAdapterDirectory;
    const recipe_path = res.positionals[0] orelse return error.MissingRecipePath;
    var stdout_buffer: [1024]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buffer);
    const out = &stdout_writer.interface;
    defer out.flush() catch {};

    var renderer: operor.TextRenderer = .init(allocator, out, operor.tty.isatty(io));
    defer renderer.deinit();

    if (res.args.preview != 0) {
        try operor.preview(allocator, io, adapter_dir, recipe_path, renderer.sink(), out);
        return;
    }

    const runs_dir = try @import("protocol").paths.runsDir(io, allocator, ctx.environ, ctx.config());
    defer allocator.free(runs_dir);
    const local_dir = try std.Io.Dir.path.join(allocator, &.{ std.Io.Dir.path.dirname(runs_dir) orelse ".", "cli-runs" });
    defer allocator.free(local_dir);
    var env = try settings_mod.env(allocator, io, &ctx.settings, .{
        .library = res.args.@"visa-lib" orelse ctx.config().visa_lib,
    }, if (res.args.@"dry-run" != 0) null else local_dir);
    defer env.deinit();

    const user = operor.daemon.peer_user.currentUsername(allocator);
    defer if (user) |u| allocator.free(u);

    const spec: operor.executor.RunSpec = .{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .dry_run = res.args.@"dry-run" != 0,
        .user = user,
        .note = res.args.note,
    };
    var local: operor.daemon.LocalRun = undefined;
    const run = if (spec.dry_run) try operor.Run.init(allocator, &env, spec, renderer.sink()) else try local.start(&env, local_dir, spec, renderer.sink());
    defer if (spec.dry_run) run.deinit() else local.deinit();

    // Ctrl-C stops the run at its next safe point, so buffered frames are
    // still written and the summary is printed.
    operor.interrupt.watch(operor.Run, run, operor.Run.cancel, .{});
    defer operor.interrupt.unwatch();
    try run.start();
    const result = run.wait();
    if (!spec.dry_run) {
        out.flush() catch {};
        local.complete(ctx.config().backup_dir) catch |err| std.log.warn("run {s}: packaging or backup failed: {t}", .{ run.id, err });
    }
    result catch |err| {
        // The events printed above say what went wrong; this is the result,
        // worded as `operor attach` words it.
        var buffer: [256]u8 = undefined;
        var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
        operor.TextRenderer.writeRunFailed(&stderr.interface, @errorName(err)) catch {};
        stderr.interface.flush() catch {};
        return error.Diagnosed;
    };
}

test "main parses run command" {
    const gpa = std.testing.allocator;

    var iter = args_mod.SliceArgIter{ .items = &.{
        "run",
        "--adapter-dir",
        "adapters",
        "recipes/r1.yaml",
        "--preview",
    } };

    var root = try clap.parseEx(clap.Help, &args_mod.root_params, args_mod.root_parsers, &iter, .{
        .allocator = gpa,
        .terminating_positional = 0,
    });
    defer root.deinit();

    try std.testing.expectEqual(@as(usize, 0), root.args.help);
    try std.testing.expectEqualStrings("run", root.positionals[0].?);

    var run = try clap.parseEx(clap.Help, &params, parsers, &iter, .{
        .allocator = gpa,
    });
    defer run.deinit();

    try std.testing.expectEqual(@as(usize, 0), run.args.help);
    try std.testing.expectEqualStrings("adapters", run.args.@"adapter-dir".?);
    try std.testing.expectEqualStrings("recipes/r1.yaml", run.positionals[0].?);
    try std.testing.expect(run.args.preview != 0);
    try std.testing.expect(run.args.@"dry-run" == 0);
}
