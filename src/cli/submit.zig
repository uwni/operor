//! `operor submit`: hands a recipe to operord, which runs it in the
//! background, and prints the run's ID.
const std = @import("std");
const clap = @import("clap");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const attach = @import("attach.zig");
const daemon_client = @import("daemon_client.zig");

const parsers = .{
    .adapter_dir = clap.parsers.string,
    .recipe = clap.parsers.string,
    .str = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help                       Display this help and exit.
    \\-d, --adapter-dir <adapter_dir>  Path to adapter directory.
    \\    --dry-run                    Report rendered commands instead of sending them to instruments.
    \\    --note <str>                 Optional human note attached to the run.
    \\    --attach                     Show the run's output until it finishes, as 'operor run' does.
    \\<recipe>
    \\
);

pub fn handle(ctx: *const Context, iter: *std.process.Args.Iterator) !void {
    const gpa = ctx.allocator;
    const io = ctx.io;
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
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " submit", clap.Help, &params);
        return;
    }
    const adapter_dir = res.args.@"adapter-dir" orelse ctx.config().adapter_dir orelse return error.MissingAdapterDirectory;
    const recipe = res.positionals[0] orelse return error.MissingRecipePath;

    // operord does not share our working directory.
    const cwd = try std.process.currentPathAlloc(io, gpa);
    defer gpa.free(cwd);
    const adapter_dir_path = try std.Io.Dir.path.resolveAlloc(gpa, &.{ cwd, adapter_dir });
    defer gpa.free(adapter_dir_path);
    const recipe_path = try std.Io.Dir.path.resolveAlloc(gpa, &.{ cwd, recipe });
    defer gpa.free(recipe_path);

    var client = try daemon_client.connect(ctx);
    defer client.deinit();

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const reply = try client.call(arena.allocator(), .@"run.start", .{
        .adapter_dir = adapter_dir_path,
        .recipe = recipe_path,
        .dry_run = res.args.@"dry-run" != 0,
        .note = res.args.note,
    });
    const run_id = switch (reply) {
        .result => |result| result.run,
        .failure => |failure| return daemon_client.reportFailure(io, failure),
    };

    if (res.args.attach != 0) {
        // stdout shows exactly what `operor run` would; the ID goes to stderr
        // so that the user can attach again after Ctrl-C.
        std.debug.print("run {s}\n", .{run_id});
        return attach.follow(gpa, io, &client, run_id, .text);
    }
    var buffer: [128]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    try stdout.interface.print("{s}\n", .{run_id});
    try stdout.interface.flush();
}
