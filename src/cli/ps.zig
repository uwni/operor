//! `operor ps`: lists the runs operord has started, oldest first.
const std = @import("std");
const clap = @import("clap");
const protocol = @import("protocol");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

const params = clap.parseParamsComptime(
    \\-h, --help    Display this help and exit.
    \\    --json    Print each run as a line of JSON.
    \\
);

pub fn handle(ctx: *const Context, iter: *std.process.Args.Iterator) !void {
    const gpa = ctx.allocator;
    const io = ctx.io;
    var diag: clap.Diagnostic = .{};
    var res = clap.parseEx(clap.Help, &params, clap.parsers.default, iter, .{
        .allocator = gpa,
        .diagnostic = &diag,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();

    if (res.args.help != 0) {
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " ps", clap.Help, &params);
        return;
    }

    var client = try daemon_client.connect(ctx);
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const runs = switch (try client.call(arena.allocator(), .@"run.list", .{})) {
        .result => |result| result.runs,
        .failure => |failure| return daemon_client.reportFailure(io, failure),
    };

    var buffer: [1024]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    const out = &stdout.interface;
    if (res.args.json != 0) {
        for (runs) |run| try protocol.rpc.write(out, run);
    } else {
        const show_owner = for (runs) |run| {
            if (run.owner != null) break true;
        } else false;
        if (show_owner) {
            try out.print("{s:<24}  {s:<9}  {s:<12}  {s}\n", .{ "ID", "STATUS", "OWNER", "RECIPE" });
            for (runs) |run| {
                try out.print("{s:<24}  {s:<9}  {s:<12}  {s}{s}\n", .{
                    run.id,
                    @tagName(run.status),
                    run.owner orelse "-",
                    run.recipe,
                    if (run.dry_run) " (dry run)" else "",
                });
            }
        } else {
            try out.print("{s:<24}  {s:<9}  {s}\n", .{ "ID", "STATUS", "RECIPE" });
            for (runs) |run| {
                try out.print("{s:<24}  {s:<9}  {s}{s}\n", .{
                    run.id,
                    @tagName(run.status),
                    run.recipe,
                    if (run.dry_run) " (dry run)" else "",
                });
            }
        }
    }
    try out.flush();
}
