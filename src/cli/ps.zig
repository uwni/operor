//! `operor ps`: lists the runs operord has started, oldest first.
const std = @import("std");
const clap = @import("clap");
const protocol = @import("protocol");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

const params = clap.parseParamsComptime(
    \\-h, --help    Display this help and exit.
    \\    --json    Print each run as a line of JSON.
    \\
);

pub fn handle(gpa: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map, iter: *std.process.Args.Iterator) !void {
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

    var client = try daemon_client.connect(gpa, io, environ);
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
        try out.print("{s:<20}  {s:<9}  {s}\n", .{ "ID", "STATUS", "RECIPE" });
        for (runs) |run| {
            try out.print("{s:<20}  {s:<9}  {s}{s}\n", .{
                run.id,
                @tagName(run.status),
                run.recipe,
                if (run.dry_run) " (dry run)" else "",
            });
        }
    }
    try out.flush();
}
