//! `operor rm`: removes runs that have ended, with their records. The data
//! files the runs wrote are not touched.
const std = @import("std");
const clap = @import("clap");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

const parsers = .{
    .run = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help    Display this help and exit.
    \\<run>...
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
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " rm", clap.Help, &params);
        return;
    }
    const run_ids = res.positionals[0];
    if (run_ids.len == 0) return error.MissingRunId;

    var client = try daemon_client.connect(ctx);
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var failed = false;
    for (run_ids) |run_id| {
        switch (try client.call(arena.allocator(), .@"run.remove", .{ .run = run_id })) {
            .result => {},
            .failure => |failure| {
                daemon_client.reportFailure(io, failure) catch {};
                failed = true;
            },
        }
    }
    if (failed) return error.Diagnosed;
}
