//! `operor stop`: asks a run that operord is running to stop at its next
//! safe point, the same as Ctrl-C does for `operor run`.
const std = @import("std");
const clap = @import("clap");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

const parsers = .{
    .run = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help    Display this help and exit.
    \\<run>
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
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " stop", clap.Help, &params);
        return;
    }
    const run_id = res.positionals[0] orelse return error.MissingRunId;

    var client = try daemon_client.connect(gpa, io, environ);
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    switch (try client.call(arena.allocator(), .@"run.cancel", .{ .run = run_id })) {
        .result => {},
        .failure => |failure| return daemon_client.reportFailure(io, failure),
    }
}
