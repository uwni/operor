//! `operor attach`: shows a run that operord is running, from its first
//! event, as `operor run` would have shown it. Ctrl-C only disconnects; the
//! run keeps going.
const std = @import("std");
const clap = @import("clap");
const operor = @import("operor");
const protocol = @import("protocol");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

const parsers = .{
    .run = clap.parsers.string,
};

const params = clap.parseParamsComptime(
    \\-h, --help    Display this help and exit.
    \\    --json    Print each event as a line of JSON instead of text.
    \\<run>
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
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name ++ " attach", clap.Help, &params);
        return;
    }
    const run_id = res.positionals[0] orelse return error.MissingRunId;

    var client = try daemon_client.connect(ctx);
    defer client.deinit();
    try follow(gpa, io, &client, run_id, if (res.args.json != 0) .json else .text);
}

pub const Format = enum { text, json };

/// Prints the run's events until its final one. Fails with `error.Diagnosed`
/// if the run failed, so that the exit status matches `operor run`.
pub fn follow(gpa: std.mem.Allocator, io: std.Io, client: *protocol.Client, run_id: []const u8, format: Format) !void {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    switch (try client.call(arena.allocator(), .@"run.subscribe", .{ .run = run_id })) {
        .result => {},
        .failure => |failure| return daemon_client.reportFailure(io, failure),
    }

    var stdout_buffer: [1024]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &stdout_buffer);
    const out = &stdout.interface;
    var renderer: operor.TextRenderer = .init(gpa, out, operor.tty.isatty(io));
    defer renderer.deinit();

    while (true) {
        _ = arena.reset(.retain_capacity);
        const notification = try client.next(arena.allocator()) orelse
            return daemon_client.lostConnection(io);
        const run_event = switch (notification) {
            .@"run.event" => |run_event| run_event,
            else => continue,
        };
        switch (format) {
            .text => renderer.sink().emit(&run_event.event),
            .json => {
                try protocol.rpc.write(out, run_event);
                try out.flush();
            },
        }
        if (run_event.event != .state) continue;
        const state = run_event.event.state;
        if (!state.status.isFinal()) continue;
        if (state.status == .failed) {
            var buffer: [256]u8 = undefined;
            var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
            operor.TextRenderer.writeRunFailed(&stderr.interface, state.err) catch {};
            stderr.interface.flush() catch {};
            return error.Diagnosed;
        }
        return;
    }
}
