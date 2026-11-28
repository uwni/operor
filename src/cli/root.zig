const std = @import("std");
const clap = @import("clap");
const settings_mod = @import("settings");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const repl = @import("repl.zig");
const run = @import("run.zig");
const submit = @import("submit.zig");
const ps = @import("ps.zig");
const attach = @import("attach.zig");
const stop = @import("stop.zig");
const rm = @import("rm.zig");
const daemon = @import("daemon.zig");
const web = @import("web.zig");

/// Parses top-level CLI arguments and dispatches to the selected subcommand.
pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    var cli_diag: args_mod.CliDiagnostic = .{};
    return dispatch(allocator, io, init.minimal.args, init.environ_map, &cli_diag) catch |err| {
        if (usageError(err)) |cli_err| {
            var buf: [256]u8 = undefined;
            var w = std.Io.File.stderr().writerStreaming(io, &buf);
            cli_diag.write(&w.interface, cli_err) catch {};
            w.interface.flush() catch {};
            return error.Diagnosed;
        }
        return err;
    };
}

/// `err` as a mistake in the command line that `CliDiagnostic` explains.
fn usageError(err: anyerror) ?args_mod.CliDiagnostic.Error {
    const Error = args_mod.CliDiagnostic.Error;
    inline for (@typeInfo(Error).error_set.error_names.?) |name| {
        if (err == @field(Error, name)) return @field(Error, name);
    }
    return null;
}

fn dispatch(
    allocator: std.mem.Allocator,
    io: std.Io,
    args: anytype,
    environ: *const std.process.Environ.Map,
    cli_diag: *args_mod.CliDiagnostic,
) !void {
    var iter = try std.process.Args.Iterator.initAllocator(args, allocator);
    defer iter.deinit();
    _ = iter.next();

    var diag = clap.Diagnostic{};
    var res = clap.parseEx(clap.Help, &args_mod.root_params, args_mod.root_parsers, &iter, .{
        .allocator = allocator,
        .diagnostic = &diag,
        .terminating_positional = 0,
    }) catch |err| {
        try diag.reportToFile(io, .stderr(), err);
        return err;
    };
    defer res.deinit();

    if (res.args.help != 0) {
        try args_mod.usageAndHelpToFile(io, .stdout(), args_mod.exe_name, clap.Help, &args_mod.root_params);
        return;
    }

    const raw = res.positionals[0] orelse return error.MissingCommand;
    const command = std.meta.stringToEnum(args_mod.Command, raw) orelse {
        cli_diag.command = raw;
        return error.UnknownCommand;
    };

    var settings_arena: std.heap.ArenaAllocator = .init(allocator);
    defer settings_arena.deinit();
    const loaded = try settings_mod.load(settings_arena.allocator(), io, environ, res.args.config);
    const ctx: Context = .{
        .allocator = allocator,
        .io = io,
        .environ = environ,
        .settings = loaded,
    };

    cli_diag.subcommand = command;
    switch (command) {
        .run => try run.handle(&ctx, &iter),
        .repl => try repl.handle(&ctx, &iter),
        .submit => try submit.handle(&ctx, &iter),
        .ps => try ps.handle(&ctx, &iter),
        .attach => try attach.handle(&ctx, &iter),
        .stop => try stop.handle(&ctx, &iter),
        .rm => try rm.handle(&ctx, &iter),
        .daemon => try daemon.handle(&ctx, &iter, cli_diag),
        .web => try web.handle(&ctx, &iter),
    }
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("args.zig");
    _ = @import("repl.zig");
    _ = @import("run.zig");
    _ = @import("service.zig");
}
