const std = @import("std");
const clap = @import("clap");
const build_options = @import("build_options");
const tty = @import("operor").tty;

/// The executable name as set in build.zig (e.g. "operor").
pub const exe_name = build_options.exe_name;

/// Name of the daemon's executable, for messages that point the user to it.
pub const daemon_exe_name = build_options.daemon_exe_name;

/// The package version from build.zig.zon, injected at build time.
pub const version = build_options.version;

/// Top-level CLI subcommands.
pub const Command = enum {
    run,
    repl,
    submit,
    ps,
    attach,
    stop,
    rm,
    daemon,
    web,
};

/// Prints "Usage: <name> <usage>" followed by the full help text to `file`.
pub fn usageAndHelpToFile(
    io: std.Io,
    file: std.Io.File,
    name: []const u8,
    comptime Id: type,
    comptime params: []const clap.Param(Id),
) !void {
    var buf: [512]u8 = undefined;
    var w = file.writerStreaming(io, &buf);
    try w.interface.print("{s} is an automated experimental workflow engine for VISA-controlled instruments. ({s})\n\n", .{ exe_name, version });
    try w.interface.print("Usage: {s} ", .{name});
    try clap.usage(&w.interface, Id, params);
    try w.interface.print("\n\n", .{});
    try clap.help(&w.interface, Id, params, .{});
    try w.interface.flush();
}

/// Diagnostic for CLI argument validation errors.
pub const CliDiagnostic = struct {
    pub const Error = error{
        MissingCommand,
        UnknownCommand,
        MissingAdapterDirectory,
        MissingRecipePath,
        MissingRunId,
    };

    /// The unrecognised token typed by the user (set for `UnknownCommand`).
    command: ?[]const u8 = null,
    /// The command whose arguments are being checked, for pointing to its help.
    subcommand: ?Command = null,

    pub fn write(self: *const CliDiagnostic, writer: *std.Io.Writer, err: Error) !void {
        try writer.writeAll(tty.error_prefix);
        switch (err) {
            error.MissingCommand => try writer.writeAll("missing command."),
            error.UnknownCommand => try writer.print("unknown command '{s}'.", .{self.command orelse "<unknown>"}),
            error.MissingAdapterDirectory => try writer.writeAll("missing required option '--adapter-dir' (or set adapter_dir in config.toml)."),
            error.MissingRecipePath => try writer.writeAll("missing required argument '<recipe>'."),
            error.MissingRunId => try writer.writeAll("missing required argument '<run>'."),
        }
        if (self.subcommand) |command| {
            try writer.print(" Run '{s} {s} --help' for usage.\n", .{ exe_name, @tagName(command) });
        } else {
            try writer.print(" Run '{s} --help' for usage.\n", .{exe_name});
        }
    }
};

/// Parser table for the root command: the positional is parsed as a raw string
/// so we can show the user what they typed before validating it.
pub const root_parsers = .{
    .path = clap.parsers.string,
    .command = clap.parsers.string,
};

/// Shared top-level CLI parameter definitions.
/// The positional is typed as a plain string; validation happens in root.zig.
pub const root_params = clap.parseParamsComptime(
    \\-h, --help           Display this help and exit.
    \\    --config <path>  Settings file (default: config.toml in operor's settings directory).
    \\<command>
    \\        Command to run:
++ " " ++ command_list ++ ".\n");

/// The commands, as the help lists them.
const command_list = list: {
    var list: []const u8 = "";
    for (@typeInfo(Command).@"enum".field_names, 0..) |name, i| list = list ++ (if (i > 0) ", " else "") ++ name;
    break :list list;
};

/// Small test-only argument iterator compatible with `clap.parseEx`.
pub const SliceArgIter = struct {
    items: []const []const u8,
    index: usize = 0,

    /// Returns the next argument from the fixed slice.
    pub fn next(self: *SliceArgIter) ?[]const u8 {
        if (self.index >= self.items.len) return null;
        const item = self.items[self.index];
        self.index += 1;
        return item;
    }
};

test "main returns help when command missing" {
    const gpa = std.testing.allocator;

    var iter = SliceArgIter{ .items = &.{} };
    var root = try clap.parseEx(clap.Help, &root_params, root_parsers, &iter, .{
        .allocator = gpa,
        .terminating_positional = 0,
    });
    defer root.deinit();

    try std.testing.expectEqual(@as(usize, 0), root.args.help);
    try std.testing.expectEqual(@as(?[]const u8, null), root.positionals[0]);
}
