//! Registers operord with the platform's service manager, which then starts
//! it when a client connects (docs/daemon/process.md, section 6.2): a socket
//! unit and a service unit of the user's systemd instance on Linux, a launch
//! agent on macOS. operord never puts itself into the background; the service
//! manager runs it without a terminal, starts it again on demand after it
//! exited, and stops it with the user's session. Windows has no service
//! manager for Unix sockets; there `operor` starts operord itself.
const std = @import("std");
const builtin = @import("builtin");
const known_folders = @import("known_folders");
const protocol = @import("protocol");
const operor = @import("operor");
const Context = @import("Context.zig");
const args_mod = @import("args.zig");
const daemon_client = @import("daemon_client.zig");

const paths = protocol.paths;
const daemon_name = args_mod.daemon_exe_name;

/// What a service definition says, with absolute paths.
pub const Definition = struct {
    /// The operord executable.
    program: []const u8,
    /// Optional settings file passed via `--config`.
    config_path: ?[]const u8 = null,
    /// The socket clients connect to.
    socket_path: []const u8,
    /// Environment variables that operord must see as the clients do.
    environment: []const Variable,

    pub const Variable = struct {
        name: []const u8,
        value: []const u8,
    };
};

/// A socket unit and a service unit of the user's systemd instance.
pub const systemd = struct {
    pub const socket_unit = daemon_name ++ ".socket";
    pub const service_unit = daemon_name ++ ".service";

    pub fn writeSocketUnit(w: *std.Io.Writer, definition: Definition) std.Io.Writer.Error!void {
        try w.writeAll(
            \\[Unit]
            \\Description=Socket of operord, the daemon of operor
            \\
            \\[Socket]
            \\ListenStream=
        );
        try writeUnitText(w, definition.socket_path);
        try w.writeAll(
            \\
            \\SocketMode=0600
            \\DirectoryMode=0700
            \\
            \\[Install]
            \\WantedBy=sockets.target
            \\
        );
    }

    pub fn writeServiceUnit(w: *std.Io.Writer, definition: Definition) std.Io.Writer.Error!void {
        try w.writeAll(
            \\[Unit]
            \\Description=operord, the daemon of operor
            \\Requires=
        ++ socket_unit ++
            \\
            \\
            \\[Service]
            \\ExecStart=
        );
        try writeQuoted(w, &.{definition.program});
        if (definition.config_path) |cfg_path| {
            try w.writeAll(" --config ");
            try writeQuoted(w, &.{cfg_path});
        }
        try w.writeByte('\n');
        for (definition.environment) |variable| {
            try w.writeAll("Environment=");
            try writeQuoted(w, &.{ variable.name, "=", variable.value });
            try w.writeByte('\n');
        }
    }

    /// `%` starts a specifier in unit files.
    fn writeUnitText(w: *std.Io.Writer, text: []const u8) std.Io.Writer.Error!void {
        for (text) |c| {
            if (c == '%') try w.writeByte('%');
            try w.writeByte(c);
        }
    }

    /// One word of a command line or one assignment, which may contain
    /// spaces, from `parts`.
    fn writeQuoted(w: *std.Io.Writer, parts: []const []const u8) std.Io.Writer.Error!void {
        try w.writeByte('"');
        for (parts) |part| for (part) |c| {
            switch (c) {
                '"', '\\' => try w.writeByte('\\'),
                '%' => try w.writeByte('%'),
                else => {},
            }
            try w.writeByte(c);
        };
        try w.writeByte('"');
    }
};

/// A launch agent: a job in the user's launchd domain.
pub const launchd = struct {
    pub const label = "io.github.uwni." ++ daemon_name;
    /// How long launchd lets operord shut down before it kills it; launchd's
    /// default, 20 s, is shorter than operord may need.
    const exit_timeout_s = operor.daemon.Server.exit_timeout.toSeconds();

    pub fn writePropertyList(w: *std.Io.Writer, definition: Definition) std.Io.Writer.Error!void {
        try w.writeAll(
            \\<?xml version="1.0" encoding="UTF-8"?>
            \\<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
            \\<plist version="1.0">
            \\<dict>
            \\  <key>Label</key>
            \\  <string>
        ++ label ++
            \\</string>
            \\  <key>ProgramArguments</key>
            \\  <array>
            \\    <string>
        );
        try writeXmlText(w, definition.program);
        try w.writeAll("</string>\n");
        if (definition.config_path) |cfg_path| {
            try w.writeAll("    <string>--config</string>\n    <string>");
            try writeXmlText(w, cfg_path);
            try w.writeAll("</string>\n");
        }
        try w.writeAll(
            \\  </array>
            \\  <key>Sockets</key>
            \\  <dict>
            \\    <key>
        ++ operor.daemon.activation.launchd_socket_name ++
            \\</key>
            \\    <dict>
            \\      <key>SockPathName</key>
            \\      <string>
        );
        try writeXmlText(w, definition.socket_path);
        try w.writeAll(
            \\</string>
            \\      <key>SockPathMode</key>
            \\      <integer>384</integer>
            \\    </dict>
            \\  </dict>
            \\  <key>ExitTimeOut</key>
            \\  <integer>
        ++ std.fmt.comptimePrint("{d}", .{exit_timeout_s}) ++
            \\</integer>
            \\  <key>ProcessType</key>
            \\  <string>Interactive</string>
            \\
        );
        if (definition.environment.len > 0) {
            try w.writeAll("  <key>EnvironmentVariables</key>\n  <dict>\n");
            for (definition.environment) |variable| {
                try w.writeAll("    <key>");
                try writeXmlText(w, variable.name);
                try w.writeAll("</key>\n    <string>");
                try writeXmlText(w, variable.value);
                try w.writeAll("</string>\n");
            }
            try w.writeAll("  </dict>\n");
        }
        try w.writeAll("</dict>\n</plist>\n");
    }

    fn writeXmlText(w: *std.Io.Writer, text: []const u8) std.Io.Writer.Error!void {
        for (text) |c| switch (c) {
            '&' => try w.writeAll("&amp;"),
            '<' => try w.writeAll("&lt;"),
            '>' => try w.writeAll("&gt;"),
            else => try w.writeByte(c),
        };
    }

    fn domain(buffer: []u8) []const u8 {
        return std.mem.print(buffer, "gui/{d}", .{std.c.getuid()}) catch unreachable;
    }
};

/// Writes the service definition for the operord next to this operor and
/// has the service manager listen on operord's socket. Problems are printed,
/// followed by `error.Diagnosed`.
pub fn install(ctx: *const Context) !void {
    const gpa = ctx.allocator;
    const io = ctx.io;
    const environ = ctx.environ;
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return notNeeded(io);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const location: daemon_client.Location = try .init(ctx);
    defer location.deinit(gpa);
    if (builtin.os.tag == .linux and ctx.config().runtime_dir == null and environ.get(paths.runtime_dir_env) == null and environ.get("XDG_RUNTIME_DIR") == null)
        return daemon_client.printError(io, "XDG_RUNTIME_DIR is not set; run this in your login session", .{});
    const definition: Definition = .{
        .program = try installedDaemon(arena, io),
        .config_path = if (ctx.settings.given) ctx.settings.path else null,
        .socket_path = location.socket_path,
        .environment = try environment(arena, environ),
    };

    if (comptime builtin.os.tag == .linux) {
        try @import("service/linux_priority.zig").configure(arena, io, definition.program);
    }

    try stopRunning(gpa, io, location);
    unload(gpa, io);

    var text: std.Io.Writer.Allocating = .init(arena);
    switch (builtin.os.tag) {
        .linux => {
            const dir = try unitDir(arena, io, environ);
            try systemd.writeSocketUnit(&text.writer, definition);
            try writeFile(io, dir, systemd.socket_unit, text.written());
            text.clearRetainingCapacity();
            try systemd.writeServiceUnit(&text.writer, definition);
            try writeFile(io, dir, systemd.service_unit, text.written());
            try runTool(gpa, io, &.{ "systemctl", "--user", "daemon-reload" });
            try runTool(gpa, io, &.{ "systemctl", "--user", "enable", "--now", systemd.socket_unit });
            try printOut(io, "systemd starts {s} when a client connects ({s}{c}{s}, {s})\n", .{ daemon_name, dir, std.Io.Dir.path.sep, systemd.socket_unit, systemd.service_unit });
        },
        .macos => {
            // launchd creates the socket, but not the directory it is in,
            // which must be private (see RuntimeDir).
            var runtime_dir = try std.Io.Dir.cwd().createDirPathOpen(io, location.runtime_dir, .{ .permissions = .fromMode(0o700) });
            runtime_dir.close(io);
            const dir = try agentDir(arena, io, environ);
            try launchd.writePropertyList(&text.writer, definition);
            const file_name = launchd.label ++ ".plist";
            try writeFile(io, dir, file_name, text.written());
            var buffer: [32]u8 = undefined;
            const plist = try std.Io.Dir.path.join(arena, &.{ dir, file_name });
            try runTool(gpa, io, &.{ "launchctl", "bootstrap", launchd.domain(&buffer), plist });
            try printOut(io, "launchd starts {s} when a client connects ({s})\n", .{ daemon_name, plist });
        },
        else => unreachable,
    }
    try checkStarts(ctx, location);
}

/// Connects once, which makes the service manager start operord, so that a
/// broken definition shows now. launchd sets up the socket after `launchctl`
/// has returned, so the connection may have to wait for it.
fn checkStarts(ctx: *const Context, location: daemon_client.Location) !void {
    const gpa = ctx.allocator;
    const io = ctx.io;
    var client = try daemon_client.connectStarting(ctx, location);
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    switch (try client.call(arena.allocator(), .@"daemon.status", .{})) {
        .result => |status| try printOut(io, "{s} {s} is running (pid {d})\n", .{ daemon_name, status.version, status.pid }),
        .failure => |failure| return daemon_client.reportFailure(io, failure),
    }
}

/// Removes the service definition, after stopping operord. Problems are
/// printed, followed by `error.Diagnosed`.
pub fn uninstall(ctx: *const Context) !void {
    const gpa = ctx.allocator;
    const io = ctx.io;
    const environ = ctx.environ;
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return notNeeded(io);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const location: daemon_client.Location = try .init(ctx);
    defer location.deinit(gpa);
    try stopRunning(gpa, io, location);
    unload(gpa, io);
    const dir = switch (builtin.os.tag) {
        .linux => try unitDir(arena, io, environ),
        .macos => try agentDir(arena, io, environ),
        else => unreachable,
    };
    const files: []const []const u8 = switch (builtin.os.tag) {
        .linux => &.{ systemd.socket_unit, systemd.service_unit },
        .macos => &.{launchd.label ++ ".plist"},
        else => unreachable,
    };
    for (files) |file_name| {
        const file_path = try std.Io.Dir.path.join(arena, &.{ dir, file_name });
        std.Io.Dir.deleteFileAbsolute(io, file_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => |e| return e,
        };
    }
    if (builtin.os.tag == .linux) try runTool(gpa, io, &.{ "systemctl", "--user", "daemon-reload" });
    try printOut(io, "{s} is no longer started by the service manager\n", .{daemon_name});
}

/// The operord installed with this operor.
fn installedDaemon(arena: std.mem.Allocator, io: std.Io) ![]const u8 {
    const exe_dir = try std.process.executableDirPathAlloc(io, arena);
    const program = try std.Io.Dir.path.join(arena, &.{ exe_dir, daemon_name });
    std.Io.Dir.accessAbsolute(io, program, .{}) catch
        return daemon_client.printError(io, "{s} is not next to this {s} ('{s}')", .{ daemon_name, args_mod.exe_name, program });
    return program;
}

/// The directory settings of this environment, which the service must see.
fn environment(arena: std.mem.Allocator, environ: *const std.process.Environ.Map) ![]const Definition.Variable {
    var variables: std.ArrayList(Definition.Variable) = .empty;
    for ([_][]const u8{ paths.runtime_dir_env, paths.state_dir_env }) |name| {
        const value = environ.get(name) orelse continue;
        if (value.len == 0) continue;
        try variables.append(arena, .{ .name = name, .value = value });
    }
    return variables.items;
}

/// A running operord is stopped, so that the service manager can take over
/// its socket; one with runs in progress is left alone.
fn stopRunning(gpa: std.mem.Allocator, io: std.Io, location: daemon_client.Location) !void {
    var client = daemon_client.connectExisting(gpa, io, location) catch |err| switch (err) {
        error.NotRunning => return,
        else => |e| return e,
    };
    defer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    switch (try client.call(arena.allocator(), .@"daemon.shutdown", .{})) {
        .result => {},
        .failure => |failure| {
            if (failure.code != .run_active) return daemon_client.reportFailure(io, failure);
            return daemon_client.printError(io, "{s} has runs in progress; try again when they have finished", .{daemon_name});
        },
    }
    try daemon_client.awaitExit(gpa, io, location);
}

/// Stops the service manager from listening for operord. Says nothing when
/// it was not doing so.
fn unload(gpa: std.mem.Allocator, io: std.Io) void {
    switch (builtin.os.tag) {
        .linux => runToolQuietly(gpa, io, &.{ "systemctl", "--user", "disable", "--now", systemd.socket_unit, systemd.service_unit }),
        .macos => {
            var buffer: [64]u8 = undefined;
            const target = std.mem.print(&buffer, "gui/{d}/" ++ launchd.label, .{std.c.getuid()}) catch unreachable;
            runToolQuietly(gpa, io, &.{ "launchctl", "bootout", target });
        },
        else => {},
    }
}

fn unitDir(arena: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map) ![]const u8 {
    const config = try known_folders.getPath(io, arena, environ, .local_configuration) orelse
        return daemon_client.printError(io, "cannot find the configuration directory (XDG_CONFIG_HOME, HOME)", .{});
    return std.Io.Dir.path.join(arena, &.{ config, "systemd", "user" });
}

fn agentDir(arena: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map) ![]const u8 {
    const home = try known_folders.getPath(io, arena, environ, .home) orelse
        return daemon_client.printError(io, "cannot find the home directory (HOME)", .{});
    return std.Io.Dir.path.join(arena, &.{ home, "Library", "LaunchAgents" });
}

/// Replaces the file as a whole, creating the directory if needed.
fn writeFile(io: std.Io, dir_path: []const u8, file_name: []const u8, contents: []const u8) !void {
    var dir = try std.Io.Dir.cwd().createDirPathOpen(io, dir_path, .{});
    defer dir.close(io);
    var file = try dir.createFileAtomic(io, file_name, .{ .replace = true });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, contents);
    try file.replace(io);
}

/// Runs a tool of the service manager. Its errors are printed, followed by
/// `error.Diagnosed`.
fn runTool(gpa: std.mem.Allocator, io: std.Io, argv: []const []const u8) !void {
    const result = std.process.run(gpa, io, .{ .argv = argv }) catch |err|
        return daemon_client.printError(io, "cannot run '{s}': {t}", .{ argv[0], err });
    defer gpa.free(result.stdout);
    defer gpa.free(result.stderr);
    if (result.term == .exited and result.term.exited == 0) return;
    return daemon_client.printError(io, "'{s} {s}' failed: {s}", .{ argv[0], argv[1], std.mem.trim(u8, result.stderr, " \n") });
}

fn runToolQuietly(gpa: std.mem.Allocator, io: std.Io, argv: []const []const u8) void {
    const result = std.process.run(gpa, io, .{ .argv = argv }) catch return;
    gpa.free(result.stdout);
    gpa.free(result.stderr);
}

fn notNeeded(io: std.Io) !void {
    try printOut(io, "Nothing to install: on this system {s} starts {s} itself when needed.\n", .{ args_mod.exe_name, daemon_name });
}

fn printOut(io: std.Io, comptime format: []const u8, args: anytype) !void {
    var buffer: [512]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    try stdout.interface.print(format, args);
    try stdout.interface.flush();
}

test "systemd units quote paths and escape specifiers" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    const definition: Definition = .{
        .program = "/opt/my tools/operord",
        .config_path = "/etc/operor lab/config.toml",
        .socket_path = "/run/user/1000/operor/operord.sock",
        .environment = &.{.{ .name = "OPEROR_STATE_DIR", .value = "/data/100%" }},
    };
    try systemd.writeSocketUnit(&out.writer, definition);
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\nListenStream=/run/user/1000/operor/operord.sock\nSocketMode=0600\n"));
    out.clearRetainingCapacity();
    try systemd.writeServiceUnit(&out.writer, definition);
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\nExecStart=\"/opt/my tools/operord\" --config \"/etc/operor lab/config.toml\"\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\nEnvironment=\"OPEROR_STATE_DIR=/data/100%%\"\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "\nRequires=operord.socket\n"));
}

test "launch agents name the socket operord takes over" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try launchd.writePropertyList(&out.writer, .{
        .program = "/Users/a&b/bin/operord",
        .config_path = "/Users/a&b/config.toml",
        .socket_path = "/Users/a&b/Library/Application Support/operor/operord.sock",
        .environment = &.{},
    });
    const text = out.written();
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, "<string>/Users/a&amp;b/bin/operord</string>"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, "<string>--config</string>\n    <string>/Users/a&amp;b/config.toml</string>"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, "<key>Listeners</key>"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, "<key>ProcessType</key>\n  <string>Interactive</string>"));
    try std.testing.expect(std.mem.containsAtLeast(u8, text, 1, "<string>/Users/a&amp;b/Library/Application Support/operor/operord.sock</string>"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, text, 1, "EnvironmentVariables"));
}
