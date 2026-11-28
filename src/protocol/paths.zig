//! Where operord keeps its files (docs/daemon/protocol.md, section 5.1): the
//! socket and the lock file in the runtime directory, its log and the runs'
//! records in directories that persist.
const std = @import("std");
const builtin = @import("builtin");
const known_folders = @import("known_folders");
const Config = @import("Config.zig");

pub const socket_name = "operord.sock";
pub const lock_name = "operord.lock";
pub const log_name = "operord.log";

/// Environment variable that overrides the runtime directory, for example in
/// tests or when the default path is too long for a socket. Must be an
/// absolute path.
pub const runtime_dir_env = "OPEROR_RUNTIME_DIR";

/// Connects to the socket at `socket_path`, or returns null when nothing
/// accepts connections on it: there is no socket, or nobody listens on it.
pub fn connectSocket(io: std.Io, socket_path: []const u8) !?std.Io.net.Stream {
    const address = try std.Io.net.UnixAddress.init(socket_path);
    return address.connect(io) catch |err| switch (err) {
        error.FileNotFound, error.ConnectionRefused => null,
        else => |e| e,
    };
}

/// What to tell the user about `error.RelativePath`; takes the variable's name.
pub const relative_path_message = "{s} must be an absolute path";
/// What to tell the user about `error.NameTooLong` from `socketPath`; takes
/// the runtime directory.
pub const socket_path_too_long_message = "the socket path in '{s}' is too long; set " ++ runtime_dir_env ++ " to a shorter directory";

/// Environment variable that overrides where operord keeps its log and the
/// runs' records: the log goes into this directory, the records into its
/// `runs` subdirectory. Tests use it to keep them out of the user's files.
/// Must be an absolute path.
pub const state_dir_env = "OPEROR_STATE_DIR";

/// Longest path a Unix socket address can hold on this platform.
pub const max_socket_path_len = if (builtin.os.tag == .windows)
    std.Io.net.UnixAddress.max_len
else
    @sizeOf(@FieldType(std.posix.sockaddr.un, "path")) - 1;

/// Returns the directory that holds operord's socket and lock file:
/// `$OPEROR_RUNTIME_DIR` if set, otherwise `config.runtime_dir`, otherwise
/// `operor` in the platform's runtime directory (`~/Library/Application Support`
/// on macOS, `$XDG_RUNTIME_DIR` on Linux, `%LOCALAPPDATA%` on Windows). On Linux
/// without `XDG_RUNTIME_DIR` it is `/tmp/operor-<uid>`. Caller owns the result.
pub fn runtimeDir(io: std.Io, allocator: std.mem.Allocator, environ: *const std.process.Environ.Map, config: *const Config) ![]u8 {
    if (try override(environ, runtime_dir_env)) |dir| return allocator.dupe(u8, dir);
    if (config.runtime_dir) |dir| return allocator.dupe(u8, dir);
    // known-folders maps `runtime` to `%LOCALAPPDATA%\Temp` on Windows, which
    // Disk Cleanup may empty; the socket of a long-running daemon must not
    // disappear, so Windows uses the application data folder itself.
    const folder: known_folders.KnownFolder = if (builtin.os.tag == .windows) .local_configuration else .runtime;
    if (try known_folders.getPath(io, allocator, environ, folder)) |base| {
        defer allocator.free(base);
        return std.Io.Dir.path.join(allocator, &.{ base, "operor" });
    }
    if (builtin.os.tag == .windows) return error.RuntimeDirUnavailable;
    const uid = if (builtin.os.tag == .linux) std.os.linux.getuid() else std.c.getuid();
    return allocator.print("/tmp/operor-{d}", .{uid});
}

/// Returns the directory of operord's log file: `$OPEROR_STATE_DIR` if set,
/// otherwise `config.state_dir`, otherwise `operor` in `~/Library/Logs` on
/// macOS, in `$XDG_STATE_HOME` (`~/.local/state` by default) on Linux, and in
/// `%LOCALAPPDATA%` on Windows. Caller owns the result.
pub fn logDir(io: std.Io, allocator: std.mem.Allocator, environ: *const std.process.Environ.Map, config: *const Config) ![]u8 {
    if (try override(environ, state_dir_env)) |dir| return allocator.dupe(u8, dir);
    if (config.state_dir) |dir| return allocator.dupe(u8, dir);
    // known-folders puts logs into `%LOCALAPPDATA%\Temp` on Windows, which
    // Disk Cleanup may empty.
    return platformDir(io, allocator, environ, if (builtin.os.tag == .windows) .local_configuration else .logs, "operor");
}

/// Returns the directory that holds a subdirectory for each run's record:
/// `runs` in `$OPEROR_STATE_DIR` if set, otherwise in `config.state_dir`,
/// otherwise `operor/runs` in `~/Library/Application Support` on macOS, in
/// `$XDG_STATE_HOME` (`~/.local/state` by default) on Linux, and in
/// `%LOCALAPPDATA%` on Windows. Caller owns the result.
pub fn runsDir(io: std.Io, allocator: std.mem.Allocator, environ: *const std.process.Environ.Map, config: *const Config) ![]u8 {
    if (try override(environ, state_dir_env)) |dir| return std.Io.Dir.path.join(allocator, &.{ dir, "runs" });
    if (config.state_dir) |dir| return std.Io.Dir.path.join(allocator, &.{ dir, "runs" });
    // Run records are history, which XDG puts into the state directory;
    // known-folders calls it `logs`.
    const folder: known_folders.KnownFolder = switch (builtin.os.tag) {
        .windows => .local_configuration,
        .macos => .data,
        else => .logs,
    };
    return platformDir(io, allocator, environ, folder, "operor" ++ std.Io.Dir.path.sep_str ++ "runs");
}

/// The directory the environment variable `name` names, if it is set. It
/// must be absolute: operord and its clients do not share a working
/// directory, so a relative path would mean different directories to them.
fn override(environ: *const std.process.Environ.Map, name: []const u8) error{RelativePath}!?[]const u8 {
    const dir = environ.get(name) orelse return null;
    if (dir.len == 0) return null;
    if (!std.Io.Dir.path.isAbsolute(dir)) return error.RelativePath;
    return dir;
}

fn platformDir(
    io: std.Io,
    allocator: std.mem.Allocator,
    environ: *const std.process.Environ.Map,
    folder: known_folders.KnownFolder,
    sub_path: []const u8,
) ![]u8 {
    const base = try known_folders.getPath(io, allocator, environ, folder) orelse return error.StateDirUnavailable;
    defer allocator.free(base);
    return std.Io.Dir.path.join(allocator, &.{ base, sub_path });
}

/// Returns the path of operord's socket in `runtime_dir`. Fails with
/// `error.NameTooLong` when it does not fit in a socket address.
pub fn socketPath(allocator: std.mem.Allocator, runtime_dir: []const u8) ![]u8 {
    const path = try std.Io.Dir.path.join(allocator, &.{ runtime_dir, socket_name });
    if (path.len > max_socket_path_len) {
        allocator.free(path);
        return error.NameTooLong;
    }
    return path;
}

test "the environment overrides the runtime directory" {
    const gpa = std.testing.allocator;
    var environ: std.process.Environ.Map = .init(gpa);
    defer environ.deinit();
    const config: Config = .{ .runtime_dir = "/cfg/operor" };

    const from_cfg = try runtimeDir(std.testing.io, gpa, &environ, &config);
    defer gpa.free(from_cfg);
    try std.testing.expectEqualStrings("/cfg/operor", from_cfg);

    try environ.put(runtime_dir_env, "/run/operor-test");
    const dir = try runtimeDir(std.testing.io, gpa, &environ, &config);
    defer gpa.free(dir);
    try std.testing.expectEqualStrings("/run/operor-test", dir);
}

test "the environment overrides where the log and the run records go" {
    const gpa = std.testing.allocator;
    var environ: std.process.Environ.Map = .init(gpa);
    defer environ.deinit();
    const config: Config = .{ .state_dir = "/cfg/state" };

    const cfg_log = try logDir(std.testing.io, gpa, &environ, &config);
    defer gpa.free(cfg_log);
    try std.testing.expectEqualStrings("/cfg/state", cfg_log);
    const cfg_runs = try runsDir(std.testing.io, gpa, &environ, &config);
    defer gpa.free(cfg_runs);
    try std.testing.expectEqualStrings("/cfg/state" ++ std.Io.Dir.path.sep_str ++ "runs", cfg_runs);

    try environ.put(state_dir_env, "/var/operor-test");

    const log_dir = try logDir(std.testing.io, gpa, &environ, &config);
    defer gpa.free(log_dir);
    try std.testing.expectEqualStrings("/var/operor-test", log_dir);
    const runs_dir = try runsDir(std.testing.io, gpa, &environ, &config);
    defer gpa.free(runs_dir);
    try std.testing.expectEqualStrings("/var/operor-test" ++ std.Io.Dir.path.sep_str ++ "runs", runs_dir);
}

test "directories in the environment must be absolute" {
    const gpa = std.testing.allocator;
    var environ: std.process.Environ.Map = .init(gpa);
    defer environ.deinit();
    const empty: Config = .{};
    try environ.put(runtime_dir_env, "rt");
    try environ.put(state_dir_env, "state");
    try std.testing.expectError(error.RelativePath, runtimeDir(std.testing.io, gpa, &environ, &empty));
    try std.testing.expectError(error.RelativePath, logDir(std.testing.io, gpa, &environ, &empty));
    try std.testing.expectError(error.RelativePath, runsDir(std.testing.io, gpa, &environ, &empty));
}

test "socket paths that do not fit in a socket address are rejected" {
    const gpa = std.testing.allocator;
    const long_dir = "/" ++ @as([max_socket_path_len]u8, @splat('d'));
    try std.testing.expectError(error.NameTooLong, socketPath(gpa, long_dir));

    const path = try socketPath(gpa, "/run/operor");
    defer gpa.free(path);
    try std.testing.expectEqualStrings("/run/operor" ++ std.Io.Dir.path.sep_str ++ socket_name, path);
}
