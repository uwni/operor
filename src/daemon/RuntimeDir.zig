//! operord's runtime directory (docs/daemon.md, section 6.1). Only its
//! owner may use it, and a lock file makes sure that only one operord runs
//! at a time. The socket file in it belongs either to operord, which listens
//! on it itself and removes it when it exits, or to the service manager that
//! started operord (see `activation`).
const RuntimeDir = @This();

const std = @import("std");
const builtin = @import("builtin");
const protocol = @import("protocol");

const paths = protocol.paths;

/// Who creates the socket file and removes it.
pub const SocketOwner = enum {
    /// operord listens on the socket itself and removes it when it exits.
    operord,
    /// The service manager created the socket and listens on it while
    /// operord is not running; it stays when operord exits.
    service_manager,
};

dir: std.Io.Dir,
/// Locked while this process uses the directory.
lock_file: std.Io.File,
/// Owned.
socket_path: []u8,
socket_owner: SocketOwner,

/// Creates the directory at `path` if needed and takes its lock. Fails with
/// `error.AlreadyRunning` when another operord holds the lock, and with
/// `error.NotOwner` when the directory belongs to another user. When operord
/// owns the socket, fails with `error.SocketInUse` when something listens on
/// it already, such as another operord or the service manager, and removes a
/// socket file nobody listens on, which an operord that did not exit cleanly
/// left behind.
pub fn open(io: std.Io, gpa: std.mem.Allocator, path: []const u8, socket_owner: SocketOwner) !RuntimeDir {
    const socket_path = try paths.socketPath(gpa, path);
    errdefer gpa.free(socket_path);

    const dir = try std.Io.Dir.cwd().createDirPathOpen(io, path, .{
        .permissions = owner_only,
        // `setPermissions` needs it.
        .open_options = .{ .iterate = true },
    });
    errdefer dir.close(io);
    try restrictToOwner(io, dir);

    // Checked before taking the lock: connecting to a service manager's
    // socket makes it start an operord, which needs the lock.
    if (socket_owner == .operord) try ensureUnused(io, socket_path);

    const lock_file = try dir.createFile(io, paths.lock_name, .{ .truncate = false });
    errdefer lock_file.close(io);
    if (!try lock_file.tryLock(io, .exclusive)) return error.AlreadyRunning;

    if (socket_owner == .operord) dir.deleteFile(io, paths.socket_name) catch |err| switch (err) {
        error.FileNotFound => {},
        else => |e| return e,
    };
    return .{ .dir = dir, .lock_file = lock_file, .socket_path = socket_path, .socket_owner = socket_owner };
}

/// Listens on the socket, which operord owns.
pub fn listen(runtime_dir: *const RuntimeDir, io: std.Io) !std.Io.net.Server {
    std.debug.assert(runtime_dir.socket_owner == .operord);
    const address = try std.Io.net.UnixAddress.init(runtime_dir.socket_path);
    return address.listen(io, .{});
}

/// Removes the socket if operord owns it, and releases the lock.
pub fn close(runtime_dir: *RuntimeDir, io: std.Io, gpa: std.mem.Allocator) void {
    if (runtime_dir.socket_owner == .operord) runtime_dir.dir.deleteFile(io, paths.socket_name) catch {};
    runtime_dir.lock_file.unlock(io);
    runtime_dir.lock_file.close(io);
    runtime_dir.dir.close(io);
    gpa.free(runtime_dir.socket_path);
    runtime_dir.* = undefined;
}

const owner_only: std.Io.File.Permissions = if (builtin.os.tag == .windows) .default_dir else .fromMode(0o700);

/// Anyone who can write to the directory could replace the socket and talk
/// to clients in operord's place, so it must be ours and private. Only the
/// owner may change its permissions, which makes this the ownership check
/// too. On Windows the default location is already private to the user.
fn restrictToOwner(io: std.Io, dir: std.Io.Dir) !void {
    if (builtin.os.tag == .windows) return;
    dir.setPermissions(io, owner_only) catch |err| switch (err) {
        error.AccessDenied, error.PermissionDenied => return error.NotOwner,
        else => |e| return e,
    };
}

/// Fails with `error.SocketInUse` when something accepts connections on the
/// socket.
fn ensureUnused(io: std.Io, socket_path: []const u8) !void {
    const address = try std.Io.net.UnixAddress.init(socket_path);
    const stream = address.connect(io) catch |err| switch (err) {
        // No socket, or one that nobody listens on.
        error.FileNotFound, error.ConnectionRefused => return,
        else => |e| return e,
    };
    stream.close(io);
    return error.SocketInUse;
}

const testing = std.testing;

fn tmpPath(tmp: *testing.TmpDir, sub_path: []const u8) ![]u8 {
    const base = try tmp.dir.realPathFileAlloc(testing.io, ".", testing.allocator);
    defer testing.allocator.free(base);
    return std.fs.path.join(testing.allocator, &.{ base, sub_path });
}

test "a second operord cannot take the directory" {
    const gpa = testing.allocator;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmpPath(&tmp, "run");
    defer gpa.free(path);

    var first: RuntimeDir = try .open(io, gpa, path, .operord);
    // A socket file nobody listens on is removed.
    const stale = try first.dir.createFile(io, paths.socket_name, .{});
    stale.close(io);
    first.close(io, gpa);

    first = try .open(io, gpa, path, .operord);
    defer first.close(io, gpa);
    try testing.expectError(error.FileNotFound, first.dir.statFile(io, paths.socket_name, .{}));
    try testing.expectError(error.AlreadyRunning, RuntimeDir.open(io, gpa, path, .operord));

    if (builtin.os.tag != .windows) {
        const stat = try first.dir.stat(io);
        try testing.expectEqual(@as(std.posix.mode_t, 0o700), stat.permissions.toMode() & 0o777);
    }
}

test "a socket that the service manager listens on is left alone" {
    const gpa = testing.allocator;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmpPath(&tmp, "run");
    defer gpa.free(path);

    // The service manager's socket.
    try tmp.dir.createDir(io, "run", .default_dir);
    const socket_path = try paths.socketPath(gpa, path);
    defer gpa.free(socket_path);
    const address = try std.Io.net.UnixAddress.init(socket_path);
    var service_manager = try address.listen(io, .{});
    defer service_manager.deinit(io);

    // operord started by hand must not take it over.
    try testing.expectError(error.SocketInUse, RuntimeDir.open(io, gpa, path, .operord));
    // operord started by the service manager uses it, and leaves it in place.
    var activated: RuntimeDir = try .open(io, gpa, path, .service_manager);
    activated.close(io, gpa);
    _ = try tmp.dir.statFile(io, "run" ++ std.fs.path.sep_str ++ paths.socket_name, .{});
}
