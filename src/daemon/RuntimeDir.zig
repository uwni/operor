//! operord's runtime directory (docs/daemon.md, section 6.1). Only its
//! owner may use it, and a lock file makes sure that only one operord runs
//! at a time.
const RuntimeDir = @This();

const std = @import("std");
const builtin = @import("builtin");
const protocol = @import("protocol");

const paths = protocol.paths;

dir: std.Io.Dir,
/// Locked while this process uses the directory.
lock_file: std.Io.File,
/// Owned.
socket_path: []u8,

/// Creates the directory at `path` if needed and takes its lock. Fails with
/// `error.AlreadyRunning` when another operord holds the lock, and with
/// `error.NotOwner` when the directory belongs to another user. A socket
/// left behind by an operord that did not exit cleanly is removed.
pub fn open(io: std.Io, gpa: std.mem.Allocator, path: []const u8) !RuntimeDir {
    const socket_path = try paths.socketPath(gpa, path);
    errdefer gpa.free(socket_path);

    const dir = try std.Io.Dir.cwd().createDirPathOpen(io, path, .{
        .permissions = owner_only,
        // `setPermissions` needs it.
        .open_options = .{ .iterate = true },
    });
    errdefer dir.close(io);
    try restrictToOwner(io, dir);

    const lock_file = try dir.createFile(io, paths.lock_name, .{ .truncate = false });
    errdefer lock_file.close(io);
    if (!try lock_file.tryLock(io, .exclusive)) return error.AlreadyRunning;

    // The lock guarantees that no other operord uses the socket.
    dir.deleteFile(io, paths.socket_name) catch |err| switch (err) {
        error.FileNotFound => {},
        else => |e| return e,
    };
    return .{ .dir = dir, .lock_file = lock_file, .socket_path = socket_path };
}

/// Removes the socket and releases the lock.
pub fn close(runtime_dir: *RuntimeDir, io: std.Io, gpa: std.mem.Allocator) void {
    runtime_dir.dir.deleteFile(io, paths.socket_name) catch {};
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

test "a second operord cannot take the directory" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", gpa);
    defer gpa.free(base);
    const path = try std.fs.path.join(gpa, &.{ base, "run" });
    defer gpa.free(path);

    var first: RuntimeDir = try .open(io, gpa, path);
    // A socket file left behind is removed.
    const stale = try first.dir.createFile(io, paths.socket_name, .{});
    stale.close(io);
    first.close(io, gpa);

    first = try .open(io, gpa, path);
    defer first.close(io, gpa);
    try std.testing.expectError(error.FileNotFound, first.dir.statFile(io, paths.socket_name, .{}));
    try std.testing.expectError(error.AlreadyRunning, RuntimeDir.open(io, gpa, path));

    if (builtin.os.tag != .windows) {
        const stat = try first.dir.stat(io);
        try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), stat.permissions.toMode() & 0o777);
    }
}
