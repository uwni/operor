//! Resolves the OS username and privilege status of a Unix domain socket peer
//! (using `getpeereid` on macOS/BSD and `SO_PEERCRED` on Linux, plus
//! `getpwuid_r`). Falls back safely to an empty `Peer` on unsupported
//! platforms or when lookup fails.
const std = @import("std");
const builtin = @import("builtin");

pub const Peer = struct {
    /// OS username of the connecting process, owned by the allocator passed to
    /// `resolve`, or null when unavailable.
    username: ?[]u8 = null,
    /// True when the peer is root (uid 0) or the same user running operord.
    is_admin: bool = false,

    pub fn deinit(self: *Peer, allocator: std.mem.Allocator) void {
        if (self.username) |u| allocator.free(u);
        self.* = .{};
    }
};

/// Resolves the OS peer identity for an accepted Unix domain socket `stream`.
pub fn resolve(allocator: std.mem.Allocator, stream: std.Io.net.Stream) Peer {
    const uid = peerUid(stream.socket.handle) orelse return .{};
    const is_admin = isAdminUid(uid);
    const username = usernameForUid(allocator, uid) catch null;
    return .{ .username = username, .is_admin = is_admin };
}

/// Resolves the OS username of the current process (for standalone `operor run`),
/// or null if unavailable.
pub fn currentUsername(allocator: std.mem.Allocator) ?[]u8 {
    return switch (builtin.os.tag) {
        .macos, .freebsd, .openbsd, .netbsd, .dragonfly, .linux => usernameForUid(allocator, currentUid()) catch null,
        else => null,
    };
}

fn currentUid() std.c.uid_t {
    return switch (builtin.os.tag) {
        .linux => std.os.linux.geteuid(),
        .macos, .freebsd, .openbsd, .netbsd, .dragonfly => std.c.geteuid(),
        else => 0,
    };
}

fn isAdminUid(uid: std.c.uid_t) bool {
    return uid == 0 or uid == currentUid();
}

const has_getpeereid = switch (builtin.os.tag) {
    .macos, .freebsd, .openbsd, .netbsd, .dragonfly => true,
    else => false,
};

extern "c" fn getpeereid(fd: std.c.fd_t, euid: *std.c.uid_t, egid: *std.c.gid_t) c_int;

fn peerUid(handle: std.Io.net.Socket.Handle) ?std.c.uid_t {
    if (comptime has_getpeereid) {
        var euid: std.c.uid_t = 0;
        var egid: std.c.gid_t = 0;
        if (getpeereid(handle, &euid, &egid) == 0) return euid;
        return null;
    } else if (comptime builtin.os.tag == .linux) {
        const Ucred = extern struct {
            pid: std.c.pid_t,
            uid: std.c.uid_t,
            gid: std.c.gid_t,
        };
        var cred: Ucred = undefined;
        var len: std.c.socklen_t = @sizeOf(Ucred);
        if (std.c.getsockopt(handle, std.posix.SOL.SOCKET, std.os.linux.SO.PEERCRED, @ptrCast(&cred), &len) == 0 and len == @sizeOf(Ucred)) {
            return cred.uid;
        }
        return null;
    } else {
        return null;
    }
}

/// Thread-safe lookup of the OS username for `uid` via `getpwuid_r`.
pub fn usernameForUid(allocator: std.mem.Allocator, uid: std.c.uid_t) !?[]u8 {
    if (comptime !has_getpeereid and builtin.os.tag != .linux) return null;
    var pwd: std.c.passwd = undefined;
    var result: ?*std.c.passwd = null;
    var stack_buf: [1024]u8 = undefined;
    if (std.c.getpwuid_r(uid, &pwd, &stack_buf, stack_buf.len, &result) == 0) {
        if (result) |entry| {
            if (entry.name) |c_name| {
                const slice = std.mem.span(c_name);
                if (slice.len > 0) return try allocator.dupe(u8, slice);
            }
        }
        return null;
    }
    // Retry once with a larger heap buffer if the entry did not fit in 1 KiB.
    const big_buf = try allocator.alloc(u8, 16 * 1024);
    defer allocator.free(big_buf);
    result = null;
    if (std.c.getpwuid_r(uid, &pwd, big_buf.ptr, big_buf.len, &result) == 0) {
        if (result) |entry| {
            if (entry.name) |c_name| {
                const slice = std.mem.span(c_name);
                if (slice.len > 0) return try allocator.dupe(u8, slice);
            }
        }
    }
    return null;
}

test "current process uid resolves to a non-empty username on POSIX" {
    if (builtin.os.tag == .windows) return;
    const gpa = std.testing.allocator;
    const name = currentUsername(gpa);
    defer if (name) |n| gpa.free(n);
    try std.testing.expect(name != null and name.?.len > 0);
    try std.testing.expect(isAdminUid(currentUid()));
    try std.testing.expect(isAdminUid(0));
}
