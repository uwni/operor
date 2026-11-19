//! Listening sockets that a service manager opened for operord, so that it
//! starts operord when the first client connects (socket activation):
//! systemd passes them as inherited file descriptors (sd_listen_fds(3)),
//! launchd hands them out through launch_activate_socket(3). The socket file
//! belongs to the service manager: operord neither creates nor removes it,
//! and the service manager keeps listening after operord exits.
const std = @import("std");
const builtin = @import("builtin");

/// Name of the socket in operord's launchd job (`Sockets` in its property list).
pub const launchd_socket_name = "Listeners";

/// The first descriptor systemd passes, after stdin, stdout and stderr.
const systemd_first_fd = 3;

/// Returns the listening socket that the service manager passed to process
/// `pid`, or null when the process was not started by one.
pub fn listener(environ: *const std.process.Environ.Map, pid: u32) !?std.Io.net.Server {
    if (builtin.os.tag == .windows) return null;
    const fd = try systemdSocket(environ, pid) orelse try launchdSocket() orelse return null;
    try makeBlocking(fd);
    return .{
        .socket = .{ .handle = fd, .address = .{ .ip4 = .loopback(0) } },
        .options = {},
    };
}

pub const Error = error{
    /// The service manager passed no socket, or more than the one operord listens on.
    SocketCount,
    /// What the service manager passed is not an open descriptor.
    BadDescriptor,
    /// launchd started operord, but not for the socket in its job.
    LaunchdSocket,
};

/// The descriptors in LISTEN_FDS are for process LISTEN_PID only; a child
/// that inherited the variables must not take them.
fn systemdSocket(environ: *const std.process.Environ.Map, pid: u32) Error!?std.posix.fd_t {
    const listen_pid = environ.get("LISTEN_PID") orelse return null;
    if ((std.fmt.parseInt(u32, listen_pid, 10) catch return null) != pid) return null;
    const count = std.fmt.parseInt(u32, environ.get("LISTEN_FDS") orelse "", 10) catch return error.SocketCount;
    if (count != 1) return error.SocketCount;
    return systemd_first_fd;
}

fn launchdSocket() Error!?std.posix.fd_t {
    return switch (builtin.os.tag) {
        .macos => launchd.socket(),
        else => null,
    };
}

const launchd = struct {
    extern "c" fn launch_activate_socket(name: [*:0]const u8, fds: *?[*]c_int, count: *usize) c_int;

    fn socket() Error!?std.posix.fd_t {
        var fds: ?[*]c_int = null;
        var count: usize = 0;
        const rc = launch_activate_socket(launchd_socket_name, &fds, &count);
        // ESRCH: not started by launchd.
        if (rc == @backingInt(std.posix.E.SRCH)) return null;
        if (rc != 0) return error.LaunchdSocket;
        defer std.c.free(fds);
        if (count != 1) return error.SocketCount;
        return fds.?[0];
    }
};

/// The server accepts with blocking calls, and the descriptor must not leak
/// into processes that operord starts.
fn makeBlocking(fd: std.posix.fd_t) Error!void {
    const flags = std.c.fcntl(fd, std.c.F.GETFL);
    if (flags < 0) return error.BadDescriptor;
    var status: std.c.O = @bitCast(@as(u32, @bitCast(flags)));
    status.NONBLOCK = false;
    if (std.c.fcntl(fd, std.c.F.SETFL, @as(c_int, @bitCast(status))) < 0) return error.BadDescriptor;
    if (std.c.fcntl(fd, std.c.F.SETFD, @as(c_int, std.c.FD_CLOEXEC)) < 0) return error.BadDescriptor;
}

test "systemd's descriptors are only taken by the process they are for" {
    const gpa = std.testing.allocator;
    var environ: std.process.Environ.Map = .init(gpa);
    defer environ.deinit();
    try std.testing.expectEqual(@as(?std.posix.fd_t, null), try systemdSocket(&environ, 42));

    try environ.put("LISTEN_PID", "42");
    try environ.put("LISTEN_FDS", "1");
    try std.testing.expectEqual(@as(?std.posix.fd_t, 3), try systemdSocket(&environ, 42));
    // Inherited by a child of the process they were for.
    try std.testing.expectEqual(@as(?std.posix.fd_t, null), try systemdSocket(&environ, 43));

    try environ.put("LISTEN_FDS", "2");
    try std.testing.expectError(error.SocketCount, systemdSocket(&environ, 42));
}
