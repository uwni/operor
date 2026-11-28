//! Grants sampler-thread priority (`nice -10`) on Linux during
//! `operor daemon install` via a single `sudo` call that:
//! 1. applies `setcap cap_sys_nice+ep` to `operor` and `operord` so priority
//!    elevation works immediately without relogging; and
//! 2. writes `/etc/security/limits.d/operor-<user>.conf` so negative nice
//!    values persist across binary upgrades after the next login.
//!
//! Skipped only when the current session already allows `nice -10`
//! (`RLIMIT_NICE >= 30`) or when running as root. Otherwise failure returns
//! `error.Diagnosed`.
const std = @import("std");
const linux = std.os.linux;
const operor = @import("operor");
const daemon_client = @import("../daemon_client.zig");

/// Linux `RLIMIT_NICE` uses `20 - nice`; `nice -10` requires at least 30.
const required_rlimit_nice: linux.rlim_t = 30;

const setup_script = @embedFile("setup_priority.sh");

/// Configures Linux sampler-thread priority via `sudo`. Prints a diagnostic
/// and returns `error.Diagnosed` on failure.
pub fn configure(
    arena: std.mem.Allocator,
    io: std.Io,
    operord_path: []const u8,
) !void {
    if (alreadyAllowed()) return;
    const operor_path = try std.process.executablePathAlloc(io, arena);

    const raw_user = operor.daemon.peer_user.currentUsername(arena);
    const username: []const u8 = if (raw_user) |u| (if (isSafeUsername(u)) u else "") else "";

    const interactive = std.Io.File.stdin().isTty(io) catch false;
    printOut(io, "Configuring sampler thread priority (nice -10) with sudo:\n", .{});
    printOut(io, "  - setcap cap_sys_nice+ep on {s} and {s} (effective immediately)\n", .{ operor_path, operord_path });
    if (username.len > 0) {
        printOut(io, "  - write /etc/security/limits.d/operor-{s}.conf (persists across upgrades)\n", .{username});
    }

    const argv: []const []const u8 = if (interactive)
        &.{ "sudo", "sh", "-c", setup_script, "--", operor_path, operord_path, username }
    else
        &.{ "sudo", "-n", "sh", "-c", setup_script, "--", operor_path, operord_path, username };

    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdin = .inherit,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| {
        return daemon_client.printError(io, "cannot run 'sudo' to configure sampler thread priority: {t}", .{err});
    };
    const term = child.wait(io) catch |err| {
        return daemon_client.printError(io, "failed waiting for 'sudo': {t}", .{err});
    };
    if (term != .exited or term.exited != 0) {
        if (!interactive) {
            return daemon_client.printError(io, "could not configure sampler thread priority (sudo requires a password; run 'operor daemon install' in an interactive terminal)", .{});
        }
        return daemon_client.printError(io, "could not configure sampler thread priority (sudo or setcap/limits.d failed)", .{});
    }
}

fn alreadyAllowed() bool {
    if (linux.geteuid() == 0) return true;
    var lim: linux.rlimit = undefined;
    return linux.errno(linux.getrlimit(.NICE, &lim)) == .SUCCESS and lim.cur >= required_rlimit_nice;
}

fn isSafeUsername(name: []const u8) bool {
    if (name.len == 0 or name[0] == '-' or name[0] == '.') return false;
    for (name) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-' and c != '.') return false;
    }
    return true;
}

fn printOut(io: std.Io, comptime format: []const u8, args: anytype) void {
    var buffer: [512]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    stdout.interface.print(format, args) catch return;
    stdout.interface.flush() catch {};
}
