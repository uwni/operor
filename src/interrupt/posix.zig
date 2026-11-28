//! POSIX signal handling (`SIGINT`, optionally `SIGTERM` and `SIGHUP`) for `interrupt.zig`.
const std = @import("std");

var dispatch_fn: *const fn () bool = undefined;
var previous_sigint: std.posix.Sigaction = undefined;
var previous_sigterm: std.posix.Sigaction = undefined;
var previous_sighup: std.posix.Sigaction = undefined;
var watching_terminate = false;

pub fn install(terminate: bool, dispatch: *const fn () bool) void {
    dispatch_fn = dispatch;
    const action: std.posix.Sigaction = .{
        .handler = .{ .handler = handleSignal },
        .mask = std.mem.zeroes(std.posix.sigset_t),
        .flags = 0,
    };
    std.posix.sigaction(std.posix.SIG.INT, &action, &previous_sigint);
    if (terminate) {
        std.posix.sigaction(std.posix.SIG.TERM, &action, &previous_sigterm);
        std.posix.sigaction(std.posix.SIG.HUP, &action, &previous_sighup);
        watching_terminate = true;
    }
}

pub fn uninstall() void {
    std.posix.sigaction(std.posix.SIG.INT, &previous_sigint, null);
    if (watching_terminate) {
        std.posix.sigaction(std.posix.SIG.TERM, &previous_sigterm, null);
        std.posix.sigaction(std.posix.SIG.HUP, &previous_sighup, null);
    }
    watching_terminate = false;
}

fn handleSignal(_: std.posix.SIG) callconv(.c) void {
    _ = dispatch_fn();
}
