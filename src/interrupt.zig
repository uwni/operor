//! Turns Ctrl-C into a callback instead of letting it kill the process.
//! `operor run` uses it to cancel the run; operord to shut down cleanly.
const std = @import("std");
const builtin = @import("builtin");

const windows = std.os.windows;
const is_windows = builtin.target.os.tag == .windows;

pub const Options = struct {
    /// Also handle SIGTERM (POSIX only).
    terminate: bool = false,
};

var target: ?*anyopaque = null;
var callback: *const fn (*anyopaque) void = undefined;
var active: std.atomic.Value(bool) = .init(false);
var previous_sigint: std.posix.Sigaction = undefined;
var previous_sigterm: std.posix.Sigaction = undefined;
var watching_sigterm = false;

/// Calls `handler(context)` on Ctrl-C until `unwatch`. On POSIX the handler
/// runs in a signal handler, on Windows on a thread the console creates, so
/// it may only use atomic operations and other async-signal-safe calls.
/// Only one watch can be active at a time.
pub fn watch(comptime T: type, context: *T, comptime handler: fn (*T) void, options: Options) void {
    std.debug.assert(!active.load(.acquire));
    const Wrapper = struct {
        fn call(ptr: *anyopaque) void {
            handler(@ptrCast(@alignCast(ptr)));
        }
    };
    target = context;
    callback = Wrapper.call;
    active.store(true, .release);

    if (is_windows) {
        _ = SetConsoleCtrlHandler(handleConsoleCtrl, .TRUE);
        return;
    }
    const action: std.posix.Sigaction = .{
        .handler = .{ .handler = handleSignal },
        .mask = std.mem.zeroes(std.posix.sigset_t),
        .flags = 0,
    };
    std.posix.sigaction(std.posix.SIG.INT, &action, &previous_sigint);
    if (options.terminate) {
        std.posix.sigaction(std.posix.SIG.TERM, &action, &previous_sigterm);
        watching_sigterm = true;
    }
}

/// Restores the Ctrl-C behavior from before `watch`.
pub fn unwatch() void {
    if (is_windows) {
        _ = SetConsoleCtrlHandler(handleConsoleCtrl, .FALSE);
    } else {
        std.posix.sigaction(std.posix.SIG.INT, &previous_sigint, null);
        if (watching_sigterm) std.posix.sigaction(std.posix.SIG.TERM, &previous_sigterm, null);
        watching_sigterm = false;
    }
    active.store(false, .release);
    target = null;
}

/// Keeps the process running when its terminal goes away (SIGHUP). operord
/// uses it because `operor` starts it in the background, and it must outlive
/// the terminal that `operor` ran in. Does nothing on Windows.
pub fn ignoreHangup() void {
    if (is_windows) return;
    const action: std.posix.Sigaction = .{
        .handler = .{ .handler = std.posix.SIG.IGN },
        .mask = std.mem.zeroes(std.posix.sigset_t),
        .flags = 0,
    };
    std.posix.sigaction(std.posix.SIG.HUP, &action, null);
}

fn dispatch() bool {
    if (!active.load(.acquire)) return false;
    callback(target.?);
    return true;
}

fn handleSignal(_: std.posix.SIG) callconv(.c) void {
    _ = dispatch();
}

const CTRL_C_EVENT: windows.DWORD = 0;
const CTRL_BREAK_EVENT: windows.DWORD = 1;

// Not declared by std.os.windows.kernel32.
extern "kernel32" fn SetConsoleCtrlHandler(
    handler: ?*const fn (ctrl_type: windows.DWORD) callconv(.winapi) windows.BOOL,
    add: windows.BOOL,
) callconv(.winapi) windows.BOOL;

fn handleConsoleCtrl(ctrl_type: windows.DWORD) callconv(.winapi) windows.BOOL {
    if (ctrl_type != CTRL_C_EVENT and ctrl_type != CTRL_BREAK_EVENT) return .FALSE;
    return if (dispatch()) .TRUE else .FALSE;
}
