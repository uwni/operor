//! Turns Ctrl-C into a callback instead of letting it kill the process.
//! `operor run` uses it to cancel the run; operord to shut down cleanly,
//! also when it is asked to terminate or its terminal goes away.
const std = @import("std");
const builtin = @import("builtin");

const platform = if (builtin.os.tag == .windows)
    @import("interrupt/windows.zig")
else
    @import("interrupt/posix.zig");

pub const Options = struct {
    /// Also handle SIGTERM and SIGHUP (POSIX only): a request to terminate,
    /// and the terminal that the process runs in going away.
    terminate: bool = false,
};

var target: ?*anyopaque = null;
var callback: *const fn (*anyopaque) void = undefined;
var active: std.atomic.Value(bool) = .init(false);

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
    platform.install(options.terminate, dispatch);
}

/// Restores the Ctrl-C behavior from before `watch`.
pub fn unwatch() void {
    platform.uninstall();
    active.store(false, .release);
    target = null;
}

fn dispatch() bool {
    if (!active.load(.acquire)) return false;
    callback(target.?);
    return true;
}
