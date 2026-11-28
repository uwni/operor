//! Starts the executables with what `std.process.Init` provides, except that
//! allocations do not record stack traces.
//!
//! In Zig 0.17.1 recording one goes through `std.debug.captureCurrentStackTrace`,
//! which locks std.debug's module table with a cancelable lock. When that lock
//! is contended, it takes the pending cancelation request of the allocating
//! task, and the stack capture discards the `error.Canceled`. The task never
//! learns that it was canceled: operord's connections stayed blocked in a
//! socket read and shutdown hung. The default `std.process.Init` allocator
//! records stack traces in Debug builds. Leaks are still detected.
const std = @import("std");
const builtin = @import("builtin");

/// Builds a `std.process.Init` from `minimal` and calls `body` with it.
pub fn run(minimal: std.process.Init.Minimal, comptime body: fn (std.process.Init) void) void {
    const runtime_safety = builtin.mode.runtimeSafety();
    var safe_allocator: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer if (runtime_safety) {
        _ = safe_allocator.deinit(); // Leaks are reported; they do not change the exit code.
    };
    const gpa = if (runtime_safety)
        safe_allocator.allocator()
    else
        std.heap.c_allocator;

    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();

    var threaded: std.Io.Threaded = .init(gpa, .{
        .argv0 = .init(minimal.args),
        .environ = minimal.environ,
    });
    defer threaded.deinit();

    var environ_map = minimal.environ.createMap(gpa) catch |err|
        std.process.fatal("failed to parse environment variables: {t}", .{err});
    defer environ_map.deinit();

    const preopens = std.process.Preopens.init(arena.allocator()) catch |err|
        std.process.fatal("failed to init preopens: {t}", .{err});

    body(.{
        .minimal = minimal,
        .arena = &arena,
        .gpa = gpa,
        .io = threaded.io(),
        .environ_map = &environ_map,
        .preopens = preopens,
    });
}
