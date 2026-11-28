//! Elevates the scheduling priority of a run's sampler thread (`Run.sampler_thread`)
//! and keeps the host awake while a non-dry-run experiment is active so instrument
//! I/O loops and `sleep_ms` pacing are not starved by CSV/database sinks, event
//! logging, RPC/WebSocket handlers, or system idle sleep.
//!
//! Platform-specific code lives in `thread_priority/{darwin,linux,windows}.zig`
//! and is selected at comptime so non-target platforms are neither analyzed nor
//! present in the compiled binary or in `SamplerScope`.
const std = @import("std");
const builtin = @import("builtin");

pub const Outcome = enum {
    /// Elevated scheduling priority was applied.
    applied,
    /// The OS denied the request (e.g. missing `CAP_SYS_NICE` on Linux).
    denied,
    /// This target OS has no thread-priority implementation.
    unsupported,
};

const impl = switch (builtin.os.tag) {
    .macos => @import("thread_priority/darwin.zig"),
    .linux => @import("thread_priority/linux.zig"),
    .windows => @import("thread_priority/windows.zig"),
    else => Unsupported,
};

const Unsupported = struct {
    pub const Guard = struct {
        pub fn acquire() Guard {
            return .{};
        }
        pub fn release(_: *Guard) void {}
    };

    pub fn elevateCurrentThread() Outcome {
        return .unsupported;
    }
};

/// Scoped guard for a run's sampler thread: raises thread scheduling priority
/// on entry and holds any platform power/timer guards until `deinit`.
pub const SamplerScope = struct {
    priority: Outcome,
    guard: impl.Guard,

    pub fn enter() SamplerScope {
        return .{
            .priority = elevateCurrentThread(),
            .guard = impl.Guard.acquire(),
        };
    }

    pub fn deinit(self: *SamplerScope) void {
        self.guard.release();
    }
};

/// Raises the calling thread's scheduling priority, best-effort.
pub fn elevateCurrentThread() Outcome {
    if (comptime impl == Unsupported) return .unsupported;
    return if (impl.elevateCurrentThread()) .applied else .denied;
}

test "SamplerScope raises a worker thread's priority and isolates platform state" {
    const Result = struct {
        outcome: Outcome = .unsupported,
        darwin_qos: if (builtin.os.tag == .macos) std.c.qos_class_t else void = if (builtin.os.tag == .macos) .UNSPECIFIED else {},
        darwin_rel: if (builtin.os.tag == .macos) c_int else void = if (builtin.os.tag == .macos) -1 else {},
        has_darwin_assertion: bool = false,

        fn run(self: *@This()) void {
            var scope: SamplerScope = .enter();
            defer scope.deinit();
            self.outcome = scope.priority;
            if (comptime builtin.os.tag == .macos) {
                self.has_darwin_assertion = scope.guard.sleep_assertion != null;
                _ = std.c.pthread_get_qos_class_np(std.c.pthread_self(), &self.darwin_qos, &self.darwin_rel);
            }
        }
    };

    var result: Result = .{};
    const thread = try std.Thread.spawn(.{}, Result.run, .{&result});
    thread.join();

    if (comptime builtin.os.tag == .macos) {
        try std.testing.expectEqual(Outcome.applied, result.outcome);
        try std.testing.expectEqual(std.c.qos_class_t.USER_INTERACTIVE, result.darwin_qos);
        try std.testing.expectEqual(@as(c_int, 0), result.darwin_rel);
        try std.testing.expect(result.has_darwin_assertion);
    } else if (comptime builtin.os.tag == .windows) {
        try std.testing.expectEqual(Outcome.applied, result.outcome);
    } else if (comptime builtin.os.tag == .linux) {
        try std.testing.expectEqual(@as(usize, 0), @sizeOf(impl.Guard));
        try std.testing.expect(result.outcome != .unsupported);
    }
}
