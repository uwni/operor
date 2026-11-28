//! Linux sampler thread priority via `setpriority(PRIO_PROCESS, 0, -10)`.
//! On Linux, `PRIO_PROCESS` with `who = 0` adjusts only the calling thread (TID).
const std = @import("std");

pub const Guard = struct {
    pub fn acquire() Guard {
        return .{};
    }

    pub fn release(_: *Guard) void {}
};

pub fn elevateCurrentThread() bool {
    const linux = std.os.linux;
    const high_nice: isize = -10;
    const prio_process: usize = 0;
    const rc = linux.syscall3(.setpriority, prio_process, 0, @bitCast(high_nice));
    return linux.errno(rc) == .SUCCESS;
}
