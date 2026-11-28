//! Windows sampler thread priority (`THREAD_PRIORITY_HIGHEST`), ref-counted
//! process elevation (`HIGH_PRIORITY_CLASS`), 1 ms timer resolution
//! (`timeBeginPeriod`), and idle-sleep inhibition (`SetThreadExecutionState`).
const std = @import("std");

const thread_priority_highest: i32 = 2;
const high_priority_class: u32 = 0x00000080;
const realtime_priority_class: u32 = 0x00000100;
const timer_period_ms: u32 = 1;
const timerr_noerror: u32 = 0;
const es_system_required: u32 = 0x00000001;
const es_continuous: u32 = 0x80000000;

extern "kernel32" fn SetThreadPriority(
    hThread: std.os.windows.HANDLE,
    nPriority: i32,
) callconv(.winapi) i32;
extern "kernel32" fn GetPriorityClass(hProcess: std.os.windows.HANDLE) callconv(.winapi) u32;
extern "kernel32" fn SetPriorityClass(
    hProcess: std.os.windows.HANDLE,
    dwPriorityClass: u32,
) callconv(.winapi) i32;
extern "kernel32" fn SetThreadExecutionState(esFlags: u32) callconv(.winapi) u32;
extern "winmm" fn timeBeginPeriod(uPeriod: u32) callconv(.winapi) u32;
extern "winmm" fn timeEndPeriod(uPeriod: u32) callconv(.winapi) u32;

/// Guards process-wide Windows priority class changes across concurrent runs.
var priority_mutex: std.atomic.Mutex = .unlocked;
var priority_refs: usize = 0;
var saved_priority_class: u32 = 0;

fn lockPriority() void {
    while (!priority_mutex.tryLock()) std.atomic.spinLoopHint();
}

pub const Guard = struct {
    timer_active: bool = false,
    sleep_inhibited: bool = false,
    process_elevated: bool = false,

    pub fn acquire() Guard {
        return .{
            .timer_active = timeBeginPeriod(timer_period_ms) == timerr_noerror,
            .sleep_inhibited = SetThreadExecutionState(es_continuous | es_system_required) != 0,
            .process_elevated = acquireProcessPriority(),
        };
    }

    pub fn release(self: *Guard) void {
        if (self.process_elevated) {
            releaseProcessPriority();
            self.process_elevated = false;
        }
        if (self.sleep_inhibited) {
            _ = SetThreadExecutionState(es_continuous);
            self.sleep_inhibited = false;
        }
        if (self.timer_active) {
            _ = timeEndPeriod(timer_period_ms);
            self.timer_active = false;
        }
    }
};

pub fn elevateCurrentThread() bool {
    return SetThreadPriority(std.os.windows.GetCurrentThread(), thread_priority_highest) != 0;
}

fn acquireProcessPriority() bool {
    lockPriority();
    defer priority_mutex.unlock();

    if (priority_refs == 0) {
        const proc = std.os.windows.GetCurrentProcess();
        const current = GetPriorityClass(proc);
        if (current != 0 and current != high_priority_class and current != realtime_priority_class) {
            if (SetPriorityClass(proc, high_priority_class) != 0) {
                saved_priority_class = current;
            }
        }
    }
    priority_refs += 1;
    return true;
}

fn releaseProcessPriority() void {
    lockPriority();
    defer priority_mutex.unlock();

    if (priority_refs == 0) return;
    priority_refs -= 1;
    if (priority_refs == 0 and saved_priority_class != 0) {
        _ = SetPriorityClass(std.os.windows.GetCurrentProcess(), saved_priority_class);
        saved_priority_class = 0;
    }
}
