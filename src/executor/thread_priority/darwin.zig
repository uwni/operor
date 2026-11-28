//! macOS sampler thread priority (`QOS_CLASS_USER_INTERACTIVE`) and IOKit
//! idle-sleep prevention (`PreventUserIdleSystemSleep`).
const std = @import("std");

const CFTypeRef = *const anyopaque;
const CFStringRef = *const anyopaque;
const cf_string_encoding_utf8: u32 = 0x08000100;
const iopm_assertion_level_on: u32 = 255;

extern "c" fn CFStringCreateWithCString(
    alloc: ?*const anyopaque,
    c_str: [*:0]const u8,
    encoding: u32,
) callconv(.c) ?CFStringRef;
extern "c" fn CFRelease(cf: CFTypeRef) callconv(.c) void;
extern "c" fn IOPMAssertionCreateWithName(
    assertion_type: CFStringRef,
    level: u32,
    name: CFStringRef,
    assertion_id: *u32,
) callconv(.c) i32;
extern "c" fn IOPMAssertionRelease(assertion_id: u32) callconv(.c) i32;

pub const Guard = struct {
    sleep_assertion: ?u32 = null,

    pub fn acquire() Guard {
        return .{ .sleep_assertion = acquireSleepAssertion() };
    }

    pub fn release(self: *Guard) void {
        if (self.sleep_assertion) |id| {
            _ = IOPMAssertionRelease(id);
            self.sleep_assertion = null;
        }
    }
};

/// Raises the calling thread to `QOS_CLASS_USER_INTERACTIVE` (no root required;
/// prefers P-cores on Apple Silicon).
pub fn elevateCurrentThread() bool {
    return std.c.pthread_set_qos_class_self_np(.USER_INTERACTIVE, 0) == 0;
}

fn acquireSleepAssertion() ?u32 {
    const assertion_type = CFStringCreateWithCString(null, "PreventUserIdleSystemSleep", cf_string_encoding_utf8) orelse return null;
    defer CFRelease(assertion_type);
    const reason = CFStringCreateWithCString(null, "operor experiment run", cf_string_encoding_utf8) orelse return null;
    defer CFRelease(reason);

    var id: u32 = 0;
    if (IOPMAssertionCreateWithName(assertion_type, iopm_assertion_level_on, reason, &id) != 0) {
        return null;
    }
    return id;
}
