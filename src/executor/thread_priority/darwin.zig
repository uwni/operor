//! macOS sampler thread priority (`QOS_CLASS_USER_INTERACTIVE`) and IOKit
//! idle-sleep prevention (`PreventUserIdleSystemSleep`).
//!
//! `CoreFoundation` and `IOKit` are loaded dynamically at runtime via
//! `std.DynLib` so macOS binaries can be cross-compiled from Linux/Windows
//! without Apple framework SDKs (macOS resolves system frameworks from the
//! dyld shared cache).
const std = @import("std");

const CFTypeRef = *const anyopaque;
const CFStringRef = *const anyopaque;
const cf_string_encoding_utf8: u32 = 0x08000100;
const iopm_assertion_level_on: u32 = 255;

const CFStringCreateWithCStringFn = *const fn (?*const anyopaque, [*:0]const u8, u32) callconv(.c) ?CFStringRef;
const CFReleaseFn = *const fn (CFTypeRef) callconv(.c) void;
const IOPMAssertionCreateWithNameFn = *const fn (CFStringRef, u32, CFStringRef, *u32) callconv(.c) i32;
const IOPMAssertionReleaseFn = *const fn (u32) callconv(.c) i32;

const PowerFns = struct {
    createString: CFStringCreateWithCStringFn,
    releaseCf: CFReleaseFn,
    createAssertion: IOPMAssertionCreateWithNameFn,
    releaseAssertion: IOPMAssertionReleaseFn,
};

var power_mutex: std.atomic.Mutex = .unlocked;
var power_loaded: bool = false;
var power_fns: ?PowerFns = null;

pub const Guard = struct {
    sleep_assertion: ?u32 = null,

    pub fn acquire() Guard {
        return .{ .sleep_assertion = acquireSleepAssertion() };
    }

    pub fn release(self: *Guard) void {
        if (self.sleep_assertion) |id| {
            if (getPowerFns()) |fns| _ = fns.releaseAssertion(id);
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
    const fns = getPowerFns() orelse return null;
    const assertion_type = fns.createString(null, "PreventUserIdleSystemSleep", cf_string_encoding_utf8) orelse return null;
    defer fns.releaseCf(assertion_type);
    const reason = fns.createString(null, "operor experiment run", cf_string_encoding_utf8) orelse return null;
    defer fns.releaseCf(reason);

    var id: u32 = 0;
    if (fns.createAssertion(assertion_type, iopm_assertion_level_on, reason, &id) != 0) {
        return null;
    }
    return id;
}

fn getPowerFns() ?PowerFns {
    while (!power_mutex.tryLock()) std.atomic.spinLoopHint();
    defer power_mutex.unlock();
    if (power_loaded) return power_fns;
    power_loaded = true;
    power_fns = loadPowerFns();
    return power_fns;
}

fn loadPowerFns() ?PowerFns {
    var cf = std.DynLib.open("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation") catch return null;
    var iokit = std.DynLib.open("/System/Library/Frameworks/IOKit.framework/IOKit") catch {
        cf.close();
        return null;
    };
    const createString = cf.lookup(CFStringCreateWithCStringFn, "CFStringCreateWithCString") orelse {
        iokit.close();
        cf.close();
        return null;
    };
    const releaseCf = cf.lookup(CFReleaseFn, "CFRelease") orelse {
        iokit.close();
        cf.close();
        return null;
    };
    const createAssertion = iokit.lookup(IOPMAssertionCreateWithNameFn, "IOPMAssertionCreateWithName") orelse {
        iokit.close();
        cf.close();
        return null;
    };
    const releaseAssertion = iokit.lookup(IOPMAssertionReleaseFn, "IOPMAssertionRelease") orelse {
        iokit.close();
        cf.close();
        return null;
    };
    // Keep both system framework handles open for the process lifetime.
    return .{
        .createString = createString,
        .releaseCf = releaseCf,
        .createAssertion = createAssertion,
        .releaseAssertion = releaseAssertion,
    };
}
