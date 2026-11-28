//! Windows console Ctrl-C / Ctrl-Break handler for `interrupt.zig`.
const std = @import("std");
const windows = std.os.windows;

const CTRL_C_EVENT: windows.DWORD = 0;
const CTRL_BREAK_EVENT: windows.DWORD = 1;

var dispatch_fn: *const fn () bool = undefined;

// Not declared by std.os.windows.kernel32.
extern "kernel32" fn SetConsoleCtrlHandler(
    handler: ?*const fn (ctrl_type: windows.DWORD) callconv(.winapi) windows.BOOL,
    add: windows.BOOL,
) callconv(.winapi) windows.BOOL;

pub fn install(_: bool, dispatch: *const fn () bool) void {
    dispatch_fn = dispatch;
    _ = SetConsoleCtrlHandler(handleConsoleCtrl, .TRUE);
}

pub fn uninstall() void {
    _ = SetConsoleCtrlHandler(handleConsoleCtrl, .FALSE);
}

fn handleConsoleCtrl(ctrl_type: windows.DWORD) callconv(.winapi) windows.BOOL {
    if (ctrl_type != CTRL_C_EVENT and ctrl_type != CTRL_BREAK_EVENT) return .FALSE;
    return if (dispatch_fn()) .TRUE else .FALSE;
}
