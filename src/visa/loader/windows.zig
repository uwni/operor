//! Windows dynamic library loader for VISA (`LoadLibraryExW`/`GetProcAddress`).
const std = @import("std");
const windows = std.os.windows;

pub const Handle = windows.HMODULE;

extern "kernel32" fn LoadLibraryExW(
    lpLibFileName: windows.LPCWSTR,
    hFile: ?windows.HANDLE,
    dwFlags: windows.DWORD,
) callconv(.winapi) ?windows.HMODULE;

extern "kernel32" fn GetProcAddress(
    hModule: windows.HMODULE,
    lpProcName: windows.LPCSTR,
) callconv(.winapi) ?windows.FARPROC;

pub fn open(path: ?[]const u8, default_names: []const []const u8) ?Handle {
    if (path) |p| return loadDll(p);
    for (default_names) |name| {
        if (loadDll(name)) |h| return h;
    }
    return null;
}

pub fn lookup(handle: *Handle, comptime T: type, comptime name: [:0]const u8) ?T {
    const raw = GetProcAddress(handle.*, name) orelse return null;
    return @ptrCast(@alignCast(raw));
}

fn loadDll(name: []const u8) ?Handle {
    var wide_buf: [std.Io.Dir.max_path_bytes]u16 = undefined;
    const wide_len = std.unicode.utf8ToUtf16Le(&wide_buf, name) catch return null;
    if (wide_len >= wide_buf.len) return null;
    wide_buf[wide_len] = 0;
    return LoadLibraryExW(wide_buf[0..wide_len :0], null, 0);
}
