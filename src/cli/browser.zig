//! Opening a file in the browser, or in whatever program the desktop opens
//! that kind of file with.
const std = @import("std");
const builtin = @import("builtin");

const windows = std.os.windows;

/// Asks the desktop to open the file at `path`.
pub fn open(gpa: std.mem.Allocator, io: std.Io, path: []const u8) !void {
    switch (builtin.os.tag) {
        .windows => {
            const path_w = try std.unicode.wtf8ToWtf16LeAllocZ(gpa, path);
            defer gpa.free(path_w);
            // A result above 32 means success.
            const result = ShellExecuteW(null, std.unicode.wtf8ToWtf16LeStringLiteral("open"), path_w, null, null, sw_shownormal);
            if (@intFromPtr(result) <= 32) return error.CannotOpen;
        },
        else => {
            const opener = if (builtin.os.tag.isDarwin()) "open" else "xdg-open";
            var child = try std.process.spawn(io, .{
                .argv = &.{ opener, path },
                .stdin = .ignore,
                .stdout = .ignore,
                .stderr = .ignore,
            });
            switch (try child.wait(io)) {
                .exited => |code| if (code != 0) return error.CannotOpen,
                else => return error.CannotOpen,
            }
        },
    }
}

const sw_shownormal = 1;

// Not declared by std.os.windows.
extern "shell32" fn ShellExecuteW(
    hwnd: ?windows.HWND,
    operation: ?[*:0]const u16,
    file: [*:0]const u16,
    parameters: ?[*:0]const u16,
    directory: ?[*:0]const u16,
    show_cmd: c_int,
) callconv(.winapi) ?*anyopaque;
