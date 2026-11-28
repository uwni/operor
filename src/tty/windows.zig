//! Windows Console API raw mode and key input for `tty.zig`.
const std = @import("std");
const tty = @import("../tty.zig");

const ENABLE_ECHO_INPUT: u32 = 0x0004;
const ENABLE_LINE_INPUT: u32 = 0x0002;
const ENABLE_PROCESSED_INPUT: u32 = 0x0001;
const ENABLE_VIRTUAL_TERMINAL_INPUT: u32 = 0x0200;
const KEY_EVENT: u16 = 0x0001;

// zlinter-disable declaration_naming field_naming - Win32 ABI types follow Microsoft naming
const KEY_EVENT_RECORD = extern struct {
    bKeyDown: i32,
    wRepeatCount: u16,
    wVirtualKeyCode: u16,
    wVirtualScanCode: u16,
    uChar: extern union { UnicodeChar: u16, AsciiChar: u8 },
    dwControlKeyState: u32,
};

const INPUT_RECORD = extern struct {
    EventType: u16,
    _padding: u16 = 0,
    Event: extern union { KeyEvent: KEY_EVENT_RECORD },
};
// zlinter-enable declaration_naming field_naming

extern "kernel32" fn GetConsoleMode(hConsoleHandle: std.os.windows.HANDLE, lpMode: *u32) callconv(.winapi) i32;
extern "kernel32" fn SetConsoleMode(hConsoleHandle: std.os.windows.HANDLE, dwMode: u32) callconv(.winapi) i32;
extern "kernel32" fn ReadConsoleInputW(hConsoleInput: std.os.windows.HANDLE, lpBuffer: [*]INPUT_RECORD, nLength: u32, lpNumberOfEventsRead: *u32) callconv(.winapi) i32;

pub const RawTerm = struct {
    original_mode: u32,
    handle: std.os.windows.HANDLE,

    pub fn disableRawMode(self: *RawTerm) !void {
        if (SetConsoleMode(self.handle, self.original_mode) == 0)
            return error.Unexpected;
    }
};

pub fn enableRawMode(handle: std.os.windows.HANDLE) !RawTerm {
    var mode: u32 = 0;
    if (GetConsoleMode(handle, &mode) == 0) return error.Unexpected;
    const raw_mode = mode & ~@as(u32, ENABLE_ECHO_INPUT | ENABLE_LINE_INPUT | ENABLE_PROCESSED_INPUT) | ENABLE_VIRTUAL_TERMINAL_INPUT;
    if (SetConsoleMode(handle, raw_mode) == 0) return error.Unexpected;
    return .{ .original_mode = mode, .handle = handle };
}

/// Reads the next key from the Windows console as console events.
pub fn readTerminalKey(file: std.Io.File, _: *std.Io.Reader) std.Io.Reader.Error!?tty.Event {
    while (true) {
        var record: [1]INPUT_RECORD = undefined;
        var count: u32 = 0;
        if (ReadConsoleInputW(file.handle, &record, 1, &count) == 0 or count == 0)
            return .none;
        if (record[0].EventType != KEY_EVENT) continue;
        const key_ev = record[0].Event.KeyEvent;
        if (key_ev.bKeyDown == 0) continue;

        const vk = key_ev.wVirtualKeyCode;
        const ctrl = (key_ev.dwControlKeyState & 0x000C) != 0; // LEFT_CTRL | RIGHT_CTRL
        const uc = key_ev.uChar.UnicodeChar;

        return switch (vk) {
            0x0D => tty.Event{ .key = .{ .code = .enter } },
            0x1B => tty.Event{ .key = .{ .code = .esc } },
            0x08 => tty.Event{ .key = .{ .code = .backspace } },
            0x09 => tty.Event{ .key = .{ .code = .tab } },
            0x26 => tty.Event{ .key = .{ .code = .up } },
            0x28 => tty.Event{ .key = .{ .code = .down } },
            0x25 => tty.Event{ .key = .{ .code = .left } },
            0x27 => tty.Event{ .key = .{ .code = .right } },
            0x24 => tty.Event{ .key = .{ .code = .home } },
            0x23 => tty.Event{ .key = .{ .code = .end } },
            0x2E => tty.Event{ .key = .{ .code = .delete } },
            else => if (ctrl and uc >= 1 and uc <= 26)
                tty.Event{ .key = .{ .mods = .{ .ctrl = true }, .code = .{ .char = uc + 'a' - 1 } } }
            else if (uc != 0)
                tty.Event{ .key = .{ .code = .{ .char = uc } } }
            else
                continue,
        };
    }
}
