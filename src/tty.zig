const std = @import("std");
const builtin = @import("builtin");
const messages = @import("messages");
const is_windows = builtin.target.os.tag == .windows;
const posix = std.posix;

// ── ANSI attributes ─────────────────────────────────────────────────────

pub const Attr = enum {
    // colors (256-color palette)
    black,
    red,
    green,
    yellow,
    fuchsia,
    aqua,
    white,
    // styles
    bold,
    underline,

    fn code(comptime self: Attr) []const u8 {
        return switch (self) {
            .black => "\x1b[38;5;0m",
            .red => "\x1b[38;5;9m",
            .green => "\x1b[38;5;2m",
            .yellow => "\x1b[38;5;11m",
            .fuchsia => "\x1b[38;5;13m",
            .aqua => "\x1b[38;5;14m",
            .white => "\x1b[38;5;15m",
            .bold => "\x1b[1m",
            .underline => "\x1b[4m",
        };
    }
};

pub const reset = "\x1b[0m";

/// Whether standard output is an interactive terminal.
pub fn isatty(io: std.Io) bool {
    return std.Io.File.stdout().isTty(io) catch false;
}

pub fn attrPrefix(comptime attrs: anytype) []const u8 {
    var codes: []const u8 = "";
    for (@typeInfo(@TypeOf(attrs)).@"struct".field_names) |name| {
        codes = codes ++ @as(Attr, @field(attrs, name)).code();
    }
    return codes;
}

/// Wrap comptime text with ANSI attributes and a reset suffix.
/// Example: `styledText("[OK]", .{.green})` or `styledText("{s}", .{.green, .bold})`
pub fn styledText(comptime text: []const u8, comptime attrs: anytype) []const u8 {
    return comptime attrPrefix(attrs) ++ text ++ reset;
}

/// Wrap each real wording placeholder in ANSI attributes at comptime.
/// Uses `messages.TemplateIterator` so placeholder syntax is parsed one way;
/// escaped braces (`{{` and `}}`) remain escaped for `std.fmt` to unescape.
pub fn styledPlaceholders(comptime fmt: []const u8, comptime attrs: anytype) []const u8 {
    const prefix = comptime attrPrefix(attrs);
    var out: []const u8 = "";
    var it: messages.TemplateIterator = .{ .fmt = fmt };

    @setEvalBranchQuota(@as(comptime_int, fmt.len) * 1000);
    while (it.next() catch |err| @compileError("invalid wording format \"" ++ fmt ++ "\": " ++ @errorName(err))) |token| {
        out = out ++ switch (token) {
            .literal => |text| text,
            .escaped_brace => |raw| raw,
            .placeholder => |p| prefix ++ p.raw ++ reset,
        };
    }

    return out;
}

/// Standard styled prefix for error messages, usable by any diagnostic.
pub const error_prefix = styledText("error: ", .{.red});
/// Styled prefix for warnings.
pub const warning_prefix = styledText("warning: ", .{.yellow});

/// ANSI color for a log line's leading tag or severity prefix.
pub fn levelAttr(level: messages.LineLevel) Attr {
    return switch (level) {
        .info => .aqua,
        .dry_run => .fuchsia,
        .warning => .yellow,
        .@"error" => .red,
    };
}

/// `text` with its leading tag or severity prefix (`[WARN]`, `[ERROR]`,
/// `[dry-run]`, `[PLAN]`, `error: `, `warning: `, ...) colored by
/// `messages.lineLevel`.
pub fn styledLeadingTag(comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(10_000);
        const tag = messages.leadingTag(text);
        if (tag.len == 0) return text;
        return styledText(tag, .{levelAttr(messages.levelForTag(tag))}) ++ text[tag.len..];
    }
}

/// `text` with a leading "error: " or "warning: " styled as `error_prefix`
/// or `warning_prefix`, as the wording tables (src/*.zon) write them.
pub fn styledSeverity(comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(10_000);
        const tag = messages.leadingTag(text);
        if (std.mem.eql(u8, tag, "error: ") or std.mem.eql(u8, tag, "warning: ")) {
            return styledText(tag, .{levelAttr(messages.levelForTag(tag))}) ++ text[tag.len..];
        }
        return text;
    }
}

// ── Cursor movement ─────────────────────────────────────────────────────

pub const cursor = struct {
    pub inline fn goLeft(writer: *std.Io.Writer, n: anytype) !void {
        try writer.print("\x1b[{d}D", .{n});
    }
    /// Move cursor up `n` lines, to the beginning of that line.
    pub inline fn goUp(writer: *std.Io.Writer, n: anytype) !void {
        try writer.print("\x1b[{d}F", .{n});
    }
};

// ── Line / screen clearing ──────────────────────────────────────────────

pub const clear = struct {
    /// Erase from cursor to end of line.
    pub inline fn toEndOfLine(writer: *std.Io.Writer) !void {
        try writer.writeAll("\x1b[K");
    }
    /// Clear entire screen and move cursor to top-left.
    pub inline fn screen(writer: *std.Io.Writer) !void {
        try writer.writeAll("\x1b[2J\x1b[H");
    }
    /// Move cursor to beginning of current line (carriage return).
    pub inline fn lineStart(writer: *std.Io.Writer) !void {
        try writer.writeAll("\r");
    }
    /// Erase from cursor to end of screen.
    pub inline fn toScreenEnd(writer: *std.Io.Writer) !void {
        try writer.writeAll("\x1b[0J");
    }
};

// ── Terminal raw mode ───────────────────────────────────────────────────

pub const RawTerm = if (is_windows) WinRawTerm else PosixRawTerm;

const WinRawTerm = struct {
    original_mode: u32,
    handle: std.os.windows.HANDLE,

    pub fn disableRawMode(self: *WinRawTerm) !void {
        if (SetConsoleMode(self.handle, self.original_mode) == 0)
            return error.Unexpected;
    }
};

const PosixRawTerm = struct {
    original: posix.termios,
    handle: posix.fd_t,

    pub fn disableRawMode(self: *PosixRawTerm) !void {
        try posix.tcsetattr(self.handle, .FLUSH, self.original);
    }
};

pub fn enableRawMode(handle: if (is_windows) std.os.windows.HANDLE else posix.fd_t) !RawTerm {
    if (is_windows) {
        var mode: u32 = 0;
        if (GetConsoleMode(handle, &mode) == 0) return error.Unexpected;
        const raw_mode = mode & ~@as(u32, ENABLE_ECHO_INPUT | ENABLE_LINE_INPUT | ENABLE_PROCESSED_INPUT) | ENABLE_VIRTUAL_TERMINAL_INPUT;
        if (SetConsoleMode(handle, raw_mode) == 0) return error.Unexpected;
        return .{ .original_mode = mode, .handle = handle };
    } else {
        const original = try posix.tcgetattr(handle);

        var raw = original;

        raw.iflag.BRKINT = false;
        raw.iflag.ICRNL = false;
        raw.iflag.INPCK = false;
        raw.iflag.ISTRIP = false;
        raw.iflag.IXON = false;

        raw.oflag.OPOST = false;

        raw.lflag.ECHO = false;
        raw.lflag.ICANON = false;
        raw.lflag.IEXTEN = false;
        raw.lflag.ISIG = false;

        raw.cflag.CSIZE = .CS8;

        raw.cc[@backingInt(posix.V.MIN)] = 1;
        raw.cc[@backingInt(posix.V.TIME)] = 0;

        try posix.tcsetattr(handle, .FLUSH, raw);

        return .{ .original = original, .handle = handle };
    }
}

// Windows console mode constants
const ENABLE_ECHO_INPUT: u32 = 0x0004;
const ENABLE_LINE_INPUT: u32 = 0x0002;
const ENABLE_PROCESSED_INPUT: u32 = 0x0001;
const ENABLE_VIRTUAL_TERMINAL_INPUT: u32 = 0x0200;

extern "kernel32" fn GetConsoleMode(hConsoleHandle: std.os.windows.HANDLE, lpMode: *u32) callconv(.winapi) i32;
extern "kernel32" fn SetConsoleMode(hConsoleHandle: std.os.windows.HANDLE, dwMode: u32) callconv(.winapi) i32;
extern "kernel32" fn ReadConsoleInputW(hConsoleInput: std.os.windows.HANDLE, lpBuffer: [*]INPUT_RECORD, nLength: u32, lpNumberOfEventsRead: *u32) callconv(.winapi) i32;

const KEY_EVENT: u16 = 0x0001;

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

// ── Keyboard events ─────────────────────────────────────────────────────

pub const Modifiers = struct {
    ctrl: bool = false,
};

pub const KeyCode = union(enum) {
    char: u21,
    enter,
    esc,
    backspace,
    tab,
    up,
    down,
    left,
    right,
    home,
    end,
    delete,
};

pub const Key = struct {
    mods: Modifiers = .{},
    code: KeyCode,
};

pub const Event = union(enum) {
    key: Key,
    none,
};

/// Reads the next key from `reader`, which has the bytes a terminal sends
/// for keys: UTF-8 text, control characters and VT escape sequences, as a
/// POSIX terminal in raw mode or the web UI's terminal sends them. Returns
/// null at the end of the input.
pub fn readKey(reader: *std.Io.Reader) std.Io.Reader.Error!?Event {
    const c0 = reader.takeByte() catch |err| switch (err) {
        error.EndOfStream => return null,
        error.ReadFailed => |e| return e,
    };
    return switch (c0) {
        '\x1b' => try readEscape(reader),
        '\r', '\n' => .{ .key = .{ .code = .enter } },
        '\t' => .{ .key = .{ .code = .tab } },
        8, 127 => .{ .key = .{ .code = .backspace } },
        1...7, 11...12, 14...26 => |c| .{ .key = .{ .mods = .{ .ctrl = true }, .code = .{ .char = c + 'a' - 1 } } },
        else => |first| try readCodepoint(reader, first),
    };
}

/// The rest of a key that starts with ESC. A terminal sends the bytes of an
/// escape sequence together, so an ESC with nothing after it is the Esc key.
fn readEscape(reader: *std.Io.Reader) std.Io.Reader.Error!Event {
    if (reader.bufferedLen() == 0) return .{ .key = .{ .code = .esc } };
    const introducer = try takeKeyByte(reader) orelse return .none;
    const final = try takeKeyByte(reader) orelse return .none;
    const code: KeyCode = switch (introducer) {
        '[' => switch (final) {
            'A' => .up,
            'B' => .down,
            'C' => .right,
            'D' => .left,
            'H' => .home,
            'F' => .end,
            '1', '3', '4' => code: {
                if (try takeKeyByte(reader) != '~') return .none;
                break :code switch (final) {
                    '1' => .home,
                    '3' => .delete,
                    '4' => .end,
                    else => unreachable,
                };
            },
            else => return .none,
        },
        'O' => switch (final) {
            'H' => .home,
            'F' => .end,
            else => return .none,
        },
        else => return .none,
    };
    return .{ .key = .{ .code = code } };
}

/// A character whose UTF-8 encoding starts with `first`; not one when the
/// bytes are not UTF-8.
fn readCodepoint(reader: *std.Io.Reader, first: u8) std.Io.Reader.Error!Event {
    const len = std.unicode.utf8ByteSequenceLength(first) catch return .none;
    var bytes: [4]u8 = undefined;
    bytes[0] = first;
    for (bytes[1..len]) |*byte| byte.* = try takeKeyByte(reader) orelse return .none;
    const codepoint = std.unicode.utf8Decode(bytes[0..len]) catch return .none;
    return .{ .key = .{ .code = .{ .char = codepoint } } };
}

/// The next byte of a key; null when the input ends in the middle of it.
fn takeKeyByte(reader: *std.Io.Reader) std.Io.Reader.Error!?u8 {
    return reader.takeByte() catch |err| switch (err) {
        error.EndOfStream => null,
        error.ReadFailed => |e| e,
    };
}

/// Reads the next key from the console of Windows, as console events.
pub fn readConsoleKey(file: std.Io.File) Event {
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
            0x0D => Event{ .key = .{ .code = .enter } },
            0x1B => Event{ .key = .{ .code = .esc } },
            0x08 => Event{ .key = .{ .code = .backspace } },
            0x09 => Event{ .key = .{ .code = .tab } },
            0x26 => Event{ .key = .{ .code = .up } },
            0x28 => Event{ .key = .{ .code = .down } },
            0x25 => Event{ .key = .{ .code = .left } },
            0x27 => Event{ .key = .{ .code = .right } },
            0x24 => Event{ .key = .{ .code = .home } },
            0x23 => Event{ .key = .{ .code = .end } },
            0x2E => Event{ .key = .{ .code = .delete } },
            else => if (ctrl and uc >= 1 and uc <= 26)
                Event{ .key = .{ .mods = .{ .ctrl = true }, .code = .{ .char = uc + 'a' - 1 } } }
            else if (uc != 0)
                Event{ .key = .{ .code = .{ .char = uc } } }
            else
                continue,
        };
    }
}

test "keys are read from the bytes a terminal sends" {
    var reader: std.Io.Reader = .fixed("a\xc3\xa9\x1b[A\x1b[3~\x1bOF\r\x7f\x08\x01\x0b\t\x1b[Z\xff");
    const expected = [_]Event{
        .{ .key = .{ .code = .{ .char = 'a' } } },
        .{ .key = .{ .code = .{ .char = 0xe9 } } },
        .{ .key = .{ .code = .up } },
        .{ .key = .{ .code = .delete } },
        .{ .key = .{ .code = .end } },
        .{ .key = .{ .code = .enter } },
        .{ .key = .{ .code = .backspace } },
        .{ .key = .{ .code = .backspace } },
        .{ .key = .{ .mods = .{ .ctrl = true }, .code = .{ .char = 'a' } } },
        .{ .key = .{ .mods = .{ .ctrl = true }, .code = .{ .char = 'k' } } },
        .{ .key = .{ .code = .tab } },
        // A sequence it does not know, and a byte that does not start UTF-8.
        .none,
        .none,
    };
    for (expected) |event| try std.testing.expectEqualDeep(@as(?Event, event), try readKey(&reader));
    try std.testing.expectEqual(@as(?Event, null), try readKey(&reader));

    // An ESC that nothing follows is the Esc key.
    var esc: std.Io.Reader = .fixed("\x1b");
    try std.testing.expectEqualDeep(@as(?Event, .{ .key = .{ .code = .esc } }), try readKey(&esc));
}

test "styledPlaceholders wraps named placeholders via shared parser and preserves escaped braces" {
    try std.testing.expectEqualStrings(
        "var '\x1b[4m{[variable]s}\x1b[0m' at \x1b[4m{[index]d}\x1b[0m ({{run}})",
        comptime styledPlaceholders("var '{[variable]s}' at {[index]d} ({{run}})", .{.underline}),
    );
    try std.testing.expectEqualStrings(
        comptime styledText("[WARN]", .{.yellow}) ++ " low",
        comptime styledLeadingTag("[WARN] low"),
    );
    try std.testing.expectEqualStrings(
        comptime styledText("[dry-run]", .{.fuchsia}) ++ " cmd",
        comptime styledLeadingTag("[dry-run] cmd"),
    );
    try std.testing.expectEqualStrings(
        error_prefix ++ "bad",
        comptime styledLeadingTag("error: bad"),
    );
}
