//! POSIX terminal raw mode (`termios`) and key input for `tty.zig`.
const std = @import("std");
const posix = std.posix;
const tty = @import("../tty.zig");

pub const RawTerm = struct {
    original: posix.termios,
    handle: posix.fd_t,

    pub fn disableRawMode(self: *RawTerm) !void {
        try posix.tcsetattr(self.handle, .FLUSH, self.original);
    }
};

pub fn enableRawMode(handle: posix.fd_t) !RawTerm {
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

pub fn readTerminalKey(_: std.Io.File, reader: *std.Io.Reader) std.Io.Reader.Error!?tty.Event {
    return tty.readKey(reader);
}
