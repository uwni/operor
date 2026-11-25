//! A WebSocket that one task reads and several tasks write. std's
//! `WebSocket.readSmallMessage` only accepts messages that arrive in one
//! frame and fit in the read buffer, but RFC 6455 lets a browser split a
//! message into frames (section 5.4), so messages are read here frame by
//! frame. Writing uses std's `WebSocket.writeMessage`.
const std = @import("std");

const WebSocket = std.http.Server.WebSocket;
const Opcode = WebSocket.Opcode;

/// Status codes to close a connection with (RFC 6455, section 7.4.1).
pub const CloseCode = enum(u16) {
    normal = 1000,
    going_away = 1001,
    protocol_error = 1002,
    unsupported_data = 1003,
    invalid_data = 1007,
    too_big = 1009,
    internal_error = 1011,
};

pub const ReceiveError = error{
    /// The peer closed the connection; the close frame has been answered.
    Closed,
    /// The peer broke the protocol, e.g. sent an unmasked frame.
    ProtocolError,
    /// A binary message; only text messages are accepted.
    UnsupportedData,
    /// A text message that is not UTF-8.
    InvalidData,
    MessageTooBig,
    /// The connection broke.
    ReadFailed,
    EndOfStream,
    WriteFailed,
    OutOfMemory,
    Canceled,
};

/// What a message the gateway sends holds.
pub const Kind = enum {
    /// UTF-8 text.
    text,
    /// Bytes, which the page decodes itself.
    binary,
};

pub const Socket = struct {
    ws: WebSocket,
    io: std.Io,
    /// Serializes writes to `ws.output`.
    write_mutex: std.Io.Mutex = .init,

    /// Sends a message.
    pub fn send(socket: *Socket, message: []const u8, kind: Kind) (error{Canceled} || std.Io.Writer.Error)!void {
        try socket.write_mutex.lock(socket.io);
        defer socket.write_mutex.unlock(socket.io);
        try socket.ws.writeMessage(message, switch (kind) {
            .text => .text,
            .binary => .binary,
        });
    }

    /// Sends a close frame. `reason` is cut to the 123 bytes a close frame
    /// has room for.
    pub fn close(socket: *Socket, code: CloseCode, reason: []const u8) (error{Canceled} || std.Io.Writer.Error)!void {
        var payload: [125]u8 = undefined;
        std.mem.writeInt(u16, payload[0..2], @backingInt(code), .big);
        const len = @min(reason.len, payload.len - 2);
        @memcpy(payload[2..][0..len], reason[0..len]);
        try socket.write_mutex.lock(socket.io);
        defer socket.write_mutex.unlock(socket.io);
        try socket.ws.writeMessage(payload[0 .. 2 + len], .connection_close);
    }

    /// Reads the next text message into `message`, which is cleared first.
    /// Answers pings while waiting, and answers a close frame before failing
    /// with `error.Closed`. A message longer than `max_len` fails with
    /// `error.MessageTooBig` before it is read.
    pub fn receive(socket: *Socket, gpa: std.mem.Allocator, message: *std.ArrayList(u8), max_len: usize) ReceiveError!void {
        const in = socket.ws.input;
        message.clearRetainingCapacity();
        var opcode: ?Opcode = null;
        while (true) {
            const frame = try Frame.read(in);
            switch (frame.opcode) {
                .ping, .pong, .connection_close => {
                    // Control frames may come between the frames of a message.
                    if (!frame.fin or frame.len > 125) return error.ProtocolError;
                    var buffer: [125]u8 = undefined;
                    const payload = buffer[0..@intCast(frame.len)];
                    try in.readSliceAll(payload);
                    frame.unmask(payload);
                    switch (frame.opcode) {
                        .ping => try socket.writeControl(payload, .pong),
                        .connection_close => {
                            // Answer with the peer's status code, as section 5.5.1 asks.
                            try socket.writeControl(payload[0..@min(payload.len, 2)], .connection_close);
                            return error.Closed;
                        },
                        else => {},
                    }
                    continue;
                },
                .text, .binary => {
                    if (opcode != null) return error.ProtocolError;
                    opcode = frame.opcode;
                },
                .continuation => if (opcode == null) return error.ProtocolError,
                _ => return error.ProtocolError,
            }
            if (frame.len > max_len - message.items.len) return error.MessageTooBig;
            const len: usize = @intCast(frame.len);
            try message.ensureUnusedCapacity(gpa, len);
            const payload = message.unusedCapacitySlice()[0..len];
            try in.readSliceAll(payload);
            frame.unmask(payload);
            message.items.len += len;
            if (frame.fin) break;
        }
        if (opcode.? != .text) return error.UnsupportedData;
        if (!std.unicode.utf8ValidateSlice(message.items)) return error.InvalidData;
    }

    /// Closes the connection with the status code that says why `receive`
    /// failed with `err`, under the limit `max_len`, when the peer broke the
    /// rules or memory ran out. Does nothing when the connection is closed
    /// or gone, or the task was canceled.
    pub fn closeFor(socket: *Socket, err: ReceiveError, max_len: usize) void {
        var reason_buffer: [64]u8 = undefined;
        const code: CloseCode, const reason: []const u8 = switch (err) {
            error.ProtocolError => .{ .protocol_error, "the frames broke the WebSocket protocol" },
            error.UnsupportedData => .{ .unsupported_data, "only text messages are accepted" },
            error.InvalidData => .{ .invalid_data, "a text message must be UTF-8" },
            error.MessageTooBig => .{ .too_big, std.fmt.bufPrint(&reason_buffer, "a message may have at most {Bi}", .{max_len}) catch unreachable },
            error.OutOfMemory => .{ .internal_error, "out of memory" },
            error.Closed, error.ReadFailed, error.EndOfStream, error.WriteFailed, error.Canceled => return,
        };
        socket.close(code, reason) catch {};
    }

    fn writeControl(socket: *Socket, payload: []const u8, opcode: Opcode) (error{Canceled} || std.Io.Writer.Error)!void {
        try socket.write_mutex.lock(socket.io);
        defer socket.write_mutex.unlock(socket.io);
        try socket.ws.writeMessage(payload, opcode);
    }
};

/// The header of a frame a client sent.
const Frame = struct {
    fin: bool,
    opcode: Opcode,
    len: u64,
    mask: [4]u8,

    fn read(in: *std.Io.Reader) error{ ProtocolError, ReadFailed, EndOfStream }!Frame {
        const header = try in.takeArray(2);
        const h0: WebSocket.Header0 = @bitCast(header[0]);
        const h1: WebSocket.Header1 = @bitCast(header[1]);
        // No extension that uses these bits was agreed on.
        if (h0.rsv1 != 0 or h0.rsv2 != 0 or h0.rsv3 != 0) return error.ProtocolError;
        // Clients must mask every frame (section 5.1).
        if (!h1.mask) return error.ProtocolError;
        const len: u64 = switch (h1.payload_len) {
            .len16 => try in.takeInt(u16, .big),
            .len64 => try in.takeInt(u64, .big),
            else => @backingInt(h1.payload_len),
        };
        return .{ .fin = h0.fin, .opcode = h0.opcode, .len = len, .mask = (try in.takeArray(4)).* };
    }

    fn unmask(frame: Frame, payload: []u8) void {
        for (payload, 0..) |*byte, i| byte.* ^= frame.mask[i % 4];
    }
};

/// A frame as a browser sends it: masked.
fn clientFrame(gpa: std.mem.Allocator, out: *std.ArrayList(u8), fin: bool, opcode: Opcode, payload: []const u8) !void {
    const mask = [4]u8{ 0x37, 0xfa, 0x21, 0x3d };
    const h0: WebSocket.Header0 = .{ .opcode = opcode, .fin = fin };
    try out.append(gpa, @bitCast(h0));
    if (payload.len < 126) {
        try out.append(gpa, 0x80 | @as(u8, @intCast(payload.len)));
    } else {
        try out.append(gpa, 0x80 | 126);
        var len: [2]u8 = undefined;
        std.mem.writeInt(u16, &len, @intCast(payload.len), .big);
        try out.appendSlice(gpa, &len);
    }
    try out.appendSlice(gpa, &mask);
    for (payload, 0..) |byte, i| try out.append(gpa, byte ^ mask[i % 4]);
}

const TestSocket = struct {
    input: std.Io.Reader,
    output: std.Io.Writer.Allocating,
    socket: Socket,
    message: std.ArrayList(u8) = .empty,

    fn init(self: *TestSocket, bytes: []const u8) void {
        self.input = .fixed(bytes);
        self.output = .init(std.testing.allocator);
        self.socket = .{ .ws = .{ .key = "", .input = &self.input, .output = &self.output.writer }, .io = std.testing.io };
        self.message = .empty;
    }

    fn deinit(self: *TestSocket) void {
        self.output.deinit();
        self.message.deinit(std.testing.allocator);
    }

    fn receive(self: *TestSocket, max_len: usize) ReceiveError![]const u8 {
        try self.socket.receive(std.testing.allocator, &self.message, max_len);
        return self.message.items;
    }
};

test "a message split into frames is put back together, and pings are answered on the way" {
    const gpa = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(gpa);
    const long: [300]u8 = @splat('x');
    try clientFrame(gpa, &bytes, false, .text, "{\"jsonrpc\":");
    try clientFrame(gpa, &bytes, true, .ping, "are you there");
    try clientFrame(gpa, &bytes, false, .continuation, "\"2.0\",\"x\":\"" ++ long);
    try clientFrame(gpa, &bytes, true, .continuation, "\"}");
    try clientFrame(gpa, &bytes, true, .text, "second");

    var t: TestSocket = undefined;
    t.init(bytes.items);
    defer t.deinit();
    try std.testing.expectEqualStrings("{\"jsonrpc\":\"2.0\",\"x\":\"" ++ long ++ "\"}", try t.receive(1 << 20));
    try std.testing.expectEqualStrings("second", try t.receive(1 << 20));
    // The pong carries the ping's payload, unmasked.
    try std.testing.expectEqualStrings("\x8a\x0dare you there", t.output.written());
    try std.testing.expectError(error.EndOfStream, t.receive(1 << 20));
}

test "a close frame is answered with the same status code" {
    const gpa = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(gpa);
    try clientFrame(gpa, &bytes, true, .connection_close, "\x03\xe8bye");

    var t: TestSocket = undefined;
    t.init(bytes.items);
    defer t.deinit();
    try std.testing.expectError(error.Closed, t.receive(1 << 20));
    try std.testing.expectEqualStrings("\x88\x02\x03\xe8", t.output.written());
}

test "messages that break the rules are refused" {
    const gpa = std.testing.allocator;
    const Case = struct { ReceiveError, []const u8 };
    var cases: [4]Case = undefined;
    var buffers: [4]std.ArrayList(u8) = @splat(.empty);
    defer for (&buffers) |*b| b.deinit(gpa);

    // Longer than allowed, across frames.
    try clientFrame(gpa, &buffers[0], false, .text, "12345");
    try clientFrame(gpa, &buffers[0], true, .continuation, "678");
    cases[0] = .{ error.MessageTooBig, buffers[0].items };
    // Text that is not UTF-8.
    try clientFrame(gpa, &buffers[1], true, .text, "\xff\xfe");
    cases[1] = .{ error.InvalidData, buffers[1].items };
    // A binary message.
    try clientFrame(gpa, &buffers[2], true, .binary, "\x00");
    cases[2] = .{ error.UnsupportedData, buffers[2].items };
    // An unmasked frame.
    try buffers[3].appendSlice(gpa, "\x81\x02hi");
    cases[3] = .{ error.ProtocolError, buffers[3].items };

    for (cases) |case| {
        var t: TestSocket = undefined;
        t.init(case[1]);
        defer t.deinit();
        try std.testing.expectError(case[0], t.receive(7));
    }
}

test "close frames carry the status code and the reason" {
    var t: TestSocket = undefined;
    t.init("");
    defer t.deinit();
    try t.socket.close(.going_away, "operord closed the connection");
    try std.testing.expectEqualStrings("\x88\x1f\x03\xe9operord closed the connection", t.output.written());
}
