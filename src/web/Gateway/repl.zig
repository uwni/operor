//! The REPL of `operor repl` for the terminal on the page, through the
//! WebSocket at `/repl` (docs/daemon/web-ui.md). The page sends what its
//! terminal sends for the keys typed, in text messages, and the REPL edits
//! its lines from them as it does on a terminal (`LineEditor`). What the
//! REPL prints goes back each time it flushes, in binary messages, because
//! instruments may answer with bytes that are not UTF-8. operord opens the
//! instruments, as it does for `operor repl`, on the gateway's own
//! connection, so they close with the WebSocket.
const std = @import("std");
const protocol = @import("protocol");
const api = @import("../api.zig");
const Gateway = @import("../Gateway.zig");
const websocket = @import("../websocket.zig");
const repl = @import("../../repl.zig");

/// The longest message the page may send.
const max_message_len = protocol.rpc.max_message_len;

/// Runs the REPL until the page sends `quit` or closes the WebSocket. Owns
/// `stream`, the connection to operord.
pub fn run(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream, identity: Gateway.Identity) void {
    const gpa = gateway.gpa;
    var client = protocol.Client.init(gateway.io, gpa, stream) catch {
        socket.close(.internal_error, "out of memory") catch {};
        return;
    };
    defer client.deinit();
    if (!hello(gateway, &client, socket, identity)) return;

    var input_buffer: [repl.stdin_buffer_bytes]u8 = undefined;
    var output_buffer: [4096]u8 = undefined;
    var terminal: Terminal = .init(gpa, socket, &input_buffer, &output_buffer);
    defer terminal.deinit();
    var backend: repl.RemoteBackend = .{ .gpa = gpa, .client = &client };
    repl.run(gpa, &backend, null, &terminal.input, &terminal.output, .{ .stream = &terminal.input }) catch |err| {
        var reason_buffer: [123]u8 = undefined;
        const code: websocket.CloseCode, const reason: []const u8 = switch (err) {
            error.ReadFailed => return socket.closeFor(terminal.receive_error.?, max_message_len),
            // The WebSocket is gone, or `operor web` is stopping.
            error.WriteFailed, error.Canceled => return,
            error.Disconnected => .{ .going_away, lostConnectionReason(&reason_buffer, gateway.options.daemon_exe_name) },
            error.OutOfMemory => .{ .internal_error, "out of memory" },
            else => |e| .{ .internal_error, @errorName(e) },
        };
        socket.close(code, reason) catch {};
        return;
    };
    socket.close(.normal, "the REPL ended") catch {};
}

fn lostConnectionReason(buffer: *[123]u8, daemon_exe_name: []const u8) []const u8 {
    return std.fmt.bufPrint(buffer, "lost the connection to {s}", .{daemon_exe_name}) catch buffer;
}

/// Says hello to operord, as the page does on its own connection. When
/// operord refuses, says why to the page and returns false.
fn hello(gateway: *Gateway, client: *protocol.Client, socket: *websocket.Socket, identity: Gateway.Identity) bool {
    var arena_state: std.heap.ArenaAllocator = .init(gateway.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var reason_buffer: [123]u8 = undefined;
    const refusal: []const u8 = refusal: {
        const name = api.replClientName(arena, gateway.options.exe_name, gateway.options.version) catch break :refusal "out of memory";
        const reply = client.call(arena, .hello, .{
            .protocol = protocol.api.version,
            .client = name,
            .user = identity.user,
            .role = identity.role,
        }) catch |err| switch (err) {
            error.OutOfMemory => break :refusal "out of memory",
            else => break :refusal lostConnectionReason(&reason_buffer, gateway.options.daemon_exe_name),
        };
        switch (reply) {
            .result => return true,
            .failure => |failure| break :refusal failure.message,
        }
    };
    socket.close(.internal_error, refusal) catch {};
    return false;
}

/// The REPL's input and output on the WebSocket.
const Terminal = struct {
    gpa: std.mem.Allocator,
    socket: *websocket.Socket,
    /// The page's last message: keys, which the REPL reads.
    message: std.ArrayList(u8) = .empty,
    /// How much of `message` the REPL has read.
    message_read: usize = 0,
    /// Why the page's next message could not be received.
    receive_error: ?websocket.ReceiveError = null,
    /// What the REPL printed since it last flushed.
    printed: std.Io.Writer.Allocating,
    /// Reads the keys the page sends.
    input: std.Io.Reader,
    /// Sends the page what the REPL prints, when it flushes.
    output: std.Io.Writer,

    fn init(gpa: std.mem.Allocator, socket: *websocket.Socket, input_buffer: []u8, output_buffer: []u8) Terminal {
        return .{
            .gpa = gpa,
            .socket = socket,
            .printed = .init(gpa),
            .input = .{ .vtable = &.{ .stream = stream }, .buffer = input_buffer, .seek = 0, .end = 0 },
            .output = .{ .vtable = &.{ .drain = drain, .flush = flush }, .buffer = output_buffer },
        };
    }

    fn deinit(terminal: *Terminal) void {
        terminal.message.deinit(terminal.gpa);
        terminal.printed.deinit();
    }

    fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const terminal: *Terminal = @alignCast(@fieldParentPtr("input", r));
        while (terminal.message_read == terminal.message.items.len) {
            terminal.socket.receive(terminal.gpa, &terminal.message, max_message_len) catch |err| switch (err) {
                // Closing the WebSocket ends the REPL's input.
                error.Closed, error.EndOfStream => return error.EndOfStream,
                else => |e| {
                    terminal.receive_error = e;
                    return error.ReadFailed;
                },
            };
            terminal.message_read = 0;
        }
        const n = try w.write(limit.slice(terminal.message.items[terminal.message_read..]));
        terminal.message_read += n;
        return n;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const terminal: *Terminal = @alignCast(@fieldParentPtr("output", w));
        try terminal.printed.writer.writeAll(w.buffered());
        w.end = 0;
        return terminal.printed.writer.writeSplat(data, splat);
    }

    fn flush(w: *std.Io.Writer) std.Io.Writer.Error!void {
        const terminal: *Terminal = @alignCast(@fieldParentPtr("output", w));
        try terminal.printed.writer.writeAll(w.buffered());
        w.end = 0;
        const printed = terminal.printed.written();
        if (printed.len == 0) return;
        terminal.socket.send(printed, .binary) catch return error.WriteFailed;
        terminal.printed.clearRetainingCapacity();
    }
};
