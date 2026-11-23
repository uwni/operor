//! Connects a page's WebSocket to operord: the JSON-RPC messages pass
//! through unchanged, one WebSocket message per line on operord's socket.
const std = @import("std");
const protocol = @import("protocol");
const Gateway = @import("../Gateway.zig");
const websocket = @import("../websocket.zig");

const rpc = protocol.rpc;

/// Passes messages both ways until either side closes.
pub fn run(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    const Side = union(enum) { browser: void, operord: void };
    var results: [2]Side = undefined;
    var select: std.Io.Select(Side) = .init(io, &results);
    defer select.cancelDiscard();
    select.concurrent(.browser, fromBrowser, .{ gateway, socket, stream }) catch return;
    select.concurrent(.operord, toBrowser, .{ gateway, socket, stream }) catch return;
    // The side that is still open is canceled when this returns.
    _ = select.await() catch {};
}

/// Forwards the browser's messages to operord, one per line.
fn fromBrowser(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    var message: std.ArrayList(u8) = .empty;
    defer message.deinit(gateway.gpa);
    var buffer: [4096]u8 = undefined;
    var writer = stream.writer(io, &buffer);
    while (true) {
        socket.receive(gateway.gpa, &message, rpc.max_message_len) catch |err| {
            const code: websocket.CloseCode, const reason: []const u8 = switch (err) {
                error.ProtocolError => .{ .protocol_error, "the frames broke the WebSocket protocol" },
                error.UnsupportedData => .{ .unsupported_data, "only text messages are accepted" },
                error.InvalidData => .{ .invalid_data, "a text message must be UTF-8" },
                error.MessageTooBig => .{ .too_big, std.fmt.comptimePrint("a message may have at most {Bi}", .{rpc.max_message_len}) },
                // Closed, or the connection is gone.
                else => return,
            };
            socket.close(code, reason) catch {};
            return;
        };
        // operord reads one message per line.
        if (std.mem.indexOfScalar(u8, message.items, '\n') != null) {
            socket.close(.invalid_data, "a message may not contain a line break") catch {};
            return;
        }
        writer.interface.writeAll(message.items) catch return;
        writer.interface.writeByte('\n') catch return;
        writer.interface.flush() catch return;
    }
}

/// Forwards operord's messages to the browser, one per line.
fn toBrowser(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    // A whole message and its newline.
    const buffer = gateway.gpa.alloc(u8, rpc.max_message_len + 1) catch {
        socket.close(.internal_error, "out of memory") catch {};
        return;
    };
    defer gateway.gpa.free(buffer);
    var reader = stream.reader(io, buffer);
    while (true) {
        const line = reader.interface.takeDelimiter('\n') catch |err| switch (err) {
            error.ReadFailed => {
                if (reader.err.? == error.Canceled) return;
                socket.close(.going_away, "lost the connection to operord") catch {};
                return;
            },
            error.StreamTooLong => {
                socket.close(.internal_error, std.fmt.comptimePrint("operord sent a message longer than {Bi}", .{rpc.max_message_len})) catch {};
                return;
            },
        } orelse {
            socket.close(.going_away, "operord closed the connection") catch {};
            return;
        };
        socket.send(line) catch return;
    }
}
