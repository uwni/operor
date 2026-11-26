//! Connects a page's WebSocket to operord: the JSON-RPC messages pass
//! through unchanged, one WebSocket message per line on operord's socket.
const std = @import("std");
const protocol = @import("protocol");
const Gateway = @import("../Gateway.zig");
const websocket = @import("../websocket.zig");

const rpc = protocol.rpc;

/// Passes messages both ways until either side closes. Owns `stream`,
/// the connection to operord.
pub fn run(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    defer stream.close(io);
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
            socket.closeFor(err, rpc.max_message_len);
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
    const daemon_name = gateway.options.daemon_exe_name;
    var reason_buffer: [123]u8 = undefined;
    while (true) {
        const line = reader.interface.takeDelimiter('\n') catch |err| switch (err) {
            error.ReadFailed => {
                if (reader.err.? == error.Canceled) return;
                const reason = std.fmt.bufPrint(&reason_buffer, "lost the connection to {s}", .{daemon_name}) catch &reason_buffer;
                socket.close(.going_away, reason) catch {};
                return;
            },
            error.StreamTooLong => {
                const reason = std.fmt.bufPrint(&reason_buffer, "{s} sent a message longer than {Bi}", .{ daemon_name, rpc.max_message_len }) catch &reason_buffer;
                socket.close(.internal_error, reason) catch {};
                return;
            },
        } orelse {
            const reason = std.fmt.bufPrint(&reason_buffer, "{s} closed the connection", .{daemon_name}) catch &reason_buffer;
            socket.close(.going_away, reason) catch {};
            return;
        };
        socket.send(line, .text) catch return;
    }
}
