//! Connects a page's WebSocket to operord: JSON-RPC messages pass through
//! one WebSocket message per line on operord's socket, except `hello`, whose
//! `user` and `role` fields are always stripped/overwritten with the gateway's
//! authenticated identity so browsers cannot spoof another user or admin role.
const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Gateway = @import("../Gateway.zig");
const websocket = @import("../websocket.zig");

const api = protocol.api;
const rpc = protocol.rpc;

/// Passes messages both ways until either side closes. Owns `stream`,
/// the connection to operord.
pub fn run(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream, identity: Gateway.Identity) void {
    const io = gateway.io;
    defer stream.close(io);
    const Side = union(enum) { browser: void, operord: void };
    var results: [2]Side = undefined;
    var select: std.Io.Select(Side) = .init(io, &results);
    defer select.cancelDiscard();
    select.concurrent(.browser, fromBrowser, .{ gateway, socket, stream, identity }) catch return;
    select.concurrent(.operord, toBrowser, .{ gateway, socket, stream }) catch return;
    // The side that is still open is canceled when this returns.
    _ = select.await() catch {};
}

/// Forwards the browser's messages to operord, one per line, enforcing
/// gateway-authenticated identity on every `hello` request.
fn fromBrowser(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream, identity: Gateway.Identity) void {
    const io = gateway.io;
    var message: std.ArrayList(u8) = .empty;
    defer message.deinit(gateway.gpa);
    var arena: std.heap.ArenaAllocator = .init(gateway.gpa);
    defer arena.deinit();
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
        defer _ = arena.reset(.retain_capacity);
        const outbound = sanitizeClientMessage(arena.allocator(), message.items, identity) catch {
            socket.close(.internal_error, "out of memory") catch {};
            return;
        };
        writer.interface.writeAll(outbound) catch return;
        writer.interface.writeByte('\n') catch return;
        writer.interface.flush() catch return;
    }
}

/// Rewrites any `hello` request so `params.user` and `params.role` always
/// equal `identity` (stripping any browser-supplied values). Non-`hello`
/// messages and malformed frames pass through unchanged so operord responds
/// with its standard JSON-RPC errors.
pub fn sanitizeClientMessage(arena: std.mem.Allocator, raw: []const u8, identity: Gateway.Identity) std.mem.Allocator.Error![]const u8 {
    const header = serde.json.fromSlice(rpc.Header, arena, raw) catch return raw;
    const method = header.method orelse return raw;
    if (!std.mem.eql(u8, method, "hello")) return raw;

    var req = serde.json.fromSlice(rpc.Request(api.hello.Params), arena, raw) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return raw,
    };
    req.params.user = identity.user;
    req.params.role = identity.role;
    return serde.json.toSlice(arena, req) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return raw,
    };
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

test "sanitizeClientMessage strips or overwrites spoofed hello user and role" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const spoofed = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"hello\",\"params\":{\"protocol\":2,\"client\":\"web\",\"user\":\"root\",\"role\":\"admin\"}}";

    // Single-token mode: spoofed fields are stripped to null.
    const stripped = try sanitizeClientMessage(arena, spoofed, .{ .user = null, .role = null });
    const parsed_stripped = try serde.json.fromSlice(rpc.Request(api.hello.Params), arena, stripped);
    try std.testing.expectEqual(@as(?[]const u8, null), parsed_stripped.params.user);
    try std.testing.expectEqual(@as(?protocol.Config.Role, null), parsed_stripped.params.role);

    // Multi-user mode: spoofed fields are replaced with authenticated user & role.
    const forced = try sanitizeClientMessage(arena, spoofed, .{ .user = "bob", .role = .user });
    const parsed_forced = try serde.json.fromSlice(rpc.Request(api.hello.Params), arena, forced);
    try std.testing.expectEqualStrings("bob", parsed_forced.params.user.?);
    try std.testing.expectEqual(protocol.Config.Role.user, parsed_forced.params.role.?);

    // Non-hello requests pass through untouched.
    const other = "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"run.list\",\"params\":{}}";
    try std.testing.expectEqualStrings(other, try sanitizeClientMessage(arena, other, .{ .user = "bob", .role = .user }));
}
