//! JSON-RPC 2.0 messages, one per line.
const std = @import("std");
const serde = @import("serde");

/// Longest message, without its newline, that either side accepts. A peer
/// that sends a longer one is disconnected.
pub const max_message_len = 1 << 20;

pub fn Request(comptime Params: type) type {
    return struct {
        jsonrpc: []const u8 = "2.0",
        id: u64,
        method: []const u8,
        params: Params,
    };
}

/// A message the receiver does not answer.
pub fn Notification(comptime Params: type) type {
    return struct {
        jsonrpc: []const u8 = "2.0",
        method: []const u8,
        params: Params,
    };
}

pub fn Response(comptime Result: type) type {
    return struct {
        jsonrpc: []const u8 = "2.0",
        id: u64,
        result: Result,
    };
}

pub fn ErrorResponse(comptime Data: type) type {
    return struct {
        jsonrpc: []const u8 = "2.0",
        /// Null when the request was too broken to read its `id`.
        id: ?u64,
        @"error": Error(Data),
    };
}

pub fn Error(comptime Data: type) type {
    return struct {
        code: Code,
        message: []const u8,
        data: ?Data = null,
    };
}

pub const Code = enum(i32) {
    parse_error = -32700,
    invalid_request = -32600,
    method_not_found = -32601,
    invalid_params = -32602,
    internal_error = -32603,

    // JSON-RPC leaves -32000 to -32099 to the server.

    /// The first request on a connection must be `hello`.
    hello_required = -32000,
    /// Client and server speak incompatible versions of the protocol.
    protocol_mismatch = -32001,
    run_not_found = -32002,
    /// The request needs a run that has finished, or no runs at all.
    run_active = -32003,
    /// The run or recipe could not be prepared; `data.events` says why.
    setup_failed = -32004,
    already_subscribed = -32005,
    /// The connection has no interactive session with that number.
    session_not_found = -32006,
    /// A run or another session uses the instrument; the message says which.
    instrument_in_use = -32007,
    /// VISA could not open the instrument, also when another program uses
    /// it, or an operation on it failed; the message says what happened.
    instrument_error = -32008,
    /// The instrument's response to `session.call` does not have the form
    /// that the command's `read` gives; the message quotes it.
    response_mismatch = -32009,
    /// The caller does not own the run and does not have admin privileges.
    permission_denied = -32010,
    _,

    pub const serde = .{ .enum_repr = .integer };
};

/// The members that tell requests, notifications and responses apart. Decode
/// this first, then the whole message as the type it turned out to be.
pub const Header = struct {
    jsonrpc: []const u8,
    id: ?u64 = null,
    method: ?[]const u8 = null,
    @"error": ?Error(struct {}) = null,

    pub const Kind = enum { request, notification, response, error_response };

    pub fn kind(header: Header) error{InvalidMessage}!Kind {
        if (!std.mem.eql(u8, header.jsonrpc, "2.0")) return error.InvalidMessage;
        if (header.method != null) return if (header.id != null) .request else .notification;
        if (header.@"error" != null) return .error_response;
        if (header.id != null) return .response;
        return error.InvalidMessage;
    }
};

/// Decodes the `params` of a request or notification. Strings are copied
/// into `arena`.
pub fn decodeParams(comptime Params: type, arena: std.mem.Allocator, message: []const u8) !Params {
    const Body = struct { params: Params };
    return (try serde.json.fromSlice(Body, arena, message)).params;
}

/// Writes `message` as one line, without flushing.
pub fn write(writer: *std.Io.Writer, message: anytype) !void {
    try serde.json.toWriter(writer, message);
    try writer.writeByte('\n');
}

/// The start of a notification whose `params` are written separately, as
/// JSON that is already serialized. `notification_end` follows them. operord
/// sends a run's events this way, straight from the run's record on disk.
pub fn notificationStart(comptime method: []const u8) []const u8 {
    return "{\"jsonrpc\":\"2.0\",\"method\":\"" ++ method ++ "\",\"params\":";
}

pub const notification_end = "}\n";

test "notifications put together from serialized params decode like any other" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const message = comptime notificationStart("run.event") ++ "{\"run\":\"r1\",\"seq\":3}" ++ notification_end;
    const header = try serde.json.fromSlice(Header, arena.allocator(), message[0 .. message.len - 1]);
    try std.testing.expectEqual(Header.Kind.notification, try header.kind());
    try std.testing.expectEqualStrings("run.event", header.method.?);
    const params = try decodeParams(struct { run: []const u8, seq: u64 }, arena.allocator(), message);
    try std.testing.expectEqual(@as(u64, 3), params.seq);
}

test "messages are told apart by their header" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cases = [_]struct { []const u8, Header.Kind }{
        .{ "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"hello\",\"params\":{}}", .request },
        .{ "{\"jsonrpc\":\"2.0\",\"method\":\"run.event\",\"params\":{}}", .notification },
        .{ "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}", .response },
        .{ "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32700,\"message\":\"x\"}}", .error_response },
    };
    for (cases) |case| {
        const header = try serde.json.fromSlice(Header, a, case[0]);
        try std.testing.expectEqual(case[1], try header.kind());
    }
    const old = try serde.json.fromSlice(Header, a, "{\"jsonrpc\":\"1.0\",\"id\":1,\"method\":\"x\"}");
    try std.testing.expectError(error.InvalidMessage, old.kind());
}

test "an error response round-trips its code and data" {
    const gpa = std.testing.allocator;
    const Data = struct { reason: []const u8 };
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try write(&out.writer, ErrorResponse(Data){
        .id = 3,
        .@"error" = .{ .code = .run_not_found, .message = "no run", .data = .{ .reason = "gone" } },
    });
    try std.testing.expectEqualStrings(
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{\"code\":-32002,\"message\":\"no run\",\"data\":{\"reason\":\"gone\"}}}\n",
        out.written(),
    );

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const parsed = try serde.json.fromSlice(ErrorResponse(Data), arena.allocator(), out.written());
    try std.testing.expectEqual(Code.run_not_found, parsed.@"error".code);
    try std.testing.expectEqualStrings("gone", parsed.@"error".data.?.reason);
}
