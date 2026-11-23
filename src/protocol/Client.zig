//! A connection to operord that sends one request at a time and waits for
//! its response. Notifications that arrive in the meantime are kept for `next`.
const Client = @This();

const std = @import("std");
const serde = @import("serde");
const api = @import("api.zig");
const rpc = @import("rpc.zig");

io: std.Io,
gpa: std.mem.Allocator,
stream: std.Io.net.Stream,
/// Read and write buffers, allocated together.
buffers: []u8,
reader: std.Io.net.Stream.Reader,
writer: std.Io.net.Stream.Writer,
next_id: u64 = 1,
/// Notifications received while waiting for a response, oldest first.
pending: std.ArrayList([]u8) = .empty,

const write_buffer_len = 4096;

/// Connects to the socket at `socket_path`. The first request must be `hello`.
pub fn connect(io: std.Io, gpa: std.mem.Allocator, socket_path: []const u8) !Client {
    const address = try std.Io.net.UnixAddress.init(socket_path);
    return init(io, gpa, try address.connect(io));
}

/// Talks to operord over `stream`, which the client owns from now on, also
/// when this fails. The first request must be `hello`.
pub fn init(io: std.Io, gpa: std.mem.Allocator, stream: std.Io.net.Stream) !Client {
    errdefer stream.close(io);
    // The read buffer holds a whole message and its newline.
    const buffers = try gpa.alloc(u8, rpc.max_message_len + 1 + write_buffer_len);
    return .{
        .io = io,
        .gpa = gpa,
        .stream = stream,
        .buffers = buffers,
        .reader = stream.reader(io, buffers[0 .. rpc.max_message_len + 1]),
        .writer = stream.writer(io, buffers[rpc.max_message_len + 1 ..]),
    };
}

pub fn deinit(client: *Client) void {
    for (client.pending.items) |message| client.gpa.free(message);
    client.pending.deinit(client.gpa);
    client.stream.close(client.io);
    client.gpa.free(client.buffers);
    client.* = undefined;
}

/// Sends a request and waits for its response. Strings in the reply are
/// allocated in `arena`.
pub fn call(
    client: *Client,
    arena: std.mem.Allocator,
    comptime method: api.Method,
    params: method.Params(),
) !api.Reply(method) {
    const id = client.next_id;
    client.next_id += 1;
    try client.send(rpc.Request(method.Params()){ .id = id, .method = @tagName(method), .params = params });

    while (true) {
        const message = try client.receive();
        const header = try serde.json.fromSlice(rpc.Header, arena, message);
        switch (try header.kind()) {
            .notification => try client.pending.append(client.gpa, try client.gpa.dupe(u8, message)),
            .request => return error.UnexpectedMessage,
            .response, .error_response => {
                if (header.id != id) return error.UnexpectedMessage;
                if (header.@"error" != null) {
                    const response = try serde.json.fromSlice(rpc.ErrorResponse(api.ErrorData), arena, message);
                    return .{ .failure = response.@"error" };
                }
                const response = try serde.json.fromSlice(rpc.Response(method.Result()), arena, message);
                return .{ .result = response.result };
            },
        }
    }
}

/// Waits for the next notification. Returns null when operord closes the
/// connection. Strings in the notification are allocated in `arena`.
pub fn next(client: *Client, arena: std.mem.Allocator) !?api.Notification {
    if (client.pending.items.len > 0) {
        const message = client.pending.orderedRemove(0);
        defer client.gpa.free(message);
        return try decodeNotification(arena, message);
    }
    const message = client.receive() catch |err| switch (err) {
        error.ConnectionClosed => return null,
        else => |e| return e,
    };
    return try decodeNotification(arena, message);
}

fn decodeNotification(arena: std.mem.Allocator, message: []const u8) !api.Notification {
    const header = try serde.json.fromSlice(rpc.Header, arena, message);
    if (try header.kind() != .notification) return error.UnexpectedMessage;
    const Tag = std.meta.Tag(api.Notification);
    const tag = std.meta.stringToEnum(Tag, header.method.?) orelse return error.UnknownNotification;
    switch (tag) {
        inline else => |t| {
            const Params = @FieldType(api.Notification, @tagName(t));
            return @unionInit(api.Notification, @tagName(t), try rpc.decodeParams(Params, arena, message));
        },
    }
}

fn send(client: *Client, message: anytype) !void {
    const w = &client.writer.interface;
    rpc.write(w, message) catch |err| switch (err) {
        error.WriteFailed => return client.writer.err.?,
        else => |e| return e,
    };
    w.flush() catch return client.writer.err.?;
}

/// Returns the next message; valid until the next read.
fn receive(client: *Client) ![]u8 {
    const message = client.reader.interface.takeDelimiter('\n') catch |err| switch (err) {
        error.ReadFailed => return client.reader.err.?,
        error.StreamTooLong => return error.MessageTooLong,
    };
    return message orelse error.ConnectionClosed;
}
