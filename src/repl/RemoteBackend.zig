//! The REPL's instruments, opened by operord as interactive sessions, so that
//! the REPL never uses an instrument while one of operord's runs does. The
//! sessions belong to the connection: operord closes them when the REPL
//! disconnects, whichever way it ends.
const RemoteBackend = @This();

const std = @import("std");
const protocol = @import("protocol");
const Failure = @import("../repl.zig").Failure;
const Opened = @import("../repl.zig").Opened;

const api = protocol.api;

gpa: std.mem.Allocator,
/// Has said hello.
client: *protocol.Client,
failure: Failure = undefined,

/// The session's number.
pub const Handle = u64;
/// `error.Disconnected`: the connection to operord broke, and with it the
/// sessions. `error.Canceled`: the task running the REPL was canceled.
pub const Error = error{ Failed, OutOfMemory, Disconnected, Canceled };

pub fn list(backend: *RemoteBackend, arena: std.mem.Allocator) Error![]const api.Resource {
    return (try backend.call(arena, .@"resources.list", .{})).resources;
}

pub fn open(backend: *RemoteBackend, arena: std.mem.Allocator, resource: []const u8) Error!Opened(Handle) {
    const opened = try backend.call(arena, .@"session.open", .{ .resource = resource });
    return .{ .handle = opened.session, .canonical = opened.canonical };
}

/// Closes the session. When that fails, operord closes it once the REPL
/// disconnects.
pub fn close(backend: *RemoteBackend, handle: *Handle) void {
    var arena: std.heap.ArenaAllocator = .init(backend.gpa);
    defer arena.deinit();
    _ = backend.call(arena.allocator(), .@"session.close", .{ .session = handle.* }) catch {};
}

pub fn write(backend: *RemoteBackend, arena: std.mem.Allocator, handle: *Handle, data: []const u8) Error!void {
    _ = try backend.call(arena, .@"session.write", .{ .session = handle.*, .data = try .encode(arena, data) });
}

pub fn read(backend: *RemoteBackend, arena: std.mem.Allocator, handle: *Handle) Error![]const u8 {
    const response = try backend.call(arena, .@"session.read", .{ .session = handle.* });
    return backend.decode(arena, response.data);
}

pub fn query(backend: *RemoteBackend, arena: std.mem.Allocator, handle: *Handle, data: []const u8) Error![]const u8 {
    const response = try backend.call(arena, .@"session.query", .{ .session = handle.*, .data = try .encode(arena, data) });
    return backend.decode(arena, response.data);
}

pub fn set(backend: *RemoteBackend, arena: std.mem.Allocator, handle: *Handle, settings: api.SessionSettings) Error!void {
    _ = try backend.call(arena, .@"session.set", .{ .session = handle.*, .settings = settings });
}

fn call(backend: *RemoteBackend, arena: std.mem.Allocator, comptime method: api.Method, params: method.Params()) Error!method.Result() {
    const reply = backend.client.call(arena, method, params) catch |err| switch (err) {
        error.OutOfMemory, error.Canceled => |e| return e,
        else => return error.Disconnected,
    };
    switch (reply) {
        .result => |result| return result,
        .failure => |failure| {
            // A `setup_failed` error, when VISA cannot be loaded, explains
            // itself with events.
            const events = if (failure.data) |data| data.events else &.{};
            backend.failure = if (events.len > 0) .{ .events = events } else .{ .message = failure.message };
            return error.Failed;
        },
    }
}

fn decode(backend: *RemoteBackend, arena: std.mem.Allocator, data: api.Data) Error![]const u8 {
    return data.decode(arena) catch |err| switch (err) {
        error.OutOfMemory => |e| e,
        error.InvalidBase64 => {
            backend.failure = .{ .message = "operord sent a response that is not valid base64" };
            return error.Failed;
        },
    };
}
