//! The interactive sessions a client opens: the requests that open, use and
//! close them, and closing the ones left when the client disconnects.
const std = @import("std");
const protocol = @import("protocol");
const Connection = @import("../Connection.zig");
const EventLog = @import("../EventLog.zig");
const Run = @import("../../executor/Run.zig");
const InstrumentRegistry = @import("../../executor/InstrumentRegistry.zig");
const InstrumentSession = @import("../../executor/InstrumentSession.zig");

const api = protocol.api;
const Failure = Connection.Failure;

pub fn openSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_open.Params) !api.Reply(.@"session.open") {
    const server = conn.server;
    var log: EventLog = .init(arena, server.io);
    const resource_manager = rm: {
        try server.env_mutex.lock(server.io);
        defer server.env_mutex.unlock(server.io);
        break :rm Run.loadVisa(server.env, log.sink()) catch |err| switch (err) {
            error.Diagnosed => return .{ .failure = Connection.setupFailure("VISA could not be loaded", log.pending.items) },
            else => |e| return e,
        };
    };

    const id = server.next_session.fetchAdd(1, .monotonic);
    const owner = try arena.print(session_name, .{ id, conn.client.? });
    try conn.sessions.ensureUnusedCapacity(server.gpa, 1);
    var conflict: InstrumentRegistry.Conflict = undefined;
    const session = InstrumentSession.open(server.gpa, resource_manager, &server.env.registry, params.resource, owner, arena, &conflict) catch |err| return .{ .failure = .{
        .code = switch (err) {
            error.OutOfMemory => |e| return e,
            error.InUse => .instrument_in_use,
            else => .instrument_error,
        },
        .message = try InstrumentSession.describeOpenError(arena, params.resource, err, conflict),
    } };
    conn.sessions.putAssumeCapacityNoClobber(id, session);
    std.log.info("{s} opened {s}", .{ owner, params.resource });
    return .{ .result = .{ .session = id } };
}

pub fn closeSession(conn: *Connection, arena: std.mem.Allocator, params: api.SessionRef) !api.Reply(.@"session.close") {
    var entry = conn.sessions.fetchSwapRemove(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    dropSession(conn, entry.key, &entry.value);
    return .{ .result = .{} };
}

pub fn setSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_set.Params) !api.Reply(.@"session.set") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    session.set(params.settings) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{} };
}

pub fn writeSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_write.Params) !api.Reply(.@"session.write") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    const data = params.data.decode(arena) catch |err| return .{ .failure = try invalidData(err) };
    session.write(data) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{} };
}

pub fn readSession(conn: *Connection, arena: std.mem.Allocator, params: api.SessionRef) !api.Reply(.@"session.read") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    const response = session.read(arena) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{ .data = try .encode(arena, response) } };
}

pub fn querySession(conn: *Connection, arena: std.mem.Allocator, params: api.session_query.Params) !api.Reply(.@"session.query") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    const data = params.data.decode(arena) catch |err| return .{ .failure = try invalidData(err) };
    const response = session.query(arena, data) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{ .data = try .encode(arena, response) } };
}

fn dropSession(conn: *Connection, id: u64, session: *InstrumentSession) void {
    session.close();
    std.log.info(session_name ++ " closed", .{ id, conn.client.? });
}

pub fn closeSessions(conn: *Connection) void {
    for (conn.sessions.keys(), conn.sessions.values()) |id, *session| dropSession(conn, id, session);
    conn.sessions.deinit(conn.server.gpa);
}

/// How a session is named to the runs and sessions that want its
/// instrument: by its number and the client's name.
const session_name = "session {d} ({s})";

fn sessionNotFound(arena: std.mem.Allocator, id: u64) !Failure {
    return .{ .code = .session_not_found, .message = try arena.print("no session {d} on this connection", .{id}) };
}

/// The failure of a session's operation; errors that are not the
/// instrument's own are passed on.
fn instrumentFailure(err: anyerror) anyerror!Failure {
    return switch (err) {
        error.OutOfMemory, error.Canceled => err,
        else => .{ .code = .instrument_error, .message = InstrumentSession.describeError(err) },
    };
}

fn invalidData(err: error{ OutOfMemory, InvalidBase64 }) error{OutOfMemory}!Failure {
    return switch (err) {
        error.OutOfMemory => |e| e,
        error.InvalidBase64 => .{ .code = .invalid_params, .message = "data is not valid base64" },
    };
}
