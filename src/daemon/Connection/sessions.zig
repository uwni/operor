//! The interactive sessions a client opens: the requests that open, use and
//! close them, and closing the ones left when the client disconnects.
const std = @import("std");
const protocol = @import("protocol");
const Connection = @import("../Connection.zig");
const EventLog = @import("../EventLog.zig");
const Run = @import("../../executor/Run.zig");
const InstrumentRegistry = @import("../../executor/InstrumentRegistry.zig");
const InstrumentSession = @import("../../executor/InstrumentSession.zig");
const event = @import("../../executor/event.zig");
const Adapter = @import("../../adapter/Adapter.zig");
const adapter_parse = @import("../../adapter/parse.zig");

const api = protocol.api;
const Failure = Connection.Failure;

pub fn openSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_open.Params) !api.Reply(.@"session.open") {
    if (params.adapter_dir) |dir| if (try Connection.relativePath(arena, &.{dir})) |failure| return .{ .failure = failure };
    const server = conn.server;
    var log: EventLog = .init(arena, server.io);
    var adapter = loadAdapter(conn, arena, params, log.sink()) catch |err| switch (err) {
        error.NoAdapterDir => return .{ .failure = .{ .code = .invalid_params, .message = "an adapter needs adapter_dir" } },
        error.Diagnosed => return .{ .failure = Connection.setupFailure("the adapter could not be loaded", log.pending.items) },
        else => |e| return e,
    };
    // Unless the session takes it.
    defer if (adapter) |*loaded| loaded.deinit();
    const resource_manager = rm: {
        try server.env_mutex.lock(server.io);
        defer server.env_mutex.unlock(server.io);
        break :rm Run.loadVisa(server.env, log.sink()) catch |err| switch (err) {
            error.Diagnosed => return .{ .failure = Connection.setupFailure("VISA could not be loaded", log.pending.items) },
            else => |e| return e,
        };
    };

    const id = server.next_session.fetchAdd(1, .monotonic);
    const owner = if (conn.owner) |user|
        try arena.print(session_name ++ " by {s}", .{ id, conn.client.?, user })
    else
        try arena.print(session_name, .{ id, conn.client.? });
    try conn.sessions.ensureUnusedCapacity(server.gpa, 1);
    var conflict: InstrumentRegistry.Conflict = undefined;
    const session = InstrumentSession.open(server.gpa, resource_manager, &server.env.registry, params.resource, owner, adapter, params.settings, arena, &conflict) catch |err| return .{ .failure = .{
        .code = switch (err) {
            error.OutOfMemory => |e| return e,
            error.InUse => .instrument_in_use,
            else => .instrument_error,
        },
        .message = try InstrumentSession.describeOpenError(arena, params.resource, err, conflict),
    } };
    adapter = null;
    conn.sessions.putAssumeCapacityNoClobber(id, session);
    std.log.info("{s} opened {s}", .{ owner, params.resource });
    return .{ .result = .{
        .session = id,
        .canonical = try arena.dupe(u8, session.claim),
        .owner = if (conn.owner) |user| try arena.dupe(u8, user) else null,
    } };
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

/// The adapter that `params` names, if it names one, in `adapter_dir`, which
/// `openSession` found absolute. A directory that cannot be opened is
/// reported to `sink` as a `setup_error` event and problems in the adapter
/// as `diagnostic` events, followed by `error.Diagnosed`.
fn loadAdapter(conn: *Connection, arena: std.mem.Allocator, params: api.session_open.Params, sink: event.EventSink) !?Adapter {
    const name = params.adapter orelse return null;
    const dir_path = params.adapter_dir orelse return error.NoAdapterDir;
    const io = conn.server.io;
    var dir = std.Io.Dir.openDirAbsolute(io, dir_path, .{}) catch |err| {
        sink.emit(&.{ .setup_error = .{ .adapter_dir = .{ .path = dir_path, .err = @errorName(err) } } });
        return error.Diagnosed;
    };
    defer dir.close(io);
    var diagnostics: event.DiagnosticEvents = .{ .sink = sink, .file_path = try std.Io.Dir.path.join(arena, &.{ dir_path, name }) };
    return adapter_parse.parseAdapterInDir(conn.server.gpa, io, dir, name, diagnostics.reporter().withContext(.{ .adapter_name = name })) catch |err| switch (err) {
        error.AnalysisFail => error.Diagnosed,
        else => |e| e,
    };
}

pub fn callSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_call.Params) !api.Reply(.@"session.call") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    // Explains arguments that do not fit the command.
    var log: EventLog = .init(arena, conn.server.io);
    const adapter_path = if (session.adapter) |adapter| adapter.path else "";
    var diagnostics: event.DiagnosticEvents = .{ .sink = log.sink(), .file_path = adapter_path };
    const reporter = diagnostics.reporter().withContext(.{ .adapter_name = std.Io.Dir.path.basename(adapter_path) });
    var mismatch: []const u8 = "";
    const value = session.call(arena, params.command, params.args, reporter, &mismatch) catch |err| return .{ .failure = switch (err) {
        error.OutOfMemory, error.Canceled => |e| return e,
        error.NoAdapter => .{ .code = .invalid_params, .message = try arena.print("session {d} was opened without an adapter", .{params.session}) },
        error.UnknownCommand => .{ .code = .invalid_params, .message = try arena.print("the adapter has no command '{s}'", .{params.command}) },
        error.DuplicateArgument => .{ .code = .invalid_params, .message = "an argument is given more than once" },
        error.NotConstant => .{ .code = .invalid_params, .message = "the arguments must be constants" },
        error.AnalysisFail => .{
            .code = .invalid_params,
            .message = try arena.print("command '{s}' cannot be sent with these arguments", .{params.command}),
            .data = .{ .events = log.pending.items },
        },
        error.InvalidOptionValue, error.MissingListSeparator => .{
            .code = .invalid_params,
            .message = try arena.print("command '{s}' cannot format its arguments: {s}", .{ params.command, @errorName(err) }),
        },
        error.ResponseMismatch => .{ .code = .response_mismatch, .message = try describeMismatch(arena, mismatch) },
        else => try instrumentFailure(err),
    } };
    return .{ .result = .{ .value = value } };
}

/// Quotes at most this much of a response that does not fit `read`.
const max_quoted_response = 120;

fn describeMismatch(arena: std.mem.Allocator, reply: []const u8) ![]const u8 {
    const quoted = reply[0..@min(reply.len, max_quoted_response)];
    const more = if (quoted.len < reply.len) "…" else "";
    return arena.print("the response \"{f}{s}\" does not have the form that the command's read gives", .{ std.zig.fmtString(quoted), more });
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
