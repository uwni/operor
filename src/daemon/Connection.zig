//! One client of operord: reads its requests and answers them, pushes the
//! events and frames of the runs it subscribed to, and owns the interactive
//! sessions it opened.
const Connection = @This();

const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Server = @import("Server.zig");
const EventLog = @import("EventLog.zig");
const Run = @import("../executor/Run.zig");
const InstrumentSession = @import("../executor/InstrumentSession.zig");
const recipe = @import("../recipe/root.zig");
const adapter_info = @import("adapter_info.zig");
const sessions_mod = @import("Connection/sessions.zig");
const subscriptions_mod = @import("Connection/subscriptions.zig");

const api = protocol.api;
const rpc = protocol.rpc;
pub const Failure = rpc.Error(api.ErrorData);

const read_buffer_len = rpc.max_message_len + 1;
const write_buffer_len = 4096;

server: *Server,
writer: std.Io.net.Stream.Writer,
/// Serializes writes from the request loop and the subscription tasks.
write_mutex: std.Io.Mutex = .init,
greeted: bool = false,
/// The client's name from `hello`, for the log. Owned.
client: ?[]u8 = null,
/// Only the connection's own task touches this list.
subscriptions: std.ArrayList(*subscriptions_mod.Subscription) = .empty,
/// The client's interactive sessions, by number. They are closed when the
/// client disconnects. Only the connection's own task touches them.
sessions: std.AutoArrayHashMapUnmanaged(u64, InstrumentSession) = .empty,
/// Set once the client follows the list of runs (`runs.subscribe`).
runs_feed: ?*subscriptions_mod.RunsFeed = null,

/// Serves one client until it disconnects or the task is canceled.
pub fn serve(server: *Server, stream: std.Io.net.Stream) std.Io.Cancelable!void {
    const io = server.io;
    defer stream.close(io);
    server.activity.clientConnected(io);
    defer server.activity.clientDisconnected(io);

    const buffers = server.gpa.alloc(u8, read_buffer_len + write_buffer_len) catch return;
    defer server.gpa.free(buffers);
    var reader = stream.reader(io, buffers[0..read_buffer_len]);
    var conn: Connection = .{
        .server = server,
        .writer = stream.writer(io, buffers[read_buffer_len..]),
    };
    defer subscriptions_mod.unsubscribeAll(&conn);
    defer subscriptions_mod.stopFollowingRuns(&conn);
    defer if (conn.client) |client| {
        std.log.info("client {s} disconnected", .{client});
        server.gpa.free(client);
    };
    defer sessions_mod.closeSessions(&conn);

    while (true) {
        const message = reader.interface.takeDelimiter('\n') catch |err| switch (err) {
            error.ReadFailed => {
                if (reader.err.? == error.Canceled) return error.Canceled;
                return;
            },
            // The client broke the protocol's size limit.
            error.StreamTooLong => return,
        } orelse return;

        var arena: std.heap.ArenaAllocator = .init(server.gpa);
        defer arena.deinit();
        conn.handle(arena.allocator(), message) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            // The client can no longer be written to.
            else => return,
        };
    }
}

fn handle(conn: *Connection, arena: std.mem.Allocator, message: []const u8) !void {
    const header = serde.json.fromSlice(rpc.Header, arena, message) catch
        return conn.sendError(null, .parse_error, "not a JSON-RPC message");
    const kind = header.kind() catch
        return conn.sendError(header.id, .invalid_request, "not a JSON-RPC 2.0 request");
    switch (kind) {
        .request => {},
        // Notifications are not answered, and operord expects none.
        .notification => return,
        .response, .error_response => return conn.sendError(header.id, .invalid_request, "operord only accepts requests"),
    }
    const id = header.id.?;
    const method = std.meta.stringToEnum(api.Method, header.method.?) orelse
        return conn.sendError(id, .method_not_found, "unknown method");
    if (!conn.greeted and method.needsHello())
        return conn.sendError(id, .hello_required, "the first request must be hello");

    switch (method) {
        inline else => |m| {
            const params = decodeParams(m, arena, message) catch
                return conn.sendError(id, .invalid_params, "invalid params");
            const reply = conn.call(m, arena, params) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => api.Reply(m){ .failure = .{ .code = .internal_error, .message = @errorName(err) } },
            };
            switch (reply) {
                .result => |result| conn.afterResponse(m, try conn.sendResult(arena, id, m, result)),
                .failure => |failure| try conn.send(rpc.ErrorResponse(api.ErrorData){ .id = id, .@"error" = failure }),
            }
        },
    }
}

fn decodeParams(comptime method: api.Method, arena: std.mem.Allocator, message: []const u8) !method.Params() {
    if (method.Params() == api.Empty) return .{};
    return rpc.decodeParams(method.Params(), arena, message);
}

/// Runs the method. Any error other than `error.Canceled` is reported to the
/// client as an internal error, so the error set is open.
fn call(conn: *Connection, comptime method: api.Method, arena: std.mem.Allocator, params: method.Params()) anyerror!api.Reply(method) {
    return switch (method) {
        .hello => conn.hello(arena, params),
        .@"daemon.status" => .{ .result = conn.server.status() },
        .@"daemon.shutdown" => conn.shutdown(arena, params),
        .@"resources.list" => conn.listResources(arena),
        .@"adapters.describe" => conn.describeAdapters(arena, params),
        .@"recipe.preview" => conn.previewRecipe(arena, params),
        .@"run.start" => conn.startRun(arena, params),
        .@"run.list" => .{ .result = .{ .runs = try conn.server.runs.list(arena) } },
        .@"run.get" => conn.getRun(arena, params),
        .@"run.cancel" => conn.cancelRun(arena, params),
        .@"run.subscribe" => subscriptions_mod.subscribe(conn, arena, params),
        .@"run.unsubscribe" => subscriptions_mod.unsubscribe(conn, params),
        .@"run.remove" => conn.removeRun(arena, params),
        .@"run.file" => conn.readRunFile(arena, params),
        .@"runs.subscribe" => subscriptions_mod.followRuns(conn, arena),
        .@"session.open" => sessions_mod.openSession(conn, arena, params),
        .@"session.close" => sessions_mod.closeSession(conn, arena, params),
        .@"session.set" => sessions_mod.setSession(conn, arena, params),
        .@"session.write" => sessions_mod.writeSession(conn, arena, params),
        .@"session.read" => sessions_mod.readSession(conn, arena, params),
        .@"session.query" => sessions_mod.querySession(conn, arena, params),
        .@"session.call" => sessions_mod.callSession(conn, arena, params),
    };
}

/// Work that has to wait until the response is written: a subscription's
/// notifications must not arrive before the response that confirms it, and
/// shutting down cancels this connection. When the result was too long to
/// be `sent`, the client got an error instead, and a subscription is dropped.
fn afterResponse(conn: *Connection, comptime method: api.Method, sent: bool) void {
    const io = conn.server.io;
    switch (method) {
        .@"run.subscribe" => if (sent) conn.subscriptions.getLast().ready.set(io) else subscriptions_mod.stop(conn, conn.subscriptions.pop().?),
        .@"runs.subscribe" => if (sent) conn.runs_feed.?.ready.set(io) else subscriptions_mod.stopFollowingRuns(conn),
        .@"daemon.shutdown" => if (sent) conn.server.requestShutdown(),
        else => {},
    }
}

fn hello(conn: *Connection, arena: std.mem.Allocator, params: api.hello.Params) !api.Reply(.hello) {
    if (params.protocol != api.version) return .{ .failure = .{
        .code = .protocol_mismatch,
        .message = try arena.print("operord speaks protocol version {d}, but {s} speaks version {d}", .{
            api.version,
            params.client,
            params.protocol,
        }),
    } };
    if (!conn.greeted) {
        conn.client = try conn.server.gpa.dupe(u8, params.client);
        std.log.info("client {s} connected", .{params.client});
    }
    conn.greeted = true;
    return .{ .result = .{ .protocol = api.version, .version = conn.server.options.version, .pid = conn.server.pid } };
}

fn shutdown(conn: *Connection, arena: std.mem.Allocator, params: api.daemon_shutdown.Params) !api.Reply(.@"daemon.shutdown") {
    const active = conn.server.runs.activeCount();
    if (active > 0 and !params.cancel_runs) return .{ .failure = .{
        .code = .run_active,
        .message = try arena.print("{d} run(s) still in progress; pass cancel_runs to cancel them", .{active}),
    } };
    return .{ .result = .{} };
}

fn listResources(conn: *Connection, arena: std.mem.Allocator) !api.Reply(.@"resources.list") {
    const server = conn.server;
    var log: EventLog = .init(arena, server.io);
    try server.env_mutex.lock(server.io);
    defer server.env_mutex.unlock(server.io);
    const resource_manager = Run.loadVisa(server.env, log.sink()) catch |err| switch (err) {
        error.Diagnosed => return .{ .failure = setupFailure("VISA could not be loaded", log.pending.items) },
        else => |e| return e,
    };
    return .{ .result = .{ .resources = try InstrumentSession.listResources(arena, resource_manager) } };
}

fn describeAdapters(conn: *Connection, arena: std.mem.Allocator, params: api.adapters_describe.Params) !api.Reply(.@"adapters.describe") {
    if (try relativePath(arena, &.{params.adapter_dir})) |failure| return .{ .failure = failure };
    var log: EventLog = .init(arena, conn.server.io);
    const adapters = adapter_info.describe(arena, conn.server.io, params.adapter_dir, log.sink()) catch |err| switch (err) {
        error.Diagnosed => return .{ .failure = setupFailure("the adapter directory could not be opened", log.pending.items) },
        else => |e| return e,
    };
    return .{ .result = .{ .adapters = adapters, .events = log.pending.items } };
}

fn previewRecipe(conn: *Connection, arena: std.mem.Allocator, params: api.recipe_preview.Params) !api.Reply(.@"recipe.preview") {
    if (try relativePath(arena, &.{ params.adapter_dir, params.recipe })) |failure| return .{ .failure = failure };
    // Collects the warnings, or the problems that stop the preview.
    var log: EventLog = .init(arena, conn.server.io);
    const preview = try Run.precompilePreview(conn.server.gpa, arena, conn.server.io, params.adapter_dir, params.recipe, params.source, log.sink());
    var compiled = preview.compiled orelse return .{ .failure = .{
        .code = .setup_failed,
        .message = "the recipe could not be precompiled",
        .data = .{ .events = log.pending.items, .outline = preview.outline },
    } };
    defer compiled.deinit();

    var text: std.Io.Writer.Allocating = .init(arena);
    try recipe.writePreview(&compiled, &text.writer);
    return .{ .result = .{ .text = text.written(), .events = log.pending.items, .outline = preview.outline.? } };
}

fn startRun(conn: *Connection, arena: std.mem.Allocator, params: api.run_start.Params) !api.Reply(.@"run.start") {
    if (try relativePath(arena, &.{ params.adapter_dir, params.recipe })) |failure| return .{ .failure = failure };
    const server = conn.server;

    const log = try server.gpa.create(EventLog);
    log.* = .init(server.gpa, server.io);
    var log_owned = true;
    defer if (log_owned) {
        log.deinit();
        server.gpa.destroy(log);
    };

    // The run has its ID while it is prepared, so that a run that wants one
    // of its instruments learns which run has it.
    const reservation = try server.runs.reserve();
    var reserved = true;
    defer if (reserved) server.runs.unreserve(reservation);
    const run = run: {
        try server.env_mutex.lock(server.io);
        defer server.env_mutex.unlock(server.io);
        break :run Run.init(server.gpa, server.env, .{
            .adapter_dir = params.adapter_dir,
            .recipe_path = params.recipe,
            .id = reservation.id,
            .dry_run = params.dry_run,
            .frame_subscriptions = true,
            .owner = try arena.print("run {s}", .{reservation.id}),
        }, log.sink()) catch |err| switch (err) {
            // The events outlive the log, which is freed before the response is written.
            error.Diagnosed => return .{ .failure = setupFailure("the run could not be prepared", try cloneEvents(arena, log.pending.items)) },
            else => |e| return e,
        };
    };
    const record = server.runs.add(reservation, run, log, params) catch |err| {
        run.deinit();
        return err;
    };
    reserved = false;
    log_owned = false;
    defer record.release();

    record.run.?.start() catch |err| {
        server.runs.discard(record);
        return err;
    };
    server.runs.watch(record);
    std.log.info("run {s} started: {s}{s}", .{ record.id, record.recipe, if (record.dry_run) " (dry run)" else "" });
    return .{ .result = .{ .run = try arena.dupe(u8, record.id) } };
}

fn getRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.get") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    defer record.release();
    return .{ .result = try record.result(arena) };
}

fn cancelRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.cancel") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    defer record.release();
    conn.server.runs.cancel(record);
    return .{ .result = .{} };
}

fn removeRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.remove") {
    conn.server.runs.remove(params.run) catch |err| switch (err) {
        error.RunNotFound => return .{ .failure = try runNotFound(arena, params.run) },
        error.RunActive => return .{ .failure = .{ .code = .run_active, .message = "the run has not finished; cancel it first" } },
        else => |e| return e,
    };
    return .{ .result = .{} };
}

fn readRunFile(conn: *Connection, arena: std.mem.Allocator, params: api.run_file.Params) !api.Reply(.@"run.file") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    defer record.release();
    const bytes = conn.server.runs.readFile(arena, record, params.name) catch |err| switch (err) {
        error.FileNotFound => return .{ .failure = .{ .code = .invalid_params, .message = try arena.print("run '{s}' keeps no file '{s}'", .{ params.run, params.name }) } },
        else => |e| return e,
    };
    return .{ .result = .{ .data = try .encode(arena, bytes) } };
}

/// Writes one message and flushes it.
fn send(conn: *Connection, message: anytype) !void {
    const io = conn.server.io;
    try conn.write_mutex.lock(io);
    defer conn.write_mutex.unlock(io);
    const w = &conn.writer.interface;
    rpc.write(w, message) catch |err| switch (err) {
        error.WriteFailed => return conn.writer.err.?,
        else => |e| return e,
    };
    w.flush() catch return conn.writer.err.?;
}

/// Sends the result of a request, unless it is longer than a message may
/// be, which the client would not accept; then sends an error instead and
/// returns false.
fn sendResult(conn: *Connection, arena: std.mem.Allocator, id: u64, comptime method: api.Method, result: method.Result()) !bool {
    var out: std.Io.Writer.Allocating = .init(arena);
    try rpc.write(&out.writer, rpc.Response(method.Result()){ .id = id, .result = result });
    const len = out.written().len - 1;
    if (len > rpc.max_message_len) {
        try conn.sendError(id, .internal_error, try arena.print("the result has {d} bytes, more than the {d} that a message may have", .{ len, rpc.max_message_len }));
        return false;
    }
    try conn.sendBytes(out.written());
    return true;
}

/// Writes messages that are already serialized, and flushes them.
pub fn sendBytes(conn: *Connection, bytes: []const u8) !void {
    const io = conn.server.io;
    try conn.write_mutex.lock(io);
    defer conn.write_mutex.unlock(io);
    const w = &conn.writer.interface;
    w.writeAll(bytes) catch return conn.writer.err.?;
    w.flush() catch return conn.writer.err.?;
}

fn sendError(conn: *Connection, id: ?u64, code: rpc.Code, message: []const u8) !void {
    try conn.send(rpc.ErrorResponse(api.ErrorData){ .id = id, .@"error" = .{ .code = code, .message = message } });
}

pub fn setupFailure(message: []const u8, events: []const protocol.event.Event) Failure {
    return .{ .code = .setup_failed, .message = message, .data = .{ .events = events } };
}

pub fn runNotFound(arena: std.mem.Allocator, run_id: []const u8) !Failure {
    return .{ .code = .run_not_found, .message = try arena.print("no run '{s}'", .{run_id}) };
}

/// operord's working directory is not the client's, so paths must be absolute.
pub fn relativePath(arena: std.mem.Allocator, paths: []const []const u8) !?Failure {
    for (paths) |path| {
        if (std.fs.path.isAbsolute(path)) continue;
        return .{ .code = .invalid_params, .message = try arena.print("path '{s}' is not absolute", .{path}) };
    }
    return null;
}

fn cloneEvents(arena: std.mem.Allocator, events: []const protocol.event.Event) ![]protocol.event.Event {
    const copies = try arena.alloc(protocol.event.Event, events.len);
    for (events, copies) |ev, *copy| copy.* = try ev.clone(arena);
    return copies;
}
