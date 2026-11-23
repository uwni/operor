//! One client of operord: reads its requests and answers them, pushes the
//! events and frames of the runs it subscribed to, and owns the interactive
//! sessions it opened.
const Connection = @This();

const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Server = @import("Server.zig");
const Runs = @import("Runs.zig");
const EventLog = @import("EventLog.zig");
const Run = @import("../executor/Run.zig");
const InstrumentRegistry = @import("../executor/InstrumentRegistry.zig");
const InstrumentSession = @import("../executor/InstrumentSession.zig");
const pipeline = @import("../executor/pipeline/root.zig");
const recipe = @import("../recipe/root.zig");

const api = protocol.api;
const rpc = protocol.rpc;
const Failure = rpc.Error(api.ErrorData);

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
subscriptions: std.ArrayList(*Subscription) = .empty,
/// The client's interactive sessions, by number. They are closed when the
/// client disconnects. Only the connection's own task touches them.
sessions: std.AutoArrayHashMapUnmanaged(u64, InstrumentSession) = .empty,
/// Set once the client follows the list of runs (`runs.subscribe`).
runs_feed: ?*RunsFeed = null,

/// Tells the client how the list of runs changes.
const RunsFeed = struct {
    follower: Runs.Follower = .{},
    /// Set once the response to `runs.subscribe` is written.
    ready: std.Io.Event = .unset,
    task: std.Io.Future(void) = undefined,
};

const Subscription = struct {
    record: *Runs.Record,
    from_seq: u64,
    frames: ?*pipeline.Subscription,
    /// Set once the response to `run.subscribe` is written, so that no
    /// notification arrives before it.
    ready: std.Io.Event = .unset,
    event_task: std.Io.Future(void) = undefined,
    frame_task: ?std.Io.Future(void) = null,
};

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
    defer conn.unsubscribeAll();
    defer conn.stopFollowingRuns();
    defer if (conn.client) |client| {
        std.log.info("client {s} disconnected", .{client});
        server.gpa.free(client);
    };
    defer conn.closeSessions();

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
        .@"recipe.preview" => conn.previewRecipe(arena, params),
        .@"run.start" => conn.startRun(arena, params),
        .@"run.list" => .{ .result = .{ .runs = try conn.server.runs.list(arena) } },
        .@"run.get" => conn.getRun(arena, params),
        .@"run.cancel" => conn.cancelRun(arena, params),
        .@"run.subscribe" => conn.subscribe(arena, params),
        .@"run.unsubscribe" => conn.unsubscribe(params),
        .@"run.remove" => conn.removeRun(arena, params),
        .@"runs.subscribe" => conn.followRuns(arena),
        .@"session.open" => conn.openSession(arena, params),
        .@"session.close" => conn.closeSession(arena, params),
        .@"session.set" => conn.setSession(arena, params),
        .@"session.write" => conn.writeSession(arena, params),
        .@"session.read" => conn.readSession(arena, params),
        .@"session.query" => conn.querySession(arena, params),
    };
}

/// Work that has to wait until the response is written: a subscription's
/// notifications must not arrive before the response that confirms it, and
/// shutting down cancels this connection. When the result was too long to
/// be `sent`, the client got an error instead, and a subscription is dropped.
fn afterResponse(conn: *Connection, comptime method: api.Method, sent: bool) void {
    const io = conn.server.io;
    switch (method) {
        .@"run.subscribe" => if (sent) conn.subscriptions.getLast().ready.set(io) else conn.stop(conn.subscriptions.pop().?),
        .@"runs.subscribe" => if (sent) conn.runs_feed.?.ready.set(io) else conn.stopFollowingRuns(),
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
    const resources = try resource_manager.listResources(arena);
    return .{ .result = .{ .resources = resources.items } };
}

fn previewRecipe(conn: *Connection, arena: std.mem.Allocator, params: api.recipe_preview.Params) !api.Reply(.@"recipe.preview") {
    if (try relativePath(arena, &.{ params.adapter_dir, params.recipe })) |failure| return .{ .failure = failure };
    // Collects the warnings, or the problems that stop the preview.
    var log: EventLog = .init(arena, conn.server.io);
    var compiled = Run.precompile(conn.server.gpa, conn.server.io, params.adapter_dir, params.recipe, log.sink()) catch |err| switch (err) {
        error.Diagnosed => return .{ .failure = setupFailure("the recipe could not be precompiled", log.pending.items) },
        else => |e| return e,
    };
    defer compiled.deinit();

    var text: std.Io.Writer.Allocating = .init(arena);
    try recipe.writePreview(&compiled, &text.writer);
    return .{ .result = .{ .text = text.written(), .events = log.pending.items } };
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

fn subscribe(conn: *Connection, arena: std.mem.Allocator, params: api.run_subscribe.Params) !api.Reply(.@"run.subscribe") {
    if (params.from_seq == 0) return .{ .failure = .{ .code = .invalid_params, .message = "events are numbered from 1" } };
    if (conn.findSubscription(params.run) != null) return .{ .failure = .{
        .code = .already_subscribed,
        .message = try arena.print("already subscribed to run '{s}'", .{params.run}),
    } };
    const server = conn.server;
    const record = server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    errdefer record.release();

    const sub = try server.gpa.create(Subscription);
    errdefer server.gpa.destroy(sub);
    sub.* = .{ .record = record, .from_seq = params.from_seq, .frames = null };
    // A run found on disk has ended and has no frames to send.
    if (params.frames) {
        if (record.run) |run| sub.frames = try run.subscribeFrames(pipeline.default_subscription_buffer_size);
    }
    errdefer if (sub.frames) |frames| record.run.?.unsubscribeFrames(frames);

    try conn.subscriptions.ensureUnusedCapacity(server.gpa, 1);
    sub.event_task = try server.io.concurrent(pushEvents, .{ conn, sub });
    errdefer sub.event_task.cancel(server.io);
    if (sub.frames != null) sub.frame_task = try server.io.concurrent(pushFrames, .{ conn, sub });
    conn.subscriptions.appendAssumeCapacity(sub);
    return .{ .result = .{ .seq = record.log.count() } };
}

fn unsubscribe(conn: *Connection, params: api.RunRef) !api.Reply(.@"run.unsubscribe") {
    if (conn.findSubscription(params.run)) |index| conn.stop(conn.subscriptions.orderedRemove(index));
    return .{ .result = .{} };
}

fn findSubscription(conn: *const Connection, run_id: []const u8) ?usize {
    for (conn.subscriptions.items, 0..) |sub, i| {
        if (std.mem.eql(u8, sub.record.id, run_id)) return i;
    }
    return null;
}

fn stop(conn: *Connection, sub: *Subscription) void {
    const io = conn.server.io;
    sub.event_task.cancel(io);
    if (sub.frame_task) |*task| task.cancel(io);
    if (sub.frames) |frames| sub.record.run.?.unsubscribeFrames(frames);
    sub.record.release();
    conn.server.gpa.destroy(sub);
}

fn unsubscribeAll(conn: *Connection) void {
    for (conn.subscriptions.items) |sub| conn.stop(sub);
    conn.subscriptions.deinit(conn.server.gpa);
}

fn followRuns(conn: *Connection, arena: std.mem.Allocator) !api.Reply(.@"runs.subscribe") {
    if (conn.runs_feed != null) return .{ .failure = .{ .code = .already_subscribed, .message = "already following the runs" } };
    const server = conn.server;
    const feed = try server.gpa.create(RunsFeed);
    errdefer server.gpa.destroy(feed);
    feed.* = .{};
    // Before listing, so that every change after the list is sent.
    try server.runs.follow(&feed.follower);
    errdefer server.runs.unfollow(&feed.follower);
    const runs = try server.runs.list(arena);
    feed.task = try server.io.concurrent(pushRunChanges, .{ conn, feed });
    conn.runs_feed = feed;
    return .{ .result = .{ .runs = runs } };
}

fn stopFollowingRuns(conn: *Connection) void {
    const feed = conn.runs_feed orelse return;
    const server = conn.server;
    feed.task.cancel(server.io);
    server.runs.unfollow(&feed.follower);
    server.gpa.destroy(feed);
    conn.runs_feed = null;
}

/// Sends `run.updated` or `run.removed` for each run that changed, until
/// the task is canceled.
fn pushRunChanges(conn: *Connection, feed: *RunsFeed) void {
    const server = conn.server;
    feed.ready.wait(server.io) catch return;
    var arena: std.heap.ArenaAllocator = .init(server.gpa);
    defer arena.deinit();
    while (true) {
        var changes = server.runs.nextChanges(&feed.follower) catch return;
        defer changes.deinit(server.gpa);
        _ = arena.reset(.retain_capacity);
        conn.sendRunChanges(arena.allocator(), changes.ids.keys()) catch return;
    }
}

fn sendRunChanges(conn: *Connection, arena: std.mem.Allocator, ids: []const []const u8) !void {
    var out: std.Io.Writer.Allocating = .init(arena);
    for (ids) |id| {
        const record = conn.server.runs.get(id) orelse {
            try rpc.write(&out.writer, rpc.Notification(api.RunRef){ .method = "run.removed", .params = .{ .run = id } });
            continue;
        };
        defer record.release();
        const Updated = @FieldType(api.Notification, "run.updated");
        try rpc.write(&out.writer, rpc.Notification(Updated){ .method = "run.updated", .params = .{ .run = try record.info(arena) } });
    }
    try conn.sendBytes(out.written());
}

fn openSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_open.Params) !api.Reply(.@"session.open") {
    const server = conn.server;
    var log: EventLog = .init(arena, server.io);
    const resource_manager = rm: {
        try server.env_mutex.lock(server.io);
        defer server.env_mutex.unlock(server.io);
        break :rm Run.loadVisa(server.env, log.sink()) catch |err| switch (err) {
            error.Diagnosed => return .{ .failure = setupFailure("VISA could not be loaded", log.pending.items) },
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

fn closeSession(conn: *Connection, arena: std.mem.Allocator, params: api.SessionRef) !api.Reply(.@"session.close") {
    var entry = conn.sessions.fetchSwapRemove(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    conn.dropSession(entry.key, &entry.value);
    return .{ .result = .{} };
}

fn setSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_set.Params) !api.Reply(.@"session.set") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    session.set(params.settings) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{} };
}

fn writeSession(conn: *Connection, arena: std.mem.Allocator, params: api.session_write.Params) !api.Reply(.@"session.write") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    const data = params.data.decode(arena) catch |err| return .{ .failure = try invalidData(err) };
    session.write(data) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{} };
}

fn readSession(conn: *Connection, arena: std.mem.Allocator, params: api.SessionRef) !api.Reply(.@"session.read") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    const response = session.read(arena) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{ .data = try .encode(arena, response) } };
}

fn querySession(conn: *Connection, arena: std.mem.Allocator, params: api.session_query.Params) !api.Reply(.@"session.query") {
    const session = conn.sessions.getPtr(params.session) orelse return .{ .failure = try sessionNotFound(arena, params.session) };
    const data = params.data.decode(arena) catch |err| return .{ .failure = try invalidData(err) };
    const response = session.query(arena, data) catch |err| return .{ .failure = try instrumentFailure(err) };
    return .{ .result = .{ .data = try .encode(arena, response) } };
}

fn dropSession(conn: *Connection, id: u64, session: *InstrumentSession) void {
    session.close();
    std.log.info(session_name ++ " closed", .{ id, conn.client.? });
}

fn closeSessions(conn: *Connection) void {
    for (conn.sessions.keys(), conn.sessions.values()) |id, *session| conn.dropSession(id, session);
    conn.sessions.deinit(conn.server.gpa);
}

/// How a session is named to the runs and sessions that want its
/// instrument: by its number and the client's name.
const session_name = "session {d} ({s})";

/// Sends the run's events, starting at `from_seq`, until the final one.
fn pushEvents(conn: *Connection, sub: *Subscription) void {
    sub.ready.wait(conn.server.io) catch return;
    var cursor: EventLog.Cursor = .{ .next_seq = sub.from_seq };
    defer cursor.deinit(conn.server.io);
    var out: std.Io.Writer.Allocating = .init(conn.server.gpa);
    defer out.deinit();
    while (true) {
        out.clearRetainingCapacity();
        const more = sub.record.log.writeNew(&cursor, &out.writer) catch return;
        if (!more) return;
        conn.sendBytes(out.written()) catch return;
    }
}

/// Sends the run's frames as they are produced, until the run has finished.
fn pushFrames(conn: *Connection, sub: *Subscription) void {
    sub.ready.wait(conn.server.io) catch return;
    const gpa = conn.server.gpa;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var frames: [64]pipeline.Frame = undefined;
    while (true) {
        // Fails with error.Closed after the run's last frame.
        const count = sub.frames.?.receive(&frames) catch return;
        defer for (frames[0..count]) |*frame| frame.deinit(gpa);
        _ = arena.reset(.retain_capacity);
        conn.sendFrames(arena.allocator(), sub, frames[0..count]) catch return;
    }
}

fn sendFrames(conn: *Connection, arena: std.mem.Allocator, sub: *Subscription, frames: []const pipeline.Frame) !void {
    const columns = sub.record.run.?.frameColumns();
    const converted = try arena.alloc(api.Frame, frames.len);
    for (frames, converted) |*frame, *out| out.* = try Runs.apiFrame(arena, columns, frame);

    var out: std.Io.Writer.Allocating = .init(arena);
    const Params = @FieldType(api.Notification, "run.frames");
    try rpc.write(&out.writer, rpc.Notification(Params){
        .method = "run.frames",
        .params = .{ .run = sub.record.id, .dropped = sub.frames.?.droppedCount(), .frames = converted },
    });
    try conn.sendBytes(out.written());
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
fn sendBytes(conn: *Connection, bytes: []const u8) !void {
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

fn setupFailure(message: []const u8, events: []const protocol.event.Event) Failure {
    return .{ .code = .setup_failed, .message = message, .data = .{ .events = events } };
}

fn runNotFound(arena: std.mem.Allocator, run_id: []const u8) !Failure {
    return .{ .code = .run_not_found, .message = try arena.print("no run '{s}'", .{run_id}) };
}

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

/// operord's working directory is not the client's, so paths must be absolute.
fn relativePath(arena: std.mem.Allocator, paths: []const []const u8) !?Failure {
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
