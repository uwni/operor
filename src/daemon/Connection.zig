//! One client of operord: reads its requests and answers them, and pushes
//! the events and frames of the runs it subscribed to.
const Connection = @This();

const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Server = @import("Server.zig");
const Runs = @import("Runs.zig");
const EventLog = @import("EventLog.zig");
const Run = @import("../executor/Run.zig");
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
/// Only the connection's own task touches this list.
subscriptions: std.ArrayList(*Subscription) = .empty,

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
    _ = server.clients.fetchAdd(1, .monotonic);
    defer _ = server.clients.fetchSub(1, .monotonic);

    const buffers = server.gpa.alloc(u8, read_buffer_len + write_buffer_len) catch return;
    defer server.gpa.free(buffers);
    var reader = stream.reader(io, buffers[0..read_buffer_len]);
    var conn: Connection = .{
        .server = server,
        .writer = stream.writer(io, buffers[read_buffer_len..]),
    };
    defer conn.unsubscribeAll();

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
    if (!conn.greeted and method != .hello)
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
                .result => |result| {
                    try conn.send(rpc.Response(m.Result()){ .id = id, .result = result });
                    conn.afterResponse(m);
                },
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
    };
}

/// Work that has to wait until the response is written: a subscription's
/// notifications must not arrive before the response that confirms it, and
/// shutting down cancels this connection.
fn afterResponse(conn: *Connection, comptime method: api.Method) void {
    switch (method) {
        .@"run.subscribe" => conn.subscriptions.getLast().ready.set(conn.server.io),
        .@"daemon.shutdown" => conn.server.requestShutdown(),
        else => {},
    }
}

fn hello(conn: *Connection, arena: std.mem.Allocator, params: api.hello.Params) !api.Reply(.hello) {
    if (params.protocol != api.version) return .{ .failure = .{
        .code = .protocol_mismatch,
        .message = try std.fmt.allocPrint(arena, "operord speaks protocol version {d}, but {s} speaks version {d}", .{
            api.version,
            params.client,
            params.protocol,
        }),
    } };
    conn.greeted = true;
    return .{ .result = .{ .protocol = api.version, .version = conn.server.version, .pid = conn.server.pid } };
}

fn shutdown(conn: *Connection, arena: std.mem.Allocator, params: api.daemon_shutdown.Params) !api.Reply(.@"daemon.shutdown") {
    const active = conn.server.runs.activeCount();
    if (active > 0 and !params.cancel_runs) return .{ .failure = .{
        .code = .run_active,
        .message = try std.fmt.allocPrint(arena, "{d} run(s) still in progress; pass cancel_runs to cancel them", .{active}),
    } };
    return .{ .result = .{} };
}

fn listResources(conn: *Connection, arena: std.mem.Allocator) !api.Reply(.@"resources.list") {
    const server = conn.server;
    var log: EventLog = .init(arena, server.io);
    try server.env_mutex.lock(server.io);
    defer server.env_mutex.unlock(server.io);
    const resource_manager = Run.loadVisa(server.env, log.sink()) catch |err| switch (err) {
        error.Diagnosed => return .{ .failure = setupFailure("VISA could not be loaded", log.events.items) },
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
        error.Diagnosed => return .{ .failure = setupFailure("the recipe could not be precompiled", log.events.items) },
        else => |e| return e,
    };
    defer compiled.deinit();

    var text: std.Io.Writer.Allocating = .init(arena);
    try recipe.writePreview(&compiled, &text.writer);
    return .{ .result = .{ .text = text.written(), .events = log.events.items } };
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

    const run = run: {
        try server.env_mutex.lock(server.io);
        defer server.env_mutex.unlock(server.io);
        break :run Run.init(server.gpa, server.env, .{
            .adapter_dir = params.adapter_dir,
            .recipe_path = params.recipe,
            .dry_run = params.dry_run,
            .frame_subscriptions = true,
        }, log.sink()) catch |err| switch (err) {
            // The events outlive the log, which is freed before the response is written.
            error.Diagnosed => return .{ .failure = setupFailure("the run could not be prepared", try cloneEvents(arena, log.events.items)) },
            else => |e| return e,
        };
    };
    const record = server.runs.add(run, log, params) catch |err| {
        run.deinit();
        return err;
    };
    log_owned = false;
    defer record.release();

    record.run.start() catch |err| {
        // The run is already finished, so it can be removed.
        server.runs.remove(record.id) catch {};
        return err;
    };
    return .{ .result = .{ .run = try arena.dupe(u8, record.id) } };
}

fn getRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.get") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    defer record.release();

    const columns = try arena.alloc([]const u8, record.run.frameColumns().len);
    for (record.run.frameColumns(), columns) |name, *out| out.* = try arena.dupe(u8, name);
    const latest = try record.run.latestFrame(arena);
    return .{ .result = .{
        .run = try record.infoAlloc(arena),
        .columns = columns,
        .frame_count = record.run.frameCount(),
        .latest_frame = if (latest) |*frame| try apiFrame(arena, columns, frame) else null,
        .summary = record.log.lastSummary(),
    } };
}

fn cancelRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.cancel") {
    const record = conn.server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    defer record.release();
    record.run.cancel();
    return .{ .result = .{} };
}

fn removeRun(conn: *Connection, arena: std.mem.Allocator, params: api.RunRef) !api.Reply(.@"run.remove") {
    conn.server.runs.remove(params.run) catch |err| switch (err) {
        error.RunNotFound => return .{ .failure = try runNotFound(arena, params.run) },
        error.RunActive => return .{ .failure = .{ .code = .run_active, .message = "the run has not finished; cancel it first" } },
    };
    return .{ .result = .{} };
}

fn subscribe(conn: *Connection, arena: std.mem.Allocator, params: api.run_subscribe.Params) !api.Reply(.@"run.subscribe") {
    if (params.from_seq == 0) return .{ .failure = .{ .code = .invalid_params, .message = "events are numbered from 1" } };
    if (conn.findSubscription(params.run) != null) return .{ .failure = .{
        .code = .already_subscribed,
        .message = try std.fmt.allocPrint(arena, "already subscribed to run '{s}'", .{params.run}),
    } };
    const server = conn.server;
    const record = server.runs.get(params.run) orelse return .{ .failure = try runNotFound(arena, params.run) };
    errdefer record.release();

    const sub = try server.gpa.create(Subscription);
    errdefer server.gpa.destroy(sub);
    sub.* = .{ .record = record, .from_seq = params.from_seq, .frames = null };
    if (params.frames) sub.frames = try record.run.subscribeFrames(pipeline.default_subscription_buffer_size);
    errdefer if (sub.frames) |frames| record.run.unsubscribeFrames(frames);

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
    if (sub.frames) |frames| sub.record.run.unsubscribeFrames(frames);
    sub.record.release();
    conn.server.gpa.destroy(sub);
}

fn unsubscribeAll(conn: *Connection) void {
    for (conn.subscriptions.items) |sub| conn.stop(sub);
    conn.subscriptions.deinit(conn.server.gpa);
}

/// Sends the run's events, starting at `from_seq`, until the final one.
fn pushEvents(conn: *Connection, sub: *Subscription) void {
    sub.ready.wait(conn.server.io) catch return;
    var cursor: EventLog.Cursor = .{ .next_seq = sub.from_seq };
    var out: std.Io.Writer.Allocating = .init(conn.server.gpa);
    defer out.deinit();
    while (true) {
        out.clearRetainingCapacity();
        const more = sub.record.log.writeNew(sub.record.id, &cursor, &out.writer) catch return;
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
    const columns = sub.record.run.frameColumns();
    const converted = try arena.alloc(api.Frame, frames.len);
    for (frames, converted) |*frame, *out| out.* = try apiFrame(arena, columns, frame);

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
    return .{ .code = .run_not_found, .message = try std.fmt.allocPrint(arena, "no run '{s}'", .{run_id}) };
}

/// operord's working directory is not the client's, so paths must be absolute.
fn relativePath(arena: std.mem.Allocator, paths: []const []const u8) !?Failure {
    for (paths) |path| {
        if (std.fs.path.isAbsolute(path)) continue;
        return .{ .code = .invalid_params, .message = try std.fmt.allocPrint(arena, "path '{s}' is not absolute", .{path}) };
    }
    return null;
}

fn cloneEvents(arena: std.mem.Allocator, events: []const protocol.event.Event) ![]protocol.event.Event {
    const copies = try arena.alloc(protocol.event.Event, events.len);
    for (events, copies) |ev, *copy| copy.* = try ev.clone(arena);
    return copies;
}

fn apiFrame(arena: std.mem.Allocator, columns: []const []const u8, frame: *const pipeline.Frame) !api.Frame {
    var fields: std.ArrayList(api.Frame.Field) = try .initCapacity(arena, columns.len);
    for (columns, 0..) |name, i| {
        const value = frame.getColumn(i) orelse continue;
        fields.appendAssumeCapacity(.{ .name = name, .value = value });
    }
    return .{ .fields = fields.items };
}
