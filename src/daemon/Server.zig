//! operord's server: accepts clients on a Unix domain socket, runs recipes
//! for them, and keeps the runs going no matter what happens to the clients.
const Server = @This();

const std = @import("std");
const builtin = @import("builtin");
const protocol = @import("protocol");
const Env = @import("../executor/Env.zig");
const Activity = @import("Activity.zig");
const Connection = @import("Connection.zig");
const Runs = @import("Runs.zig");
const scheduler = @import("../executor/scheduler.zig");

/// How long an operord that is started on demand stays without clients and
/// runs before it exits, unless told otherwise.
pub const default_idle_timeout: std.Io.Duration = .fromSeconds(10 * 60);
/// How long shutting down waits for the runs in progress to stop.
pub const shutdown_timeout: std.Io.Duration = .fromSeconds(30);
/// How long operord may take to exit once asked to: the runs' shutdown and
/// a little more. `operor daemon stop` and the service manager wait this long.
pub const exit_timeout: std.Io.Duration = .fromSeconds(shutdown_timeout.toSeconds() + 10);

comptime {
    // A run's teardown has to fit in the shutdown.
    std.debug.assert(scheduler.teardown_timeout.toSeconds() < shutdown_timeout.toSeconds());
}

pub const Options = struct {
    /// The directory with the runs' records; created if needed.
    runs_dir: []const u8,
    backup_dir: ?[]const u8 = null,
    /// operord's log file, for clients to show.
    log_file: []const u8,
    /// Settings file operord loaded, or empty when none was used.
    settings_file: []const u8 = "",
    /// Version of operord, reported to clients.
    version: []const u8,
    /// Exit after being this long without clients and runs; null: never.
    idle_timeout: ?std.Io.Duration = null,
    /// operord was started by the platform's service manager.
    managed: bool = false,
};

gpa: std.mem.Allocator,
io: std.Io,
env: *Env,
/// `Env` loads VISA on first use and is not thread-safe.
env_mutex: std.Io.Mutex = .init,
/// Its strings must outlive the server.
options: Options,
pid: u32,
/// Milliseconds since the Unix epoch.
started_at: i64,
listener: std.Io.net.Server,
runs: Runs,
activity: *Activity,
connections: std.Io.Group = .init,
shutdown_requested: std.Io.Event = .unset,
/// Interactive sessions are numbered across connections, so that each one
/// is named uniquely to the runs and sessions that want its instrument.
next_session: std.atomic.Value(u64) = .init(1),

/// Lists the runs recorded in `options.runs_dir`, to serve the clients that
/// connect to `listener`. The server closes `listener`, also when this fails.
pub fn init(gpa: std.mem.Allocator, io: std.Io, env: *Env, listener: std.Io.net.Server, options: Options) !Server {
    var owned_listener = listener;
    errdefer owned_listener.deinit(io);
    const activity = try gpa.create(Activity);
    errdefer gpa.destroy(activity);
    activity.* = .{};
    const runs_dir = try std.Io.Dir.cwd().createDirPathOpen(io, options.runs_dir, .{ .open_options = .{ .iterate = true } });
    return .{
        .gpa = gpa,
        .io = io,
        .env = env,
        .options = options,
        .pid = processId(),
        .started_at = std.Io.Clock.real.now(io).toMilliseconds(),
        .listener = owned_listener,
        .runs = try .init(gpa, io, runs_dir, activity, env.store),
        .activity = activity,
    };
}

/// Cancels the runs still in progress, waits for them, and frees everything.
pub fn deinit(server: *Server) void {
    server.runs.deinit();
    server.listener.deinit(server.io);
    server.gpa.destroy(server.activity);
    server.* = undefined;
}

/// Serves clients until `requestShutdown` is called or operord has been idle
/// for `options.idle_timeout`. Then stops accepting, disconnects every
/// client, cancels the runs in progress and waits up to `shutdown_timeout`
/// for them to stop. Fails with `error.RunsDidNotStop` when they did not.
pub fn serve(server: *Server) (std.Io.ConcurrentError || error{RunsDidNotStop})!void {
    const io = server.io;
    server.runs.backup_dir = server.options.backup_dir;
    for (server.runs.records.values()) |r| if (server.options.backup_dir != null) r.backup.store(.pending, .release);
    var packaging = try io.concurrent(@import("Runs/packaging.zig").worker, .{ &server.runs, &server.shutdown_requested });
    defer {
        // Also signal shutdown if starting the accept or idle task failed.
        server.requestShutdown();
        packaging.cancel(io);
    }
    var accept_task = try io.concurrent(acceptLoop, .{server});
    var idle_task: ?std.Io.Future(void) = if (server.options.idle_timeout) |timeout|
        io.concurrent(exitWhenIdle, .{ server, timeout }) catch |err| {
            accept_task.cancel(io);
            return err;
        }
    else
        null;

    server.shutdown_requested.waitUncancelable(io);
    if (idle_task) |*task| task.cancel(io);
    accept_task.cancel(io);
    server.connections.cancel(io);
    server.runs.cancelAll();
    if (!server.activity.waitForRuns(io, shutdown_timeout)) return error.RunsDidNotStop;
}

/// Makes `serve` return. Async-signal-safe, so it can be called from a
/// signal handler.
pub fn requestShutdown(server: *Server) void {
    server.shutdown_requested.set(server.io);
}

pub fn status(server: *Server) protocol.api.daemon_status.Result {
    return .{
        .version = server.options.version,
        .protocol = protocol.api.version,
        .pid = server.pid,
        .started_at = server.started_at,
        .active_runs = server.runs.activeCount(),
        .clients = server.activity.clientCount(server.io),
        .log_file = server.options.log_file,
        .managed = server.options.managed,
        .settings_file = server.options.settings_file,
        .database = if (server.env.store) |store| store.name() else null,
    };
}

fn acceptLoop(server: *Server) void {
    while (true) {
        const stream = server.listener.accept(server.io) catch |err| switch (err) {
            error.Canceled => return,
            // Out of file descriptors or similar: give the system a moment
            // instead of spinning, then keep serving the clients that come.
            else => {
                server.io.sleep(.fromMilliseconds(100), .awake) catch return;
                continue;
            },
        };
        server.connections.concurrent(server.io, Connection.serve, .{ server, stream }) catch stream.close(server.io);
    }
}

fn exitWhenIdle(server: *Server, timeout: std.Io.Duration) void {
    server.activity.waitIdle(server.io, timeout) catch return;
    std.log.info("no clients and no runs for {d} s; shutting down", .{timeout.toSeconds()});
    server.requestShutdown();
}

pub fn processId() u32 {
    return switch (builtin.os.tag) {
        .windows => std.os.windows.GetCurrentProcessId(),
        .linux => @intCast(std.os.linux.getpid()),
        else => @intCast(std.c.getpid()),
    };
}

const api = protocol.api;
const TestServer = @import("TestServer.zig");
const collectEvents = TestServer.collectEvents;
const dry_run_events = TestServer.dry_run_events;

test "shutting down cancels runs and disconnects clients" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    try t.workspace.makePath("adapters");
    try t.workspace.writeFile("recipes/forever.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\  echo: [x]
        \\vars:
        \\  x: 0
        \\tasks:
        \\  - name: forever
        \\    while: true
        \\    steps:
        \\      - compute: "$ITER"
        \\        assign: x
        \\      - sleep_ms: 1
    );

    var client = try t.connect();
    defer client.deinit();
    const run_id = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/forever.yaml"),
        .dry_run = true,
    })).result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id, .frames = true })).result;
    // Wait until frames flow, so that the subscription tasks are busy.
    while (try client.next(arena)) |notification| {
        if (notification == .@"run.frames") break;
    }

    _ = (try client.call(arena, .@"daemon.shutdown", .{ .cancel_runs = true })).result;
    try t.stop();
    // operord closed the connection.
    while (try client.next(arena)) |_| {}
}

test "records outlive operord, and a run it did not finish is recorded as failed" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.writeDryRunRecipe();

    try t.start(null);
    const finished_id = finished: {
        var client = try t.connect();
        defer client.deinit();
        const run_id = (try client.call(arena, .@"run.start", .{
            .adapter_dir = try t.path(arena, "adapters"),
            .recipe = try t.path(arena, "recipes/r.yaml"),
            .dry_run = true,
        })).result.run;
        _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
        _ = try collectEvents(&client, arena);
        break :finished run_id;
    };
    try t.stop();

    // The record of a run that was in progress when its operord was killed,
    // with a line it was writing when that happened.
    const interrupted_id = "20260101-000000-1";
    try t.workspace.writeFile("state/runs/" ++ interrupted_id ++ "/run.json", try serde.json.toSlice(arena, api.run_get.Result{
        .run = .{
            .id = interrupted_id,
            .status = .running,
            .adapter_dir = "/adapters",
            .recipe = "/r.yaml",
            .dry_run = true,
            .created_at = 1_767_225_600_000,
            .finished_at = null,
            .err = null,
        },
        .columns = &.{},
        .frame_count = 0,
        .latest_frame = null,
        .summary = null,
    }));
    try t.workspace.writeFile("state/runs/" ++ interrupted_id ++ "/events.jsonl", "{\"run\":\"" ++ interrupted_id ++
        "\",\"seq\":1,\"event\":{\"type\":\"plan\",\"data\":{\"expected_iterations\":null}}}\n{\"run\":\"" ++ interrupted_id ++ "\",\"seq\":2,\"ev");

    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var client = try t.connect();
    defer client.deinit();

    const listed = (try client.call(arena, .@"run.list", .{})).result.runs;
    try std.testing.expectEqual(@as(usize, 2), listed.len);
    try std.testing.expectEqualStrings(interrupted_id, listed[0].id);
    try std.testing.expectEqual(protocol.event.Status.failed, listed[0].status);
    try std.testing.expectEqualStrings(Runs.interrupted_err, listed[0].err.?);
    try std.testing.expect(listed[0].finished_at != null);
    try std.testing.expectEqualStrings(finished_id, listed[1].id);
    try std.testing.expectEqual(protocol.event.Status.finished, listed[1].status);

    // The finished run's events and results are as they were.
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = finished_id })).result;
    const replayed = try collectEvents(&client, arena);
    try std.testing.expectEqualSlices(std.meta.Tag(protocol.event.Event), &dry_run_events, replayed.kinds);
    const got = (try client.call(arena, .@"run.get", .{ .run = finished_id })).result;
    try std.testing.expectEqual(@as(u64, 3), got.frame_count);
    try std.testing.expect(got.columns.len > 0 and got.latest_frame != null and got.summary != null);

    // The interrupted run's log ends with its final state.
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = interrupted_id })).result;
    const interrupted = try collectEvents(&client, arena);
    try std.testing.expectEqualSlices(std.meta.Tag(protocol.event.Event), &.{ .plan, .state }, interrupted.kinds);

    // A new run gets an ID of its own, and removing a run deletes its record.
    const new_id = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/r.yaml"),
        .dry_run = true,
    })).result.run;
    try std.testing.expect(!std.mem.eql(u8, new_id, finished_id));
    _ = (try client.call(arena, .@"run.cancel", .{ .run = new_id })).result;
    _ = (try client.call(arena, .@"run.remove", .{ .run = finished_id })).result;
    try std.testing.expectError(error.FileNotFound, t.workspace.tmp.dir.statFile(std.testing.io, try std.Io.Dir.path.join(arena, &.{ "state", "runs", finished_id }), .{}));
}

test "operord exits once it has had no clients and no runs for the idle timeout" {
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(std.Io.Duration.fromMilliseconds(100));
    {
        // A connected client keeps it running.
        var client = try t.connect();
        defer client.deinit();
        try std.testing.io.sleep(.fromMilliseconds(200), .awake);
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        _ = (try client.call(arena.allocator(), .@"daemon.status", .{})).result;
    }
    try t.finish();
}

const serde = @import("serde");
