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

/// How long an operord that is started on demand stays without clients and
/// runs before it exits, unless told otherwise.
pub const default_idle_timeout: std.Io.Duration = .fromSeconds(10 * 60);
/// How long shutting down waits for the runs in progress to stop.
pub const shutdown_timeout: std.Io.Duration = .fromSeconds(30);

pub const Options = struct {
    /// The directory with the runs' records; created if needed.
    runs_dir: []const u8,
    /// operord's log file, for clients to show.
    log_file: []const u8,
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
        .runs = try .init(gpa, io, runs_dir, activity),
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

const testing = @import("../testing.zig");
const api = protocol.api;
const RuntimeDir = @import("RuntimeDir.zig");

/// A workspace with a runtime directory and a state directory, in which
/// servers can be started one after the other. Like the executables (see
/// `process_init.zig`), the server side allocates without recording stack
/// traces, which `std.testing.allocator` would do.
const TestServer = struct {
    workspace: testing.TestWorkspace,
    runtime_dir: RuntimeDir,
    /// The VISA library the server loads; null: the platform's.
    visa_lib: ?[]const u8,
    safe_allocator: std.heap.SafeAllocator,
    threaded: std.Io.Threaded,
    env: Env,
    server: Server,
    task: std.Io.Future(@typeInfo(@TypeOf(serve)).@"fn".return_type.?),

    fn init(self: *TestServer) !void {
        self.workspace = .init(std.testing.allocator);
        errdefer self.workspace.deinit();
        self.visa_lib = null;
        try self.workspace.makePath("run");
        try self.workspace.makePath("state");
    }

    fn deinit(self: *TestServer) void {
        self.workspace.deinit();
    }

    fn start(self: *TestServer, idle_timeout: ?std.Io.Duration) !void {
        const gpa = std.testing.allocator;
        const dir_path = try self.workspace.realpathAlloc("run");
        defer gpa.free(dir_path);
        self.runtime_dir = try .open(std.testing.io, gpa, dir_path, .operord);
        errdefer self.runtime_dir.close(std.testing.io, gpa);
        const state = try self.workspace.realpathAlloc("state");
        defer gpa.free(state);
        const runs_dir = try std.fs.path.join(gpa, &.{ state, "runs" });
        defer gpa.free(runs_dir);

        self.safe_allocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
        const server_gpa = self.safe_allocator.allocator();
        self.threaded = .init(server_gpa, .{});
        errdefer self.threaded.deinit();
        const io = self.threaded.io();
        self.env = .init(server_gpa, io, self.visa_lib);
        errdefer self.env.deinit();
        self.server = try .init(server_gpa, io, &self.env, try self.runtime_dir.listen(io), .{
            .runs_dir = runs_dir,
            .log_file = "operord.log",
            .version = "test",
            .idle_timeout = idle_timeout,
        });
        errdefer self.server.deinit();
        self.task = try io.concurrent(serve, .{&self.server});
    }

    /// Shuts the server down and checks that it freed everything.
    fn stop(self: *TestServer) !void {
        self.server.requestShutdown();
        return self.finish();
    }

    /// Waits for the server to stop by itself, then checks that it freed
    /// everything.
    fn finish(self: *TestServer) !void {
        const result = self.task.await(self.threaded.io());
        self.server.deinit();
        self.env.deinit();
        self.threaded.deinit();
        const leaks = self.safe_allocator.deinit();
        self.runtime_dir.close(std.testing.io, std.testing.allocator);
        try result;
        if (leaks != 0) return error.MemoryLeak;
    }

    fn connect(self: *TestServer) !protocol.Client {
        var client: protocol.Client = try .connect(std.testing.io, std.testing.allocator, self.runtime_dir.socket_path);
        errdefer client.deinit();
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        const reply = try client.call(arena.allocator(), .hello, .{ .protocol = api.version, .client = "test" });
        try std.testing.expectEqualStrings("test", reply.result.version);
        return client;
    }

    fn path(self: *TestServer, arena: std.mem.Allocator, sub_path: []const u8) ![]const u8 {
        const real = try self.workspace.realpathAlloc(sub_path);
        defer std.testing.allocator.free(real);
        return arena.dupe(u8, real);
    }

    fn writeDryRunRecipe(self: *TestServer) !void {
        try self.workspace.writeFile("adapters/psu.yaml",
            \\metadata: {}
            \\commands:
            \\  set_voltage:
            \\    write: "VOLT {voltage:float}"
        );
        try self.workspace.writeFile("recipes/r.yaml",
            \\instruments:
            \\  d1:
            \\    adapter: psu.yaml
            \\    resource: "USB0::1::INSTR"
            \\pipeline:
            \\  record: all
            \\vars:
            \\  v: 0
            \\tasks:
            \\  - name: sweep
            \\    while: "$ITER < 3"
            \\    steps:
            \\      - compute: "$ITER"
            \\        assign: v
            \\      - call: d1.set_voltage
            \\        args:
            \\          voltage: "${v}"
        );
    }
};

/// Reads `run.event` notifications until the run's final state and returns
/// their sequence numbers and types.
fn collectEvents(client: *protocol.Client, arena: std.mem.Allocator) !struct { seqs: []u64, kinds: []std.meta.Tag(protocol.event.Event) } {
    var seqs: std.ArrayList(u64) = .empty;
    var kinds: std.ArrayList(std.meta.Tag(protocol.event.Event)) = .empty;
    while (try client.next(arena)) |notification| {
        const run_event = switch (notification) {
            .@"run.event" => |run_event| run_event,
            .@"run.frames" => continue,
        };
        const seq = run_event.seq orelse continue;
        try seqs.append(arena, seq);
        try kinds.append(arena, run_event.event);
        if (run_event.event == .state and run_event.event.state.status.isFinal()) break;
    }
    return .{ .seqs = seqs.items, .kinds = kinds.items };
}

const dry_run_events = [_]std.meta.Tag(protocol.event.Event){ .plan, .state, .task, .dry_run, .dry_run, .dry_run, .summary, .state };

test "a client starts a dry run and receives its events, and another one resumes" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.writeDryRunRecipe();

    var client = try t.connect();
    defer client.deinit();
    const started = try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/r.yaml"),
        .dry_run = true,
    });
    const run_id = started.result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    const all = try collectEvents(&client, arena);
    try std.testing.expectEqualSlices(std.meta.Tag(protocol.event.Event), &dry_run_events, all.kinds);
    for (all.seqs, 1..) |seq, expected| try std.testing.expectEqual(@as(u64, expected), seq);

    // A second client that already saw the first four events gets the rest.
    var second = try t.connect();
    defer second.deinit();
    _ = (try second.call(arena, .@"run.subscribe", .{ .run = run_id, .from_seq = 5 })).result;
    const rest = try collectEvents(&second, arena);
    try std.testing.expectEqualSlices(u64, all.seqs[4..], rest.seqs);

    const listed = (try client.call(arena, .@"run.list", .{})).result.runs;
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqual(protocol.event.Status.finished, listed[0].status);
    const got = (try client.call(arena, .@"run.get", .{ .run = run_id })).result;
    try std.testing.expectEqual(@as(u64, 3), got.frame_count);
    try std.testing.expect(got.summary != null);

    try std.testing.expectEqual(protocol.rpc.Code.already_subscribed, (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).failure.code);
    _ = (try client.call(arena, .@"run.unsubscribe", .{ .run = run_id })).result;
    _ = (try client.call(arena, .@"run.remove", .{ .run = run_id })).result;
    try std.testing.expectEqual(protocol.rpc.Code.run_not_found, (try client.call(arena, .@"run.get", .{ .run = run_id })).failure.code);
}

test "requests that cannot be served are answered with errors" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.workspace.makePath("adapters");
    try t.workspace.writeFile("recipes/bad.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    if: "1 / 0"
        \\    steps: []
    );
    try t.workspace.writeFile("recipes/forever.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: forever
        \\    while: true
        \\    steps:
        \\      - sleep_ms: 1
    );

    // Without a successful hello, only the status and shutdown work.
    var greeted_late: protocol.Client = try .connect(std.testing.io, std.testing.allocator, t.runtime_dir.socket_path);
    defer greeted_late.deinit();
    try std.testing.expectEqual(protocol.rpc.Code.hello_required, (try greeted_late.call(arena, .@"run.list", .{})).failure.code);
    try std.testing.expectEqual(protocol.rpc.Code.protocol_mismatch, (try greeted_late.call(arena, .hello, .{ .protocol = api.version + 1, .client = "future" })).failure.code);
    try std.testing.expectEqualStrings("test", (try greeted_late.call(arena, .@"daemon.status", .{})).result.version);

    var client = try t.connect();
    defer client.deinit();
    const adapters = try t.path(arena, "adapters");

    const relative = try client.call(arena, .@"run.start", .{ .adapter_dir = "adapters", .recipe = "/r.yaml" });
    try std.testing.expectEqual(protocol.rpc.Code.invalid_params, relative.failure.code);

    // Recipe problems come back as the events `operor run` would print.
    const bad = try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/bad.yaml"), .dry_run = true });
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, bad.failure.code);
    const events = bad.failure.data.?.events;
    try std.testing.expect(events.len > 0);
    for (events) |ev| try std.testing.expect(ev == .diagnostic);
    const preview = try client.call(arena, .@"recipe.preview", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/bad.yaml") });
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, preview.failure.code);

    // A run in progress blocks removal and a plain shutdown, until it is cancelled.
    const run_id = (try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/forever.yaml"), .dry_run = true })).result.run;
    try std.testing.expectEqual(protocol.rpc.Code.run_active, (try client.call(arena, .@"run.remove", .{ .run = run_id })).failure.code);
    try std.testing.expectEqual(protocol.rpc.Code.run_active, (try client.call(arena, .@"daemon.shutdown", .{})).failure.code);
    try std.testing.expectEqual(@as(usize, 1), (try client.call(arena, .@"daemon.status", .{})).result.active_runs);
    _ = (try client.call(arena, .@"run.cancel", .{ .run = run_id })).result;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    const cancelled = try collectEvents(&client, arena);
    try std.testing.expectEqual(std.meta.Tag(protocol.event.Event).state, cancelled.kinds[cancelled.kinds.len - 1]);
    try std.testing.expectEqual(protocol.event.Status.cancelled, (try client.call(arena, .@"run.get", .{ .run = run_id })).result.run.status);
}

test "sessions need VISA, and only their own connection can use them" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa_lib = "/nonexistent/visa";
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    // The events say why, as they do when a run cannot start.
    const opened = (try client.call(arena, .@"session.open", .{ .resource = "GPIB0::1::INSTR" })).failure;
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, opened.code);
    try std.testing.expectEqualStrings("/nonexistent/visa", opened.data.?.events[0].setup_error.visa_library.path.?);

    const not_found = protocol.rpc.Code.session_not_found;
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.write", .{ .session = 1, .data = .{ .text = "*RST" } })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.query", .{ .session = 1, .data = .{ .base64 = "KklETj8=" } })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.read", .{ .session = 1 })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.set", .{ .session = 1, .settings = .{ .timeout_ms = 100 } })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.close", .{ .session = 1 })).failure.code);
}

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
    try std.testing.expectError(error.FileNotFound, t.workspace.tmp.dir.statFile(std.testing.io, try std.fs.path.join(arena, &.{ "state", "runs", finished_id }), .{}));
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
