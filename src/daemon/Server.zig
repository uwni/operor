//! operord's server: accepts clients on a Unix domain socket, runs recipes
//! for them, and keeps the runs going no matter what happens to the clients.
const Server = @This();

const std = @import("std");
const builtin = @import("builtin");
const protocol = @import("protocol");
const Env = @import("../executor/Env.zig");
const Connection = @import("Connection.zig");
const Runs = @import("Runs.zig");

gpa: std.mem.Allocator,
io: std.Io,
env: *Env,
/// `Env` loads VISA on first use and is not thread-safe.
env_mutex: std.Io.Mutex = .init,
/// Version of operord, reported to clients.
version: []const u8,
pid: u32,
/// Milliseconds since the Unix epoch.
started_at: i64,
listener: std.Io.net.Server,
runs: Runs,
connections: std.Io.Group = .init,
clients: std.atomic.Value(usize) = .init(0),
shutdown_requested: std.Io.Event = .unset,

/// Listens on `socket_path`, where no file may exist yet.
pub fn init(gpa: std.mem.Allocator, io: std.Io, env: *Env, socket_path: []const u8, version: []const u8) !Server {
    const address = try std.Io.net.UnixAddress.init(socket_path);
    return .{
        .gpa = gpa,
        .io = io,
        .env = env,
        .version = version,
        .pid = processId(),
        .started_at = std.Io.Clock.real.now(io).toMilliseconds(),
        .listener = try address.listen(io, .{}),
        .runs = .init(gpa, io),
    };
}

/// Cancels the runs still in progress, waits for them, and frees everything.
pub fn deinit(server: *Server) void {
    server.runs.deinit();
    server.listener.deinit(server.io);
    server.* = undefined;
}

/// Serves clients until `requestShutdown` is called. Then stops accepting,
/// disconnects every client and cancels the runs in progress; `deinit`
/// waits for them to stop.
pub fn serve(server: *Server) std.Io.ConcurrentError!void {
    var accept_task = try server.io.concurrent(acceptLoop, .{server});
    server.shutdown_requested.waitUncancelable(server.io);
    accept_task.cancel(server.io);
    server.connections.cancel(server.io);
    server.runs.cancelAll();
}

/// Makes `serve` return. Async-signal-safe, so it can be called from a
/// signal handler.
pub fn requestShutdown(server: *Server) void {
    server.shutdown_requested.set(server.io);
}

pub fn status(server: *Server) protocol.api.daemon_status.Result {
    return .{
        .version = server.version,
        .protocol = protocol.api.version,
        .pid = server.pid,
        .started_at = server.started_at,
        .active_runs = server.runs.activeCount(),
        .clients = server.clients.load(.monotonic),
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

fn processId() u32 {
    return switch (builtin.os.tag) {
        .windows => std.os.windows.GetCurrentProcessId(),
        .linux => @intCast(std.os.linux.getpid()),
        else => @intCast(std.c.getpid()),
    };
}

const testing = @import("../testing.zig");
const api = protocol.api;

/// A server on a socket in a temporary directory, serving on its own task.
/// Like the executables (see `process_init.zig`), the server side allocates
/// without recording stack traces, which `std.testing.allocator` would do.
const TestServer = struct {
    workspace: testing.TestWorkspace,
    safe_allocator: std.heap.SafeAllocator,
    threaded: std.Io.Threaded,
    env: Env,
    runtime_dir: @import("RuntimeDir.zig"),
    server: Server,
    task: std.Io.Future(std.Io.ConcurrentError!void),

    fn start(self: *TestServer) !void {
        self.workspace = .init(std.testing.allocator);
        errdefer self.workspace.deinit();
        try self.workspace.makePath("run");
        const dir_path = try self.workspace.realpathAlloc("run");
        defer std.testing.allocator.free(dir_path);
        self.runtime_dir = try .open(std.testing.io, std.testing.allocator, dir_path);
        errdefer self.runtime_dir.close(std.testing.io, std.testing.allocator);

        self.safe_allocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
        const gpa = self.safe_allocator.allocator();
        self.threaded = .init(gpa, .{});
        errdefer self.threaded.deinit();
        const io = self.threaded.io();
        self.env = .init(io, null);
        errdefer self.env.deinit();
        self.server = try .init(gpa, io, &self.env, self.runtime_dir.socket_path, "test");
        errdefer self.server.deinit();
        self.task = try io.concurrent(serve, .{&self.server});
    }

    fn stop(self: *TestServer) !void {
        self.server.requestShutdown();
        const result = self.task.await(self.threaded.io());
        self.server.deinit();
        self.env.deinit();
        self.threaded.deinit();
        const leaks = self.safe_allocator.deinit();
        self.runtime_dir.close(std.testing.io, std.testing.allocator);
        self.workspace.deinit();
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

test "a client starts a dry run and receives its events, and another one resumes" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.start();
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
    );
    try t.workspace.writeFile("recipes/r.yaml",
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
    try std.testing.expectEqualSlices(std.meta.Tag(protocol.event.Event), &.{
        .plan, .state, .task, .dry_run, .dry_run, .dry_run, .summary, .state,
    }, all.kinds);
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
    try t.start();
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

    var greeted_late: protocol.Client = try .connect(std.testing.io, std.testing.allocator, t.runtime_dir.socket_path);
    defer greeted_late.deinit();
    try std.testing.expectEqual(protocol.rpc.Code.hello_required, (try greeted_late.call(arena, .@"run.list", .{})).failure.code);
    try std.testing.expectEqual(protocol.rpc.Code.protocol_mismatch, (try greeted_late.call(arena, .hello, .{ .protocol = api.version + 1, .client = "future" })).failure.code);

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

test "shutting down cancels runs and disconnects clients" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.start();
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
