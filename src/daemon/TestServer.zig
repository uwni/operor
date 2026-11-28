//! An operord server for tests, in a workspace with a runtime directory and
//! a state directory, in which servers can be started one after the other.
//! Like the executables (see `process_init.zig`), the server side allocates
//! without recording stack traces, which `std.testing.allocator` would do;
//! code under test that runs next to the server can use `serverIo` and
//! `serverAllocator`.
const TestServer = @This();

const std = @import("std");
const protocol = @import("protocol");
const testing = @import("../testing.zig");
const Env = @import("../executor/Env.zig");
const RunStore = @import("../store/RunStore.zig");
const Server = @import("Server.zig");
const RuntimeDir = @import("RuntimeDir.zig");

const api = protocol.api;

workspace: testing.TestWorkspace,
runtime_dir: RuntimeDir,
/// Where the server's VISA functions come from; by default the platform's
/// library.
visa: Env.VisaSource,
/// Optional `RunStore` injected into `Env`.
store: ?RunStore,
safe_allocator: std.heap.SafeAllocator,
threaded: std.Io.Threaded,
env: Env,
server: Server,
task: std.Io.Future(@typeInfo(@TypeOf(Server.serve)).@"fn".return_type.?),

pub fn init(self: *TestServer) !void {
    self.workspace = .init(std.testing.allocator);
    errdefer self.workspace.deinit();
    self.visa = .{ .library = null };
    self.store = null;
    try self.workspace.makePath("run");
    try self.workspace.makePath("state");
}

pub fn deinit(self: *TestServer) void {
    self.workspace.deinit();
}

pub fn start(self: *TestServer, idle_timeout: ?std.Io.Duration) !void {
    const gpa = std.testing.allocator;
    const dir_path = try self.workspace.realpathAlloc("run");
    defer gpa.free(dir_path);
    self.runtime_dir = try .open(std.testing.io, gpa, dir_path, .operord);
    errdefer self.runtime_dir.close(std.testing.io, gpa);
    const state = try self.workspace.realpathAlloc("state");
    defer gpa.free(state);
    const runs_dir = try std.Io.Dir.path.join(gpa, &.{ state, "runs" });
    defer gpa.free(runs_dir);

    self.safe_allocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    const server_gpa = self.safe_allocator.allocator();
    self.threaded = .init(server_gpa, .{});
    errdefer self.threaded.deinit();
    const io = self.threaded.io();
    self.env = try .init(server_gpa, io, .{ .visa = self.visa, .store = self.store });
    errdefer self.env.deinit();
    self.server = try .init(server_gpa, io, &self.env, try self.runtime_dir.listen(io), .{
        .runs_dir = runs_dir,
        .log_file = "operord.log",
        .version = "test",
        .idle_timeout = idle_timeout,
    });
    errdefer self.server.deinit();
    self.task = try io.concurrent(Server.serve, .{&self.server});
}

/// Shuts the server down and checks that it freed everything.
pub fn stop(self: *TestServer) !void {
    self.server.requestShutdown();
    return self.finish();
}

/// Waits for the server to stop by itself, then checks that it freed
/// everything.
pub fn finish(self: *TestServer) !void {
    const result = self.task.await(self.threaded.io());
    self.server.deinit();
    self.env.deinit();
    self.threaded.deinit();
    const leaks = self.safe_allocator.deinit();
    self.runtime_dir.close(std.testing.io, std.testing.allocator);
    try result;
    if (leaks != 0) return error.MemoryLeak;
}

pub fn connect(self: *TestServer) !protocol.Client {
    return self.connectAs(null, null);
}

pub fn connectAs(self: *TestServer, user: ?[]const u8, role: ?protocol.Config.Role) !protocol.Client {
    var client: protocol.Client = try .connect(std.testing.io, std.testing.allocator, self.runtime_dir.socket_path);
    errdefer client.deinit();
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const reply = try client.call(arena.allocator(), .hello, .{
        .protocol = api.version,
        .client = "test",
        .user = user,
        .role = role,
    });
    try std.testing.expectEqualStrings("test", reply.result.version);
    return client;
}

pub fn path(self: *TestServer, arena: std.mem.Allocator, sub_path: []const u8) ![]const u8 {
    const real = try self.workspace.realpathAlloc(sub_path);
    defer std.testing.allocator.free(real);
    return arena.dupe(u8, real);
}

pub fn writeDryRunRecipe(self: *TestServer) !void {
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

/// Reads `run.event` notifications until the run's final state and returns
/// their sequence numbers and types.
pub fn collectEvents(client: *protocol.Client, arena: std.mem.Allocator) !struct { seqs: []u64, kinds: []std.meta.Tag(protocol.event.Event) } {
    var seqs: std.ArrayList(u64) = .empty;
    var kinds: std.ArrayList(std.meta.Tag(protocol.event.Event)) = .empty;
    while (try client.next(arena)) |notification| {
        const run_event = switch (notification) {
            .@"run.event" => |run_event| run_event,
            else => continue,
        };
        const seq = run_event.seq orelse continue;
        try seqs.append(arena, seq);
        try kinds.append(arena, run_event.event);
        if (run_event.event == .state and run_event.event.state.status.isFinal()) break;
    }
    return .{ .seqs = seqs.items, .kinds = kinds.items };
}

/// The kinds of the events that a dry run of the recipe of
/// `writeDryRunRecipe` reports.
pub const dry_run_events = [_]std.meta.Tag(protocol.event.Event){ .plan, .state, .task, .dry_run, .dry_run, .dry_run, .summary, .state };

/// The server's Io.
pub fn serverIo(self: *TestServer) std.Io {
    return self.threaded.io();
}

/// The server's allocator, which does not record stack traces.
pub fn serverAllocator(self: *TestServer) std.mem.Allocator {
    return self.safe_allocator.allocator();
}
