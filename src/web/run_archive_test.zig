//! Integration tests for `GET /api/run-archive?run=<id>` (Gateway/run_archive.zig).
const std = @import("std");
const api = @import("api.zig");
const Gateway = @import("Gateway.zig");
const TestServer = @import("../daemon/TestServer.zig");
const fake = @import("../visa/fake.zig");

const adapter =
    \\metadata: {}
    \\commands:
    \\  set_voltage:
    \\    write: "VOLT {voltage:float}"
;

const sweep_recipe =
    \\instruments:
    \\  psu:
    \\    adapter: psu.yaml
    \\    resource: "TCPIP0::FAKE-PSU::INSTR"
    \\pipeline:
    \\  record: [v]
    \\  file_path: "data/{recipe}-{run}.csv"
    \\vars:
    \\  v: 0
    \\tasks:
    \\  - name: sweep
    \\    while: "$ITER < 3"
    \\    steps:
    \\      - compute: "$ITER"
    \\        assign: v
    \\      - call: psu.set_voltage
    \\        args:
    \\          voltage: "${v}"
;

const ArchiveGateway = struct {
    gateway: Gateway,
    io: std.Io,
    socket_path: []const u8,
    task: std.Io.Future(std.Io.ConcurrentError!void),

    const assets = [_]Gateway.Asset{
        .{ .path = "index.html", .content_type = "text/html; charset=utf-8", .data = "<p>ok</p>" },
    };

    fn start(self: *ArchiveGateway, t: *TestServer) !void {
        self.io = t.serverIo();
        self.socket_path = t.runtime_dir.socket_path;
        try self.gateway.init(t.serverAllocator(), self.io, .{
            .assets = &assets,
            .operord = .{ .context = self, .connectFn = connectOperord },
            .exe_name = "operor",
            .daemon_exe_name = "operord",
            .version = "test",
            .cwd = "/work",
        });
        self.task = self.io.concurrent(Gateway.serve, .{&self.gateway}) catch |err| {
            self.gateway.deinit();
            return err;
        };
    }

    fn stop(self: *ArchiveGateway) void {
        self.gateway.requestShutdown();
        self.task.await(self.io) catch {};
        self.gateway.deinit();
    }

    fn connectOperord(context: *anyopaque) !std.Io.net.Stream {
        const self: *ArchiveGateway = @ptrCast(@alignCast(context));
        const address = try std.Io.net.UnixAddress.init(self.socket_path);
        return address.connect(self.io);
    }

    fn get(self: *ArchiveGateway, arena: std.mem.Allocator, target: []const u8, token: ?[]const u8) !struct { status: u16, head: []const u8, body: []const u8 } {
        const io = std.testing.io;
        const address = try std.Io.net.IpAddress.parse("127.0.0.1", self.gateway.port());
        const stream = try address.connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var write_buffer: [1024]u8 = undefined;
        var writer = stream.writer(io, &write_buffer);
        if (token) |tok| {
            try writer.interface.print(
                "GET {s} HTTP/1.1\r\nHost: {s}\r\nAuthorization: {s}{s}\r\nConnection: close\r\n\r\n",
                .{ target, self.gateway.hosts[0], api.auth_scheme, tok },
            );
        } else {
            try writer.interface.print(
                "GET {s} HTTP/1.1\r\nHost: {s}\r\nConnection: close\r\n\r\n",
                .{ target, self.gateway.hosts[0] },
            );
        }
        try writer.interface.flush();
        var read_buffer: [4096]u8 = undefined;
        var reader = stream.reader(io, &read_buffer);
        const raw = try reader.interface.allocRemaining(arena, .limited(2 << 20));
        const split = std.mem.find(u8, raw, "\r\n\r\n") orelse return error.InvalidResponse;
        const first_line_end = std.mem.find(u8, raw, "\r\n") orelse return error.InvalidResponse;
        var parts = std.mem.splitScalar(u8, raw[0..first_line_end], ' ');
        _ = parts.next();
        const status = try std.fmt.parseInt(u16, parts.next() orelse return error.InvalidResponse, 10);
        return .{ .status = status, .head = raw[0..split], .body = raw[split + 4 ..] };
    }
};

test "/api/run-archive bundles metadata, logs, snapshots and CSV data for an ended run" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const io = std.testing.io;

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.workspace.writeFile("adapters/psu.yaml", adapter);
    try t.workspace.writeFile("recipes/sweep.yaml", sweep_recipe);
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var g: ArchiveGateway = undefined;
    try g.start(&t);
    defer g.stop();
    const token: []const u8 = &g.gateway.token;

    // Auth, validation, and missing-run status codes.
    const unauth = try g.get(arena, api.paths.run_archive ++ "?run=missing", null);
    try std.testing.expectEqual(@as(u16, 401), unauth.status);
    const bad = try g.get(arena, api.paths.run_archive, token);
    try std.testing.expectEqual(@as(u16, 400), bad.status);
    const missing = try g.get(arena, api.paths.run_archive ++ "?run=missing", token);
    try std.testing.expectEqual(@as(u16, 404), missing.status);

    // Execute a real run to completion, then mutate workspace sources to verify snapshots.
    var client = try t.connect();
    defer client.deinit();
    const run_id = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/sweep.yaml"),
        .dry_run = false,
    })).result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    _ = try TestServer.collectEvents(&client, arena);
    _ = (try client.call(arena, .@"run.unsubscribe", .{ .run = run_id })).result;

    try t.workspace.writeFile("recipes/sweep.yaml", "changed\n");
    try t.workspace.writeFile("adapters/psu.yaml", "changed\n");

    const target = try arena.print("{s}?{s}={s}", .{ api.paths.run_archive, api.params.run, run_id });
    const res = try g.get(arena, target, token);
    try std.testing.expectEqual(@as(u16, 200), res.status);
    try std.testing.expect(std.mem.find(u8, res.head, "application/zip") != null);
    const expected_disp = try arena.print("attachment; filename=\"{s}.zip\"", .{run_id});
    try std.testing.expect(std.mem.find(u8, res.head, expected_disp) != null);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "bundle.zip", .data = res.body });
    var file = try tmp.dir.openFile(io, "bundle.zip", .{});
    defer file.close(io);
    var read_buf: [4096]u8 = undefined;
    var reader = file.reader(io, &read_buf);
    try std.zip.extract(tmp.dir, &reader, .{});

    const run_json = try tmp.dir.readFileAlloc(io, try arena.print("{s}/run.json", .{run_id}), arena, .limited(65536));
    try std.testing.expect(std.mem.find(u8, run_json, run_id) != null);
    try std.testing.expect(std.mem.find(u8, run_json, "\"finished\"") != null);

    const events = try tmp.dir.readFileAlloc(io, try arena.print("{s}/events.jsonl", .{run_id}), arena, .limited(65536));
    try std.testing.expect(events.len > 0);

    const log_txt = try tmp.dir.readFileAlloc(io, try arena.print("{s}/log.txt", .{run_id}), arena, .limited(65536));
    try std.testing.expect(log_txt.len > 0);

    const snap_recipe = try tmp.dir.readFileAlloc(io, try arena.print("{s}/recipe/sweep.yaml", .{run_id}), arena, .limited(65536));
    try std.testing.expectEqualStrings(sweep_recipe, snap_recipe);

    const snap_adapter = try tmp.dir.readFileAlloc(io, try arena.print("{s}/adapters/psu.yaml", .{run_id}), arena, .limited(65536));
    try std.testing.expectEqualStrings(adapter, snap_adapter);

    const csv = try tmp.dir.readFileAlloc(io, try arena.print("{s}/data/sweep-{s}.csv", .{ run_id, run_id }), arena, .limited(65536));
    try std.testing.expectEqualStrings("\"v\"\n\"0\"\n\"1\"\n\"2\"\n", csv);
}
