//! HTTP/WebSocket server for a run's frames (see docs/api.md).
const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const pipeline_hub = @import("../executor/pipeline/hub.zig");
const frame_mod = @import("../executor/pipeline/frame.zig");

const Hub = pipeline_hub.Hub;
const Subscription = pipeline_hub.Subscription;
const Frame = frame_mod.Frame;

/// Default batching interval for WebSocket clients; they can change it.
const default_flush_ms: u64 = 100;

pub const ApiServer = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    /// Owned by the pipeline, which keeps it alive until the server is gone.
    hub: *Hub,
    columns: []const []const u8,
    net_server: std.Io.net.Server,
    accept_task: ?std.Io.Future(void) = null,
    connections: std.Io.Group = .init,

    /// Listens on `host` at `listen_port`; 0 picks a free port.
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        host: []const u8,
        listen_port: u16,
        hub: *Hub,
        columns: []const []const u8,
    ) !*ApiServer {
        const self = try allocator.create(ApiServer);
        errdefer allocator.destroy(self);

        const addr = try std.Io.net.IpAddress.parse(host, listen_port);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .hub = hub,
            .columns = columns,
            .net_server = try addr.listen(io, .{ .reuse_address = true }),
        };
        return self;
    }

    /// Stops the server and frees it.
    pub fn deinit(self: *ApiServer) void {
        self.stop();
        self.net_server.deinit(self.io);
        self.allocator.destroy(self);
    }

    /// The port the server listens on.
    pub fn port(self: *const ApiServer) u16 {
        return self.net_server.socket.address.getPort();
    }

    pub fn start(self: *ApiServer) !void {
        self.accept_task = try self.io.concurrent(acceptLoop, .{self});
    }

    /// Stops accepting and cancels every connection, waiting until they have
    /// closed. Safe to call more than once.
    pub fn stop(self: *ApiServer) void {
        if (self.accept_task) |*task| {
            task.cancel(self.io);
            self.accept_task = null;
        }
        self.connections.cancel(self.io);
    }

    fn acceptLoop(self: *ApiServer) void {
        while (true) {
            // Fails with error.Canceled when the server stops.
            const stream = self.net_server.accept(self.io) catch return;
            self.connections.concurrent(self.io, handleConn, .{ self, stream }) catch stream.close(self.io);
        }
    }

    fn handleConn(self: *ApiServer, stream: std.Io.net.Stream) void {
        defer stream.close(self.io);

        var read_buf: [4096]u8 = undefined;
        var stream_reader = stream.reader(self.io, &read_buf);
        var write_buf: [4096]u8 = undefined;
        var stream_writer = stream.writer(self.io, &write_buf);

        var http_server = std.http.Server.init(&stream_reader.interface, &stream_writer.interface);
        var request = http_server.receiveHead() catch return;

        switch (request.upgradeRequested()) {
            .websocket => |key_opt| {
                const key = key_opt orelse return;
                self.handleWebSocket(&request, key) catch {};
            },
            else => self.handleHttp(&request) catch {},
        }
    }

    // -----------------------------------------------------------------------
    // WebSocket
    // -----------------------------------------------------------------------

    fn handleWebSocket(
        self: *ApiServer,
        request: *std.http.Server.Request,
        key: []const u8,
    ) !void {
        var ws = try request.respondWebSocket(.{ .key = key });
        try ws.flush();

        const subscription = try self.hub.subscribe(pipeline_hub.default_subscription_buffer_size);
        defer self.hub.unsubscribe(subscription);

        var sender: FrameSender = .{
            .allocator = self.allocator,
            .io = self.io,
            .ws = &ws,
            .columns = self.columns,
            .subscription = subscription,
        };
        var sender_task = try self.io.concurrent(FrameSender.run, .{&sender});
        defer sender_task.cancel(self.io);

        // Read loop: handle client config messages such as {"flush_ms": 0}.
        while (true) {
            const msg = ws.readSmallMessage() catch break;
            if (msg.opcode != .text and msg.opcode != .binary) continue;

            const parsed = std.json.parseFromSlice(
                struct { flush_ms: ?u64 = null },
                self.allocator,
                msg.data,
                .{ .ignore_unknown_fields = true },
            ) catch continue;
            defer parsed.deinit();

            if (parsed.value.flush_ms) |ms| sender.flush_ms.store(ms, .release);
        }
    }

    // -----------------------------------------------------------------------
    // HTTP
    // -----------------------------------------------------------------------

    const Handler = *const fn (*ApiServer, *std.http.Server.Request) anyerror!void;

    const route_table: std.StaticStringMap(Handler) = .initComptime(.{
        .{ "/status", serveStatus },
        .{ "/columns", serveColumns },
    });

    fn handleHttp(self: *ApiServer, request: *std.http.Server.Request) !void {
        const target = request.head.target;
        const path = if (std.mem.indexOfScalar(u8, target, '?')) |q| target[0..q] else target;

        if (route_table.get(path)) |handler| return handler(self, request);

        try request.respond("{\"error\":\"not found\"}", .{
            .status = .not_found,
            .keep_alive = false,
            .extra_headers = &cors_json_headers,
        });
    }

    fn serveStatus(self: *ApiServer, request: *std.http.Server.Request) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        var status: Status = .{
            .running = self.hub.isRunning(),
            .frame_count = self.hub.frameCount(),
            .columns = self.columns,
        };
        if (try self.hub.latest(arena)) |frame| {
            for ((try frame.toApi(arena, self.columns)).fields) |field| try status.latest.put(arena, field.name, field.value);
        }
        try respondJson(arena, request, status);
    }

    fn serveColumns(self: *ApiServer, request: *std.http.Server.Request) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.allocator);
        defer arena_state.deinit();
        try respondJson(arena_state.allocator(), request, self.columns);
    }
};

/// What `/status` answers.
const Status = struct {
    running: bool,
    frame_count: u64,
    columns: []const []const u8,
    /// The latest frame's values by column, without the columns it has none
    /// for; empty before the first frame.
    latest: std.array_hash_map.String([]const u8) = .empty,
};

fn respondJson(arena: std.mem.Allocator, request: *std.http.Server.Request, value: anytype) !void {
    try request.respond(try serde.json.toSlice(arena, value), .{
        .status = .ok,
        .keep_alive = false,
        .extra_headers = &cors_json_headers,
    });
}

/// Sends a subscription's frames to one WebSocket client: every `flush_ms`
/// milliseconds in batches, or each frame at once when `flush_ms` is 0.
const FrameSender = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    ws: *std.http.Server.WebSocket,
    columns: []const []const u8,
    subscription: *Subscription,
    flush_ms: std.atomic.Value(u64) = .init(default_flush_ms),

    /// Runs until the run's frames end, the client goes away, or the task is canceled.
    fn run(self: *FrameSender) void {
        var frames: [pipeline_hub.default_subscription_buffer_size]Frame = undefined;
        while (true) {
            const ms = self.flush_ms.load(.acquire);
            const count = if (ms == 0)
                self.subscription.receive(&frames) catch return
            else count: {
                self.io.sleep(.fromMilliseconds(@intCast(ms)), .awake) catch return;
                break :count self.subscription.receiveQueued(&frames) catch return;
            };
            defer for (frames[0..count]) |*frame| frame.deinit(self.allocator);
            if (count > 0) self.send(frames[0..count]) catch return;
        }
    }

    fn send(self: *FrameSender, frames: []const Frame) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.allocator);
        defer arena_state.deinit();
        try self.ws.writeMessage(try batchJson(arena_state.allocator(), frames, self.columns), .text);
    }
};

/// One WebSocket message: `{"frames": [...]}`, each frame as operord's
/// clients get it too (`Frame.toApi`).
fn batchJson(arena: std.mem.Allocator, frames: []const Frame, columns: []const []const u8) ![]u8 {
    const batch = try arena.alloc(protocol.api.Frame, frames.len);
    for (frames, batch) |*frame, *out| out.* = try frame.toApi(arena, columns);
    return serde.json.toSlice(arena, .{ .frames = batch });
}

const cors_json_headers = [_]std.http.Header{
    .{ .name = "Content-Type", .value = "application/json" },
    .{ .name = "Access-Control-Allow-Origin", .value = "*" },
};

/// Sends `request` to the server over a fresh connection and returns the whole response.
fn httpRoundTrip(allocator: std.mem.Allocator, io: std.Io, server_port: u16, request: []const u8) ![]u8 {
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", server_port);
    const stream = try address.connect(io, .{ .mode = .stream });
    defer stream.close(io);

    var write_buf: [256]u8 = undefined;
    var writer = stream.writer(io, &write_buf);
    try writer.interface.writeAll(request);
    try writer.interface.flush();

    var read_buf: [1024]u8 = undefined;
    var reader = stream.reader(io, &read_buf);
    return reader.interface.allocRemaining(allocator, .limited(64 * 1024));
}

test "status reports the latest frame and the server stops with idle connections open" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const columns = [_][]const u8{ "voltage", "current" };

    const hub: *Hub = try .create(gpa, io, 64);
    defer hub.destroy();
    try hub.start();

    const server: *ApiServer = try .init(gpa, io, "127.0.0.1", 0, hub, &columns);
    defer server.deinit();
    try server.start();

    const before = try httpRoundTrip(gpa, io, server.port(), "GET /status HTTP/1.1\r\nHost: test\r\n\r\n");
    defer gpa.free(before);
    try std.testing.expect(std.mem.endsWith(
        u8,
        before,
        "\r\n\r\n{\"running\":true,\"frame_count\":0,\"columns\":[\"voltage\",\"current\"],\"latest\":{}}",
    ));
    const names = try httpRoundTrip(gpa, io, server.port(), "GET /columns HTTP/1.1\r\nHost: test\r\n\r\n");
    defer gpa.free(names);
    try std.testing.expect(std.mem.endsWith(u8, names, "\r\n\r\n[\"voltage\",\"current\"]"));

    const values = try gpa.alloc(?frame_mod.Value, 2);
    values[0] = .{ .float = 1.5 };
    values[1] = null;
    var frame: Frame = .{ .values = values };
    defer frame.deinit(gpa);
    hub.push(&frame);
    hub.stopAndJoin();

    const response = try httpRoundTrip(gpa, io, server.port(), "GET /status HTTP/1.1\r\nHost: test\r\n\r\n");
    defer gpa.free(response);
    try std.testing.expect(std.mem.endsWith(
        u8,
        response,
        "\r\n\r\n{\"running\":false,\"frame_count\":1,\"columns\":[\"voltage\",\"current\"],\"latest\":{\"voltage\":\"1.5\"}}",
    ));

    // A client that never sends a request must not keep the server from stopping.
    const idle_address = try std.Io.net.IpAddress.parse("127.0.0.1", server.port());
    const idle = try idle_address.connect(io, .{ .mode = .stream });
    defer idle.close(io);
    server.stop();
}

test "frames are sent as docs/api.md shows them, without the columns they have no value for" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const columns = [_][]const u8{ "voltage", "current", "$ITER" };

    var first = [_]?frame_mod.Value{ .{ .string = .borrow("1.230") }, null, .{ .int = 41 } };
    var second = [_]?frame_mod.Value{ null, .{ .string = .borrow("0.046") }, null };
    const frames = [_]Frame{ .{ .values = &first }, .{ .values = &second } };
    try std.testing.expectEqualStrings(
        "{\"frames\":[{\"fields\":[{\"name\":\"voltage\",\"value\":\"1.230\"},{\"name\":\"$ITER\",\"value\":\"41\"}]}," ++
            "{\"fields\":[{\"name\":\"current\",\"value\":\"0.046\"}]}]}",
        try batchJson(arena, &frames, &columns),
    );
}
