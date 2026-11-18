//! HTTP/WebSocket server for a run's frames (see docs/api.md).
const std = @import("std");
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

    /// Listens on all interfaces at `listen_port`; 0 picks a free port.
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        listen_port: u16,
        hub: *Hub,
        columns: []const []const u8,
    ) !*ApiServer {
        const self = try allocator.create(ApiServer);
        errdefer allocator.destroy(self);

        const addr = try std.Io.net.IpAddress.parse("0.0.0.0", listen_port);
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
        // Strip query string for routing.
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
        var out: std.Io.Writer.Allocating = .init(self.allocator);
        defer out.deinit();
        const w = &out.writer;

        try w.print(
            "{{\"running\":{s},\"frame_count\":{d},\"columns\":",
            .{ if (self.hub.isRunning()) "true" else "false", self.hub.frameCount() },
        );
        try writeColumnsJson(w, self.columns);
        try w.writeAll(",\"latest\":{");
        var latest = try self.hub.latest(self.allocator);
        defer if (latest) |*frame| frame.deinit(self.allocator);
        if (latest) |*frame| try writeLatestFieldsJson(w, frame, self.columns);
        try w.writeAll("}}");

        try request.respond(out.written(), .{
            .status = .ok,
            .keep_alive = false,
            .extra_headers = &cors_json_headers,
        });
    }

    fn serveColumns(self: *ApiServer, request: *std.http.Server.Request) !void {
        var out: std.Io.Writer.Allocating = .init(self.allocator);
        defer out.deinit();
        try writeColumnsJson(&out.writer, self.columns);

        try request.respond(out.written(), .{
            .status = .ok,
            .keep_alive = false,
            .extra_headers = &cors_json_headers,
        });
    }
};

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
        var out: std.Io.Writer.Allocating = .init(self.allocator);
        defer out.deinit();
        const w = &out.writer;

        try w.writeAll("{\"frames\":[");
        for (frames, 0..) |*frame, i| {
            if (i > 0) try w.writeByte(',');
            try writeFrameJson(w, frame, self.columns);
        }
        try w.writeAll("]}");

        try self.ws.writeMessage(out.written(), .text);
    }
};

const cors_json_headers = [_]std.http.Header{
    .{ .name = "Content-Type", .value = "application/json" },
    .{ .name = "Access-Control-Allow-Origin", .value = "*" },
};

fn writeColumnsJson(w: *std.Io.Writer, columns: []const []const u8) !void {
    try w.writeByte('[');
    for (columns, 0..) |col, i| {
        if (i > 0) try w.writeByte(',');
        try std.json.Stringify.encodeJsonString(col, .{}, w);
    }
    try w.writeByte(']');
}

/// Writes `"col":"value"` pairs for the columns present in `frame`.
fn writeLatestFieldsJson(w: *std.Io.Writer, frame: *const Frame, columns: []const []const u8) !void {
    var first = true;
    for (columns, 0..) |col, i| {
        const value = frame.getColumn(i) orelse continue;
        if (!first) try w.writeByte(',');
        first = false;
        try std.json.Stringify.encodeJsonString(col, .{}, w);
        try w.writeByte(':');
        try std.json.Stringify.encodeJsonString(value, .{}, w);
    }
}

fn writeFrameJson(w: *std.Io.Writer, frame: *const Frame, columns: []const []const u8) !void {
    try w.writeAll("{\"fields\":[");
    var first = true;
    for (columns, 0..) |name, col| {
        const value = frame.getColumn(col) orelse continue;
        if (!first) try w.writeByte(',');
        first = false;
        try w.writeAll("{\"name\":");
        try std.json.Stringify.encodeJsonString(name, .{}, w);
        try w.writeAll(",\"value\":");
        try std.json.Stringify.encodeJsonString(value, .{}, w);
        try w.writeByte('}');
    }
    try w.writeAll("]}");
}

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

    const server: *ApiServer = try .init(gpa, io, 0, hub, &columns);
    defer server.deinit();
    try server.start();

    const values = try gpa.alloc(?[]u8, 2);
    values[0] = try gpa.dupe(u8, "1.5");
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
        "{\"running\":false,\"frame_count\":1,\"columns\":[\"voltage\",\"current\"],\"latest\":{\"voltage\":\"1.5\"}}",
    ));

    // A client that never sends a request must not keep the server from stopping.
    const idle_address = try std.Io.net.IpAddress.parse("127.0.0.1", server.port());
    const idle = try idle_address.connect(io, .{ .mode = .stream });
    defer idle.close(io);
    server.stop();
}
