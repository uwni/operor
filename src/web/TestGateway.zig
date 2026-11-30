//! A gateway of `operor web` for tests, which runs next to a `TestServer`,
//! with a page of its own.
const TestGateway = @This();

const std = @import("std");
const ws_client = @import("websocket");
const Gateway = @import("Gateway.zig");
const TestServer = @import("../daemon/TestServer.zig");

gateway: Gateway,
io: std.Io,
socket_path: []const u8,
task: std.Io.Future(std.Io.ConcurrentError!void),

const assets = [_]Gateway.Asset{
    .{ .path = "index.html", .content_type = "text/html; charset=utf-8", .data = "<p>page</p>" },
    .{ .path = "assets/index.js", .content_type = "text/javascript", .data = "run();" },
};

pub fn start(self: *TestGateway, t: *TestServer) !void {
    self.io = t.serverIo();
    self.socket_path = t.runtime_dir.socket_path;
    try self.gateway.init(t.serverAllocator(), self.io, .{
        .assets = &assets,
        .operord = .{ .context = self, .connectFn = connectOperord },
        .exe_name = "operor",
        .daemon_exe_name = "operord",
        .version = "test",
        .cwd = "/",
    });
    self.task = self.io.concurrent(Gateway.serve, .{&self.gateway}) catch |err| {
        self.gateway.deinit();
        return err;
    };
}

pub fn stop(self: *TestGateway) void {
    self.gateway.requestShutdown();
    self.task.await(self.io) catch {};
    self.gateway.deinit();
}

fn connectOperord(context: *anyopaque) !std.Io.net.Stream {
    const self: *TestGateway = @ptrCast(@alignCast(context));
    const address = try std.Io.net.UnixAddress.init(self.socket_path);
    return address.connect(self.io);
}

/// Sends one request on a connection of its own and returns the whole
/// response.
pub fn roundTrip(self: *TestGateway, gpa: std.mem.Allocator, comptime format: []const u8, args: anytype) ![]u8 {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", self.gateway.port());
    const stream = try address.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    var write_buffer: [512]u8 = undefined;
    var writer = stream.writer(io, &write_buffer);
    try writer.interface.print(format, args);
    try writer.interface.flush();
    var read_buffer: [4096]u8 = undefined;
    var reader = stream.reader(io, &read_buffer);
    return reader.interface.allocRemaining(gpa, .limited(1 << 20));
}

/// A WebSocket client that has done the handshake for `path` with `headers`.
pub fn openWebSocket(self: *TestGateway, path: []const u8, token: []const u8, headers: []const u8) !ws_client.Client {
    var client: ws_client.Client = try .init(std.testing.io, std.testing.allocator, .{ .port = self.gateway.port(), .host = "127.0.0.1" });
    errdefer client.deinit();
    var path_buffer: [128]u8 = undefined;
    try client.handshake(try std.mem.print(&path_buffer, "{s}?token={s}", .{ path, token }), .{ .timeout_ms = 5000, .headers = headers });
    try client.readTimeout(5000);
    return client;
}

/// The headers of a handshake from the gateway's own page.
pub fn ownHeaders(self: *TestGateway, buffer: []u8) ![]const u8 {
    return std.mem.print(buffer, "Host: {s}\r\nOrigin: http://{s}", .{ self.gateway.hosts[0], self.gateway.hosts[0] });
}
