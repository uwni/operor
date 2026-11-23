//! The server of `operor web` (docs/daemon.md, section 8.3): serves the web
//! UI's files on 127.0.0.1 and connects each WebSocket of the page to
//! operord, through a connection of its own. JSON-RPC messages pass through
//! unchanged, one WebSocket message per line on operord's socket, so the
//! page speaks the protocol itself and its sessions end with the WebSocket.
//!
//! Anyone on the machine can connect to a TCP port, and any web page the
//! browser shows can try to, so only requests that carry the token `operor
//! web` prints reach operord or the API, and every request must name this
//! server in `Host`, which defeats DNS rebinding. The token travels in the
//! address's fragment, which browsers never send to a server, and the page
//! keeps it in `localStorage`; cookies are not used because they are not
//! kept apart by port (RFC 6265, section 8.5).
const Gateway = @This();

const std = @import("std");
const protocol = @import("protocol");
const websocket = @import("websocket.zig");
const diagnostic_messages = @import("../diagnostic_messages.zon");
const TextRenderer = @import("../executor/TextRenderer.zig");
const InstrumentSession = @import("../executor/InstrumentSession.zig");

const rpc = protocol.rpc;

/// A file of the web UI.
pub const Asset = struct {
    /// Without the leading slash, e.g. "index.html" or "assets/index.js".
    path: []const u8,
    content_type: []const u8,
    data: []const u8,
};

/// How the gateway reaches operord: one connection for each WebSocket.
pub const Operord = struct {
    context: *anyopaque,
    connectFn: *const fn (context: *anyopaque) anyerror!std.Io.net.Stream,

    fn connect(operord: Operord) !std.Io.net.Stream {
        return operord.connectFn(operord.context);
    }
};

pub const Options = struct {
    /// 0 lets the system pick a free port.
    port: u16 = 0,
    /// The page at "index.html", its scripts and styles.
    assets: []const Asset,
    operord: Operord,
    /// operor's version, which `/api/info` reports.
    version: []const u8,
    /// Absolute; where the page starts choosing files, which `/api/info` reports.
    cwd: []const u8,
};

/// Random bytes in a token.
const token_entropy = 32;
const token_len = token_entropy * 2;
/// The token as hex digits.
pub const Token = [token_len]u8;

gpa: std.mem.Allocator,
io: std.Io,
options: Options,
listener: std.Io.net.Server,
token: Token,
/// `127.0.0.1:<port>` and `localhost:<port>`, the hosts the page may use.
hosts: [2][]const u8,
hosts_buffer: [2][32]u8,
/// What `/api/info` returns. Owned.
info: []u8,
connections: std.Io.Group = .init,
shutdown_requested: std.Io.Event = .unset,

/// Listens on 127.0.0.1 and makes a new token. The gateway refers to itself,
/// so it must not move afterwards.
pub fn init(gateway: *Gateway, gpa: std.mem.Allocator, io: std.Io, options: Options) !void {
    var token_bytes: [token_entropy]u8 = undefined;
    try io.randomSecure(&token_bytes);
    const address = std.Io.net.IpAddress.parse("127.0.0.1", options.port) catch unreachable;
    var listener = try address.listen(io, .{ .reuse_address = true });
    errdefer listener.deinit(io);
    gateway.* = .{
        .gpa = gpa,
        .io = io,
        .options = options,
        .listener = listener,
        .token = std.fmt.bytesToHex(token_bytes, .lower),
        .hosts = undefined,
        .hosts_buffer = undefined,
        .info = try infoJson(gpa, options),
    };
    const port_number = gateway.port();
    gateway.hosts = .{
        std.fmt.bufPrint(&gateway.hosts_buffer[0], "127.0.0.1:{d}", .{port_number}) catch unreachable,
        std.fmt.bufPrint(&gateway.hosts_buffer[1], "localhost:{d}", .{port_number}) catch unreachable,
    };
}

pub fn deinit(gateway: *Gateway) void {
    gateway.listener.deinit(gateway.io);
    gateway.gpa.free(gateway.info);
    gateway.* = undefined;
}

pub fn port(gateway: *const Gateway) u16 {
    return gateway.listener.socket.address.getPort();
}

/// The address to open: the page, with the token in the fragment.
pub fn url(gateway: *const Gateway, allocator: std.mem.Allocator) ![]u8 {
    return allocator.print("http://{s}/#token={s}", .{ gateway.hosts[0], &gateway.token });
}

/// Serves until `requestShutdown`, then closes every connection, which ends
/// their connections to operord and with them the sessions they opened.
pub fn serve(gateway: *Gateway) std.Io.ConcurrentError!void {
    const io = gateway.io;
    var accept_task = try io.concurrent(acceptLoop, .{gateway});
    gateway.shutdown_requested.waitUncancelable(io);
    accept_task.cancel(io);
    gateway.connections.cancel(io);
}

/// Makes `serve` return. Async-signal-safe.
pub fn requestShutdown(gateway: *Gateway) void {
    gateway.shutdown_requested.set(gateway.io);
}

fn acceptLoop(gateway: *Gateway) void {
    const io = gateway.io;
    while (true) {
        const stream = gateway.listener.accept(io) catch |err| switch (err) {
            error.Canceled => return,
            // Out of file descriptors or similar: wait a moment instead of spinning.
            else => {
                io.sleep(.fromMilliseconds(100), .awake) catch return;
                continue;
            },
        };
        gateway.connections.concurrent(io, serveConnection, .{ gateway, stream }) catch stream.close(io);
    }
}

fn serveConnection(gateway: *Gateway, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    defer stream.close(io);
    var receive_buffer: [8192]u8 = undefined;
    var send_buffer: [8192]u8 = undefined;
    var reader = stream.reader(io, &receive_buffer);
    var writer = stream.writer(io, &send_buffer);
    var http: std.http.Server = .init(&reader.interface, &writer.interface);
    while (true) {
        var request = http.receiveHead() catch return;
        const keep_open = gateway.handle(&request) catch return;
        if (!keep_open) return;
    }
}

/// Answers one request. Returns whether the connection can take another.
fn handle(gateway: *Gateway, request: *std.http.Server.Request) !bool {
    const host = header(request, "host") orelse return respondText(request, .bad_request, "the request has no Host header");
    if (!gateway.isOwnHost(host)) return respondText(request, .forbidden, "this server only answers to 127.0.0.1 and localhost");

    const target = request.head.target;
    const path = target[0 .. std.mem.indexOfScalar(u8, target, '?') orelse target.len];
    if (std.mem.eql(u8, path, "/rpc")) return gateway.openRpc(request, host, target[path.len..]);

    if (request.head.method != .GET and request.head.method != .HEAD) {
        try request.respond("only GET\n", .{
            .status = .method_not_allowed,
            .keep_alive = request.head.keep_alive,
            .extra_headers = &.{ .{ .name = "allow", .value = "GET, HEAD" }, text_type },
        });
        return request.head.keep_alive;
    }
    if (std.mem.eql(u8, path, "/api/info")) {
        if (!gateway.hasBearerToken(request)) return respondText(request, .unauthorized, "the token is missing or wrong");
        try request.respond(gateway.info, .{
            .keep_alive = request.head.keep_alive,
            .extra_headers = &.{ json_type, no_store, no_sniff },
        });
        return request.head.keep_alive;
    }
    const asset_path = if (std.mem.eql(u8, path, "/")) "index.html" else path[1..];
    const asset = gateway.findAsset(asset_path) orelse return respondText(request, .not_found, "not found");
    if (std.mem.eql(u8, asset.path, "index.html")) {
        var policy_buffer: [512]u8 = undefined;
        try request.respond(asset.data, .{
            .keep_alive = request.head.keep_alive,
            .extra_headers = &.{
                .{ .name = "content-type", .value = asset.content_type },
                .{ .name = "content-security-policy", .value = contentSecurityPolicy(&policy_buffer, host) },
                .{ .name = "referrer-policy", .value = "no-referrer" },
                no_cache,
                no_sniff,
            },
        });
    } else {
        try request.respond(asset.data, .{
            .keep_alive = request.head.keep_alive,
            .extra_headers = &.{ .{ .name = "content-type", .value = asset.content_type }, no_cache, no_sniff },
        });
    }
    return request.head.keep_alive;
}

/// Upgrades `/rpc` to a WebSocket and connects it to operord. Ends the
/// HTTP connection.
fn openRpc(gateway: *Gateway, request: *std.http.Server.Request, host: []const u8, query: []const u8) !bool {
    const key = switch (request.upgradeRequested()) {
        .websocket => |key| key orelse return respondText(request, .bad_request, "the WebSocket handshake has no key"),
        else => return respondText(request, .bad_request, "/rpc only takes WebSocket connections"),
    };
    // Browsers send the page's origin with every WebSocket handshake. Only
    // the page this server serves may connect.
    const origin = header(request, "origin") orelse return respondText(request, .forbidden, "the WebSocket handshake has no Origin header");
    if (!std.mem.startsWith(u8, origin, "http://") or !std.mem.eql(u8, origin["http://".len..], host))
        return respondText(request, .forbidden, "WebSocket connections are only accepted from this server's own page");
    if (!gateway.isToken(queryParam(query, "token") orelse "")) return respondText(request, .unauthorized, "the token is missing or wrong");

    var ws = try request.respondWebSocket(.{ .key = key });
    try ws.flush();
    var socket: websocket.Socket = .{ .ws = ws, .io = gateway.io };
    const stream = gateway.options.operord.connect() catch |err| {
        var reason_buffer: [123]u8 = undefined;
        const reason = std.fmt.bufPrint(&reason_buffer, "cannot connect to operord: {t}", .{err}) catch &reason_buffer;
        socket.close(.internal_error, reason) catch {};
        return false;
    };
    defer stream.close(gateway.io);
    gateway.bridge(&socket, stream);
    return false;
}

/// Passes messages both ways until either side closes.
fn bridge(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    const Side = union(enum) { browser: void, operord: void };
    var results: [2]Side = undefined;
    var select: std.Io.Select(Side) = .init(io, &results);
    defer select.cancelDiscard();
    select.concurrent(.browser, fromBrowser, .{ gateway, socket, stream }) catch return;
    select.concurrent(.operord, toBrowser, .{ gateway, socket, stream }) catch return;
    // The side that is still open is canceled when this returns.
    _ = select.await() catch {};
}

/// Forwards the browser's messages to operord, one per line.
fn fromBrowser(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    var message: std.ArrayList(u8) = .empty;
    defer message.deinit(gateway.gpa);
    var buffer: [4096]u8 = undefined;
    var writer = stream.writer(io, &buffer);
    while (true) {
        socket.receive(gateway.gpa, &message, rpc.max_message_len) catch |err| {
            const code: websocket.CloseCode, const reason: []const u8 = switch (err) {
                error.ProtocolError => .{ .protocol_error, "the frames broke the WebSocket protocol" },
                error.UnsupportedData => .{ .unsupported_data, "only text messages are accepted" },
                error.InvalidData => .{ .invalid_data, "a text message must be UTF-8" },
                error.MessageTooBig => .{ .too_big, std.fmt.comptimePrint("a message may have at most {Bi}", .{rpc.max_message_len}) },
                // Closed, or the connection is gone.
                else => return,
            };
            socket.close(code, reason) catch {};
            return;
        };
        // operord reads one message per line.
        if (std.mem.indexOfScalar(u8, message.items, '\n') != null) {
            socket.close(.invalid_data, "a message may not contain a line break") catch {};
            return;
        }
        writer.interface.writeAll(message.items) catch return;
        writer.interface.writeByte('\n') catch return;
        writer.interface.flush() catch return;
    }
}

/// Forwards operord's messages to the browser, one per line.
fn toBrowser(gateway: *Gateway, socket: *websocket.Socket, stream: std.Io.net.Stream) void {
    const io = gateway.io;
    // A whole message and its newline.
    const buffer = gateway.gpa.alloc(u8, rpc.max_message_len + 1) catch {
        socket.close(.internal_error, "out of memory") catch {};
        return;
    };
    defer gateway.gpa.free(buffer);
    var reader = stream.reader(io, buffer);
    while (true) {
        const line = reader.interface.takeDelimiter('\n') catch |err| switch (err) {
            error.ReadFailed => {
                if (reader.err.? == error.Canceled) return;
                socket.close(.going_away, "lost the connection to operord") catch {};
                return;
            },
            error.StreamTooLong => {
                socket.close(.internal_error, std.fmt.comptimePrint("operord sent a message longer than {Bi}", .{rpc.max_message_len})) catch {};
                return;
            },
        } orelse {
            socket.close(.going_away, "operord closed the connection") catch {};
            return;
        };
        socket.send(line) catch return;
    }
}

fn isOwnHost(gateway: *const Gateway, host: []const u8) bool {
    for (gateway.hosts) |own| {
        if (std.ascii.eqlIgnoreCase(host, own)) return true;
    }
    return false;
}

fn isToken(gateway: *const Gateway, candidate: []const u8) bool {
    if (candidate.len != token_len) return false;
    return std.crypto.timing_safe.eql(Token, gateway.token, candidate[0..token_len].*);
}

fn hasBearerToken(gateway: *const Gateway, request: *const std.http.Server.Request) bool {
    const value = header(request, "authorization") orelse return false;
    const prefix = "Bearer ";
    if (!std.ascii.startsWithIgnoreCase(value, prefix)) return false;
    return gateway.isToken(value[prefix.len..]);
}

fn findAsset(gateway: *const Gateway, path: []const u8) ?Asset {
    for (gateway.options.assets) |asset| {
        if (std.mem.eql(u8, asset.path, path)) return asset;
    }
    return null;
}

fn header(request: *const std.http.Server.Request, name: []const u8) ?[]const u8 {
    var it = request.iterateHeaders();
    while (it.next()) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
    }
    return null;
}

/// The value of parameter `name` in `query`, which starts with '?' or is
/// empty. Values are taken as they are, without percent-decoding: the only
/// parameter is the token, which is hex.
fn queryParam(query: []const u8, name: []const u8) ?[]const u8 {
    if (query.len == 0) return null;
    var it = std.mem.splitScalar(u8, query[1..], '&');
    while (it.next()) |pair| {
        const eq = std.mem.indexOfScalar(u8, pair, '=') orelse continue;
        if (std.mem.eql(u8, pair[0..eq], name)) return pair[eq + 1 ..];
    }
    return null;
}

fn respondText(request: *std.http.Server.Request, status: std.http.Status, text: []const u8) !bool {
    var body_buffer: [256]u8 = undefined;
    const body = std.fmt.bufPrint(&body_buffer, "{s}\n", .{text}) catch text;
    try request.respond(body, .{
        .status = status,
        .keep_alive = false,
        .extra_headers = &.{ text_type, no_store, no_sniff },
    });
    return false;
}

/// The page runs only its own scripts and connects only to this server.
/// Styles may be inline because components set them on elements.
fn contentSecurityPolicy(buffer: []u8, host: []const u8) []const u8 {
    return std.fmt.bufPrint(buffer, "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; " ++
        "img-src 'self' data:; connect-src 'self' ws://{s}; base-uri 'none'; form-action 'none'; frame-ancestors 'none'", .{host}) catch unreachable;
}

const text_type: std.http.Header = .{ .name = "content-type", .value = "text/plain; charset=utf-8" };
const json_type: std.http.Header = .{ .name = "content-type", .value = "application/json" };
const no_store: std.http.Header = .{ .name = "cache-control", .value = "no-store" };
const no_cache: std.http.Header = .{ .name = "cache-control", .value = "no-cache" };
const no_sniff: std.http.Header = .{ .name = "x-content-type-options", .value = "nosniff" };

/// What `/api/info` returns: what the page needs before it connects, and
/// the wording of what runs report, so that the page says it as `operor run`
/// does: the diagnostic messages, the lines of the run's events and what
/// the instrument errors mean.
fn infoJson(gpa: std.mem.Allocator, options: Options) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    var json: std.json.Stringify = .{ .writer = &out.writer };
    try json.beginObject();
    try json.objectField("version");
    try json.write(options.version);
    try json.objectField("protocol");
    try json.write(protocol.api.version);
    try json.objectField("cwd");
    try json.write(options.cwd);
    try json.objectField("diagnostics");
    try writeTexts(&json, diagnostic_messages);
    try json.objectField("messages");
    try writeTexts(&json, TextRenderer.messages);
    try json.objectField("instrument_errors");
    try writeTexts(&json, InstrumentSession.error_descriptions);
    try json.endObject();
    return out.toOwnedSlice();
}

/// Writes a table of texts, a struct of string fields, as a JSON object.
fn writeTexts(json: *std.json.Stringify, comptime texts: anytype) !void {
    try json.beginObject();
    inline for (comptime std.meta.fieldNames(@TypeOf(texts))) |name| {
        try json.objectField(name);
        try json.write(@as([]const u8, @field(texts, name)));
    }
    try json.endObject();
}

const TestServer = @import("../daemon/TestServer.zig");
const ws_client = @import("websocket");

/// A gateway that runs next to a test server, with a page of its own.
const TestGateway = struct {
    gateway: Gateway,
    io: std.Io,
    socket_path: []const u8,
    task: std.Io.Future(std.Io.ConcurrentError!void),

    const assets = [_]Asset{
        .{ .path = "index.html", .content_type = "text/html; charset=utf-8", .data = "<p>page</p>" },
        .{ .path = "assets/index.js", .content_type = "text/javascript", .data = "run();" },
    };

    fn start(self: *TestGateway, t: *TestServer) !void {
        self.io = t.serverIo();
        self.socket_path = t.runtime_dir.socket_path;
        try self.gateway.init(t.serverAllocator(), self.io, .{
            .assets = &assets,
            .operord = .{ .context = self, .connectFn = connectOperord },
            .version = "test",
            .cwd = "/",
        });
        self.task = self.io.concurrent(serve, .{&self.gateway}) catch |err| {
            self.gateway.deinit();
            return err;
        };
    }

    fn stop(self: *TestGateway) void {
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
    fn roundTrip(self: *TestGateway, gpa: std.mem.Allocator, comptime format: []const u8, args: anytype) ![]u8 {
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

    /// A WebSocket client that has done the handshake with `headers`.
    fn openRpc(self: *TestGateway, token: []const u8, headers: []const u8) !ws_client.Client {
        var client: ws_client.Client = try .init(std.testing.io, std.testing.allocator, .{ .port = self.gateway.port(), .host = "127.0.0.1" });
        errdefer client.deinit();
        var path_buffer: [128]u8 = undefined;
        try client.handshake(try std.fmt.bufPrint(&path_buffer, "/rpc?token={s}", .{token}), .{ .timeout_ms = 5000, .headers = headers });
        try client.readTimeout(5000);
        return client;
    }
};

/// Sends a JSON-RPC message over `client` and returns the next message.
fn exchange(client: *ws_client.Client, gpa: std.mem.Allocator, message: []const u8) ![]u8 {
    const copy = try gpa.dupe(u8, message);
    defer gpa.free(copy);
    try client.write(copy);
    const reply = (try client.read()) orelse return error.Timeout;
    defer client.done(reply);
    return gpa.dupe(u8, reply.data);
}

test "the page and the API answer only to their own host, and the API only with the token" {
    const gpa = std.testing.allocator;
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var g: TestGateway = undefined;
    try g.start(&t);
    defer g.stop();
    const host = g.gateway.hosts[0];

    const page = try g.roundTrip(gpa, "GET / HTTP/1.1\r\nHost: {s}\r\nConnection: close\r\n\r\n", .{host});
    defer gpa.free(page);
    try std.testing.expect(std.mem.startsWith(u8, page, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.indexOf(u8, page, "connect-src 'self' ws://127.0.0.1:") != null);
    try std.testing.expect(std.mem.endsWith(u8, page, "<p>page</p>"));

    const script = try g.roundTrip(gpa, "GET /assets/index.js HTTP/1.1\r\nHost: {s}\r\nConnection: close\r\n\r\n", .{g.gateway.hosts[1]});
    defer gpa.free(script);
    try std.testing.expect(std.mem.indexOf(u8, script, "content-type: text/javascript") != null);

    // A page from another site that gets its name resolved to 127.0.0.1.
    const rebound = try g.roundTrip(gpa, "GET / HTTP/1.1\r\nHost: evil.example:{d}\r\n\r\n", .{g.gateway.port()});
    defer gpa.free(rebound);
    try std.testing.expect(std.mem.startsWith(u8, rebound, "HTTP/1.1 403"));

    const without_token = try g.roundTrip(gpa, "GET /api/info HTTP/1.1\r\nHost: {s}\r\n\r\n", .{host});
    defer gpa.free(without_token);
    try std.testing.expect(std.mem.startsWith(u8, without_token, "HTTP/1.1 401"));
    const info = try g.roundTrip(gpa, "GET /api/info HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ host, &g.gateway.token });
    defer gpa.free(info);
    try std.testing.expect(std.mem.startsWith(u8, info, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.indexOf(u8, info, "\"protocol\":2,\"cwd\":\"/\",\"diagnostics\":{\"file_not_found\":\"file not found\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, info, "\"InstrumentLocked\":\"another program or VISA session is using it\"") != null);

    const missing = try g.roundTrip(gpa, "GET /nothing HTTP/1.1\r\nHost: {s}\r\n\r\n", .{host});
    defer gpa.free(missing);
    try std.testing.expect(std.mem.startsWith(u8, missing, "HTTP/1.1 404"));
    const posted = try g.roundTrip(gpa, "POST / HTTP/1.1\r\nHost: {s}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", .{host});
    defer gpa.free(posted);
    try std.testing.expect(std.mem.startsWith(u8, posted, "HTTP/1.1 405"));
}

test "a WebSocket needs the token and the page's origin, and its operord connection ends with it" {
    const gpa = std.testing.allocator;
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var g: TestGateway = undefined;
    try g.start(&t);
    defer g.stop();

    var origin_buffer: [128]u8 = undefined;
    const own_headers = try std.fmt.bufPrint(&origin_buffer, "Host: {s}\r\nOrigin: http://{s}", .{ g.gateway.hosts[0], g.gateway.hosts[0] });
    var other_buffer: [128]u8 = undefined;
    const foreign_headers = try std.fmt.bufPrint(&other_buffer, "Host: {s}\r\nOrigin: https://evil.example", .{g.gateway.hosts[0]});
    const wrong_token: Token = @splat('0');
    const refused = [_]struct { []const u8, []const u8 }{
        .{ &wrong_token, own_headers },
        .{ &g.gateway.token, foreign_headers },
    };
    for (refused) |case| {
        if (g.openRpc(case[0], case[1])) |opened| {
            var client = opened;
            client.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }

    var client = try g.openRpc(&g.gateway.token, own_headers);
    const hello = try exchange(&client, gpa, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"hello\",\"params\":{\"protocol\":2,\"client\":\"test page\"}}");
    defer gpa.free(hello);
    try std.testing.expect(std.mem.startsWith(u8, hello, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocol\":2,"));

    var checker = try t.connect();
    defer checker.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    try std.testing.expectEqual(@as(usize, 2), (try checker.call(arena.allocator(), .@"daemon.status", .{})).result.clients);

    // Closing the WebSocket closes its connection to operord.
    client.close(.{}) catch {};
    client.deinit();
    var waited_ms: u32 = 0;
    while ((try checker.call(arena.allocator(), .@"daemon.status", .{})).result.clients != 1) : (waited_ms += 10) {
        if (waited_ms > 5000) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(10), .awake);
    }
}

test "query parameters are found by name" {
    try std.testing.expectEqualStrings("abc", queryParam("?token=abc", "token").?);
    try std.testing.expectEqualStrings("2", queryParam("?a=1&token=2", "token").?);
    try std.testing.expectEqual(@as(?[]const u8, null), queryParam("", "token"));
    try std.testing.expectEqual(@as(?[]const u8, null), queryParam("?tokens=1", "token"));
}
