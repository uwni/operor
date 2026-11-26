//! The server of `operor web` (docs/daemon/web-ui.md): serves the web UI's
//! files on 127.0.0.1 and connects each WebSocket of the page to operord,
//! through a connection of its own, so that the sessions opened on it end
//! with the WebSocket. On `/rpc`, JSON-RPC messages pass through unchanged,
//! one WebSocket message per line on operord's socket, so the page speaks
//! the protocol itself. On `/repl`, the gateway runs the REPL of `operor
//! repl` on the lines the page sends.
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
const bridge = @import("Gateway/bridge.zig");
const files = @import("Gateway/files.zig");
const repl = @import("Gateway/repl.zig");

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
    const query = target[path.len..];
    if (std.mem.eql(u8, path, "/rpc")) return gateway.openWebSocket(request, host, query, .rpc);
    if (std.mem.eql(u8, path, "/repl")) return gateway.openWebSocket(request, host, query, .repl);
    if (std.mem.startsWith(u8, path, "/api/")) return gateway.handleApi(request, path, query);

    if (!isRead(request.head.method)) return respondMethodNotAllowed(request, "GET, HEAD");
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

/// Answers a request to the API, which needs the token.
fn handleApi(gateway: *Gateway, request: *std.http.Server.Request, path: []const u8, query: []const u8) !bool {
    if (!gateway.hasBearerToken(request)) return respondText(request, .unauthorized, "the token is missing or wrong");
    var arena_state: std.heap.ArenaAllocator = .init(gateway.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const method = request.head.method;

    if (std.mem.eql(u8, path, "/api/info")) {
        if (!isRead(method)) return respondMethodNotAllowed(request, "GET, HEAD");
        return respondJson(request, gateway.info);
    }
    if (std.mem.eql(u8, path, "/api/files")) {
        if (!isRead(method)) return respondMethodNotAllowed(request, "GET, HEAD");
        const dir = try absolutePathParam(arena, query, "dir") orelse return respondText(request, .bad_request, "dir must be an absolute path");
        const listing = files.listJson(arena, gateway.io, dir) catch |err| return respondFileError(request, err);
        return respondJson(request, listing);
    }
    if (std.mem.eql(u8, path, "/api/file")) {
        if (!isRead(method) and method != .PUT) return respondMethodNotAllowed(request, "GET, HEAD, PUT");
        // A copy: reading the body invalidates the request's strings.
        const file_path = try absolutePathParam(arena, query, "path") orelse return respondText(request, .bad_request, "path must be an absolute path");
        if (method == .PUT) {
            var body_buffer: [8192]u8 = undefined;
            const body_reader = try request.readerExpectContinue(&body_buffer);
            const data = body_reader.allocRemaining(arena, .limited(files.max_file_len + 1)) catch |err| switch (err) {
                error.StreamTooLong => return respondText(request, .payload_too_large, too_large_text),
                else => |e| return e,
            };
            files.write(gateway.io, file_path, data) catch |err| return respondFileError(request, err);
            try request.respond("", .{
                .status = .no_content,
                .keep_alive = request.head.keep_alive,
                .extra_headers = &.{no_store},
            });
            return request.head.keep_alive;
        }
        const data = files.read(arena, gateway.io, file_path) catch |err| return respondFileError(request, err);
        try request.respond(data, .{
            .keep_alive = request.head.keep_alive,
            .extra_headers = &.{ text_type, no_store, no_sniff },
        });
        return request.head.keep_alive;
    }
    return respondText(request, .not_found, "not found");
}

const too_large_text = std.fmt.comptimePrint("the file is larger than {Bi}", .{files.max_file_len});

fn respondFileError(request: *std.http.Server.Request, err: anyerror) !bool {
    const status: std.http.Status, const text: []const u8 = switch (err) {
        error.NotEditable => .{ .forbidden, files.not_editable_text },
        error.FileNotFound => .{ .not_found, "no such file or directory" },
        error.AccessDenied, error.PermissionDenied => .{ .forbidden, "permission denied" },
        error.NotDir => .{ .bad_request, "not a directory" },
        error.IsDir => .{ .bad_request, "a directory, not a file" },
        error.StreamTooLong, error.FileTooBig => .{ .payload_too_large, too_large_text },
        error.OutOfMemory => return err,
        else => .{ .internal_server_error, @errorName(err) },
    };
    return respondText(request, status, text);
}

/// The percent-decoded value of query parameter `name` when it is an
/// absolute path, allocated in `arena`.
fn absolutePathParam(arena: std.mem.Allocator, query: []const u8, name: []const u8) !?[]const u8 {
    const value = queryParam(query, name) orelse return null;
    const decoded = std.Uri.percentDecodeInPlace(try arena.dupe(u8, value));
    return if (std.fs.path.isAbsolute(decoded)) decoded else null;
}

fn isRead(method: std.http.Method) bool {
    return method == .GET or method == .HEAD;
}

/// What a WebSocket of the page is for, by its path.
const Endpoint = enum {
    /// The page's JSON-RPC messages to and from operord (Gateway/bridge.zig).
    rpc,
    /// The REPL of `operor repl` (Gateway/repl.zig).
    repl,
};

/// Upgrades the request to a WebSocket for `endpoint` and connects it to
/// operord. Ends the HTTP connection.
fn openWebSocket(gateway: *Gateway, request: *std.http.Server.Request, host: []const u8, query: []const u8, endpoint: Endpoint) !bool {
    const key = switch (request.upgradeRequested()) {
        .websocket => |key| key orelse return respondText(request, .bad_request, "the WebSocket handshake has no key"),
        else => return respondText(request, .bad_request, switch (endpoint) {
            inline else => |e| "/" ++ @tagName(e) ++ " only takes WebSocket connections",
        }),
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
    switch (endpoint) {
        .rpc => bridge.run(gateway, &socket, stream),
        .repl => repl.run(gateway, &socket, stream),
    }
    return false;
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
/// empty, as it is written: still percent-encoded.
fn queryParam(query: []const u8, name: []const u8) ?[]const u8 {
    if (query.len == 0) return null;
    var it = std.mem.splitScalar(u8, query[1..], '&');
    while (it.next()) |pair| {
        const eq = std.mem.indexOfScalar(u8, pair, '=') orelse continue;
        if (std.mem.eql(u8, pair[0..eq], name)) return pair[eq + 1 ..];
    }
    return null;
}

fn respondJson(request: *std.http.Server.Request, json: []const u8) !bool {
    try request.respond(json, .{
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ json_type, no_store, no_sniff },
    });
    return request.head.keep_alive;
}

fn respondMethodNotAllowed(request: *std.http.Server.Request, allow: []const u8) !bool {
    try request.respond("method not allowed\n", .{
        .status = .method_not_allowed,
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ .{ .name = "allow", .value = allow }, text_type },
    });
    return request.head.keep_alive;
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

/// What `/api/info` returns: what the page needs before it connects, the
/// suffix of panel files, and the wording of what runs report, so that the
/// page says it as `operor run` does: the diagnostic messages, the lines of
/// the run's events and what the instrument errors mean.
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
    try json.objectField("panel_suffix");
    try json.write(files.panel_suffix);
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

test "query parameters are found by name" {
    try std.testing.expectEqualStrings("abc", queryParam("?token=abc", "token").?);
    try std.testing.expectEqualStrings("2", queryParam("?a=1&token=2", "token").?);
    try std.testing.expectEqual(@as(?[]const u8, null), queryParam("", "token"));
    try std.testing.expectEqual(@as(?[]const u8, null), queryParam("?tokens=1", "token"));
}
