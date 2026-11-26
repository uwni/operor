//! Tests of the gateway of `operor web`, next to a test server: the requests
//! and hosts it answers, and the WebSockets it connects to operord.
const std = @import("std");
const Gateway = @import("Gateway.zig");
const files = @import("Gateway/files.zig");
const TestServer = @import("../daemon/TestServer.zig");
const fake = @import("../visa/fake.zig");
const tty = @import("../tty.zig");
const ws_client = @import("websocket");

const Asset = Gateway.Asset;
const Token = Gateway.Token;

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

    /// A WebSocket client that has done the handshake for `path` with `headers`.
    fn openWebSocket(self: *TestGateway, path: []const u8, token: []const u8, headers: []const u8) !ws_client.Client {
        var client: ws_client.Client = try .init(std.testing.io, std.testing.allocator, .{ .port = self.gateway.port(), .host = "127.0.0.1" });
        errdefer client.deinit();
        var path_buffer: [128]u8 = undefined;
        try client.handshake(try std.fmt.bufPrint(&path_buffer, "{s}?token={s}", .{ path, token }), .{ .timeout_ms = 5000, .headers = headers });
        try client.readTimeout(5000);
        return client;
    }

    /// The headers of a handshake from the gateway's own page.
    fn ownHeaders(self: *TestGateway, buffer: []u8) ![]const u8 {
        return std.fmt.bufPrint(buffer, "Host: {s}\r\nOrigin: http://{s}", .{ self.gateway.hosts[0], self.gateway.hosts[0] });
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
    // The page names panel files with the suffix the gateway lists and reads them by.
    try std.testing.expect(std.mem.indexOf(u8, info, "\"protocol\":2,") != null);
    try std.testing.expect(std.mem.indexOf(u8, info, "\"cwd\":\"/\",\"panel_suffix\":\"" ++ files.panel_suffix ++ "\",\"diagnostics\":{\"file_not_found\":\"file not found\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, info, "\"InstrumentLocked\":\"another program or VISA session is using it\"") != null);
    // The words of a diagnostic's line around its message.
    try std.testing.expect(std.mem.indexOf(u8, info, "\"diagnostic_line\":{\"fatal\":\"error: '{[file]s}'\"") != null);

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
    const own_headers = try g.ownHeaders(&origin_buffer);
    var other_buffer: [128]u8 = undefined;
    const foreign_headers = try std.fmt.bufPrint(&other_buffer, "Host: {s}\r\nOrigin: https://evil.example", .{g.gateway.hosts[0]});
    const wrong_token: Token = @splat('0');
    const refused = [_]struct { []const u8, []const u8 }{
        .{ &wrong_token, own_headers },
        .{ &g.gateway.token, foreign_headers },
    };
    for ([_][]const u8{ "/rpc", "/repl" }) |path| {
        for (refused) |case| {
            if (g.openWebSocket(path, case[0], case[1])) |opened| {
                var client = opened;
                client.deinit();
                return error.TestUnexpectedResult;
            } else |_| {}
        }
    }

    var client = try g.openWebSocket("/rpc", &g.gateway.token, own_headers);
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

test "with the token the page lists directories and reads and writes recipes, and nothing else" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var g: TestGateway = undefined;
    try g.start(&t);
    defer g.stop();
    const host = g.gateway.hosts[0];
    const token: []const u8 = &g.gateway.token;

    try t.workspace.writeFile("recipes/a.yaml", "tasks: []\n");
    try t.workspace.writeFile("recipes/sweep.YAML", "tasks: [] # upper case\n");
    try t.workspace.writeFile("recipes/psu" ++ files.panel_suffix, "{\"widgets\": []}\n");
    try t.workspace.writeFile("recipes/notes.txt", "not a recipe");
    try t.workspace.writeFile("recipes/b.toml", "tasks = []\n");
    try t.workspace.writeFile("recipes/.hidden.yaml", "tasks: []\n");
    try t.workspace.writeFile("recipes/with space/x.yaml", "tasks: []\n");
    try t.workspace.makePath("recipes/sub");
    const recipes = try t.path(arena, "recipes");
    const encoded = try std.mem.replaceOwned(u8, arena, recipes, " ", "%20");

    // Each file with its kind: recipes are YAML as `operor run` reads it, in any case.
    const listing = try g.roundTrip(arena, "GET /api/files?dir={s} HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.startsWith(u8, listing, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.indexOf(u8, listing, "\"entries\":[{\"name\":\"sub\",\"directory\":true,\"kind\":null},{\"name\":\"with space\",\"directory\":true,\"kind\":null}," ++
        "{\"name\":\"a.yaml\",\"directory\":false,\"kind\":\"recipe\"},{\"name\":\"psu" ++ files.panel_suffix ++ "\",\"directory\":false,\"kind\":\"panel\"}," ++
        "{\"name\":\"sweep.YAML\",\"directory\":false,\"kind\":\"recipe\"}]") != null);
    try std.testing.expect(std.mem.indexOf(u8, listing, try std.fmt.allocPrint(arena, "\"parent\":\"{s}\"", .{std.fs.path.dirname(recipes).?})) != null);
    const inner = try g.roundTrip(arena, "GET /api/files?dir={s}/with%20space HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.indexOf(u8, inner, "{\"name\":\"x.yaml\",\"directory\":false,\"kind\":\"recipe\"}") != null);

    const read = try g.roundTrip(arena, "GET /api/file?path={s}/a.yaml HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.startsWith(u8, read, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.endsWith(u8, read, "\r\n\r\ntasks: []\n"));
    const upper = try g.roundTrip(arena, "GET /api/file?path={s}/sweep.YAML HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.endsWith(u8, upper, "\r\n\r\ntasks: [] # upper case\n"));
    // The editor writes YAML, so the page does not read TOML recipes.
    const toml = try g.roundTrip(arena, "GET /api/file?path={s}/b.toml HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.startsWith(u8, toml, "HTTP/1.1 403"));
    try std.testing.expect(std.mem.endsWith(u8, toml, "\r\n\r\n" ++ files.not_editable_text ++ "\n"));

    const recipe = "tasks:\n  - name: new\n    steps: []\n";
    const written = try g.roundTrip(arena, "PUT /api/file?path={s}/b.yaml HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n{s}", .{ encoded, host, token, recipe.len, recipe });
    try std.testing.expect(std.mem.startsWith(u8, written, "HTTP/1.1 204"));
    const on_disk = try t.workspace.readFileAlloc(arena, "recipes/b.yaml", 1024);
    try std.testing.expectEqualStrings(recipe, on_disk);

    // Other files, relative paths and requests without the token are refused.
    const other = try g.roundTrip(arena, "PUT /api/file?path={s}/notes.txt HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx", .{ encoded, host, token });
    try std.testing.expect(std.mem.startsWith(u8, other, "HTTP/1.1 403"));
    const secret = try g.roundTrip(arena, "GET /api/file?path={s}/notes.txt HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.startsWith(u8, secret, "HTTP/1.1 403"));
    const relative = try g.roundTrip(arena, "GET /api/files?dir=recipes HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ host, token });
    try std.testing.expect(std.mem.startsWith(u8, relative, "HTTP/1.1 400"));
    const missing = try g.roundTrip(arena, "GET /api/file?path={s}/none.yaml HTTP/1.1\r\nHost: {s}\r\nAuthorization: Bearer {s}\r\nConnection: close\r\n\r\n", .{ encoded, host, token });
    try std.testing.expect(std.mem.startsWith(u8, missing, "HTTP/1.1 404"));
    const anonymous = try g.roundTrip(arena, "PUT /api/file?path={s}/b.yaml HTTP/1.1\r\nHost: {s}\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx", .{ encoded, host });
    try std.testing.expect(std.mem.startsWith(u8, anonymous, "HTTP/1.1 401"));
    try std.testing.expectEqualStrings(recipe, try t.workspace.readFileAlloc(arena, "recipes/b.yaml", 1024));
}

/// Types `line` and Enter on the page's terminal, which sends the keys in
/// a text message.
fn typeLine(client: *ws_client.Client, line: []const u8) !void {
    var buffer: [256]u8 = undefined;
    const message = buffer[0 .. line.len + 1];
    // The client masks the message in place.
    @memcpy(message[0..line.len], line);
    message[line.len] = '\r';
    try client.write(message);
}

/// Reads what the REPL draws until it ends with `prompt`, which is when it
/// waits for the next line.
fn printedUntil(client: *ws_client.Client, arena: std.mem.Allocator, prompt: []const u8) ![]const u8 {
    var printed: std.ArrayList(u8) = .empty;
    while (!std.mem.endsWith(u8, printed.items, prompt)) {
        const message = (try client.read()) orelse return error.Timeout;
        defer client.done(message);
        try std.testing.expectEqual(.binary, message.type);
        try printed.appendSlice(arena, message.data);
    }
    return printed.items;
}

fn expectContains(haystack: []const u8, needle: []const u8) !void {
    if (std.mem.indexOf(u8, haystack, needle) == null) {
        std.debug.print("expected to find '{f}' in '{f}'\n", .{ std.zig.fmtString(needle), std.zig.fmtString(haystack) });
        return error.TestExpectedContains;
    }
}

/// Waits until operord has `count` clients.
fn waitForClients(checker: *@import("protocol").Client, arena: std.mem.Allocator, count: usize) !void {
    var waited_ms: u32 = 0;
    while ((try checker.call(arena, .@"daemon.status", .{})).result.clients != count) : (waited_ms += 10) {
        if (waited_ms > 5000) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(10), .awake);
    }
}

test "the REPL edits lines from the page's keys, and the instruments it opens close with its WebSocket" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var g: TestGateway = undefined;
    try g.start(&t);
    defer g.stop();
    var checker = try t.connect();
    defer checker.deinit();
    var headers_buffer: [128]u8 = undefined;
    const headers = try g.ownHeaders(&headers_buffer);
    const prompt = tty.styledText("repl> ", .{.aqua});
    const psu_prompt = tty.styledText("repl[psu]> ", .{.aqua});

    var client = try g.openWebSocket("/repl", &g.gateway.token, headers);
    try expectContains(try printedUntil(&client, arena, prompt), "open [<addr>]");
    try typeLine(&client, "open TCPIP0::FAKE-PSU::INSTR as psu");
    try expectContains(try printedUntil(&client, arena, psu_prompt), "Connected to TCPIP0::FAKE-PSU::INSTR (psu)");
    try typeLine(&client, "write VOLT 3.3");
    try expectContains(try printedUntil(&client, arena, psu_prompt), "ok\n");
    try typeLine(&client, "query VOLT?");
    try expectContains(try printedUntil(&client, arena, psu_prompt), "3.3\n");
    // The next line answers the REPL's question.
    try typeLine(&client, "open");
    try expectContains(try printedUntil(&client, arena, "Enter index: "), "  1) USB0::0x1234::0x5678::FAKE01::INSTR\n");
    try typeLine(&client, "1");
    try expectContains(try printedUntil(&client, arena, psu_prompt), "Connected to USB0::0x1234::0x5678::FAKE01::INSTR (d1)");

    // operord opened the instruments on the gateway's connection, so no one
    // else can, until the page closes the WebSocket.
    try std.testing.expectEqual(protocol_code.instrument_in_use, (try checker.call(arena, .@"session.open", .{ .resource = "TCPIP0::FAKE-PSU::INSTR" })).failure.code);
    client.close(.{}) catch {};
    client.deinit();
    try waitForClients(&checker, arena, 1);
    const reopened = (try checker.call(arena, .@"session.open", .{ .resource = "TCPIP0::FAKE-PSU::INSTR" })).result.session;
    _ = try checker.call(arena, .@"session.close", .{ .session = reopened });

    // `quit` ends the REPL, and the gateway closes the WebSocket.
    var quitting = try g.openWebSocket("/repl", &g.gateway.token, headers);
    defer quitting.deinit();
    _ = try printedUntil(&quitting, arena, prompt);
    try typeLine(&quitting, "quit");
    // The line typed is drawn, and then the WebSocket closes.
    try std.testing.expectEqualStrings("quit\r\n", try printedUntil(&quitting, arena, "\r\n"));
    const closing = (try quitting.read()) orelse return error.Timeout;
    defer quitting.done(closing);
    try std.testing.expectEqual(.close, closing.type);
    try std.testing.expectEqualStrings("\x03\xe8the REPL ended", closing.data);
    try waitForClients(&checker, arena, 1);
}

const protocol_code = @import("protocol").rpc.Code;
