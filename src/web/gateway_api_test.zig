//! Tests of the gateway HTTP interface (`api.zig`), `/api/info` wording tables
//! and line levels, `/api/files` typed listing JSON, and configured program /
//! client names across HTTP and `/repl`.
const std = @import("std");
const messages = @import("messages");
const protocol = @import("protocol");
const serde = @import("serde");
const ws_client = @import("websocket");
const api = @import("api.zig");
const Gateway = @import("Gateway.zig");
const TestServer = @import("../daemon/TestServer.zig");
const fake = @import("../visa/fake.zig");
const tty = @import("../tty.zig");

const CustomGateway = struct {
    gateway: Gateway,
    io: std.Io,
    socket_path: []const u8,
    task: std.Io.Future(std.Io.ConcurrentError!void),

    const assets = [_]Gateway.Asset{
        .{ .path = "index.html", .content_type = "text/html; charset=utf-8", .data = "<p>ok</p>" },
    };

    fn start(self: *CustomGateway, t: *TestServer, exe_name: []const u8, daemon_exe_name: []const u8, version: []const u8) !void {
        self.io = t.serverIo();
        self.socket_path = t.runtime_dir.socket_path;
        try self.gateway.init(t.serverAllocator(), self.io, .{
            .assets = &assets,
            .operord = .{ .context = self, .connectFn = connectOperord },
            .exe_name = exe_name,
            .daemon_exe_name = daemon_exe_name,
            .version = version,
            .cwd = "/work",
        });
        self.task = self.io.concurrent(Gateway.serve, .{&self.gateway}) catch |err| {
            self.gateway.deinit();
            return err;
        };
    }

    fn stop(self: *CustomGateway) void {
        self.gateway.requestShutdown();
        self.task.await(self.io) catch {};
        self.gateway.deinit();
    }

    fn connectOperord(context: *anyopaque) !std.Io.net.Stream {
        const self: *CustomGateway = @ptrCast(@alignCast(context));
        const address = try std.Io.net.UnixAddress.init(self.socket_path);
        return address.connect(self.io);
    }

    fn get(self: *CustomGateway, arena: std.mem.Allocator, target: []const u8) ![]const u8 {
        const io = std.testing.io;
        const address = try std.Io.net.IpAddress.parse("127.0.0.1", self.gateway.port());
        const stream = try address.connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var write_buffer: [512]u8 = undefined;
        var writer = stream.writer(io, &write_buffer);
        try writer.interface.print(
            "GET {s} HTTP/1.1\r\nHost: {s}\r\nAuthorization: {s}{s}\r\nConnection: close\r\n\r\n",
            .{ target, self.gateway.hosts[0], api.auth_scheme, &self.gateway.token },
        );
        try writer.interface.flush();
        var read_buffer: [4096]u8 = undefined;
        var reader = stream.reader(io, &read_buffer);
        const raw = try reader.interface.allocRemaining(arena, .limited(1 << 20));
        const split = std.mem.indexOf(u8, raw, "\r\n\r\n") orelse return error.InvalidResponse;
        try std.testing.expect(std.mem.startsWith(u8, raw, "HTTP/1.1 200"));
        return raw[split + 4 ..];
    }
};

test "/api/info carries configured program names, client name, version-mismatch advice and line levels" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var g: CustomGateway = undefined;
    try g.start(&t, "mycli", "mydaemon", "9.8.7");
    defer g.stop();

    // Gateway.url uses api.token_fragment and api.token_len lowercase hex digits.
    const opened_url = try g.gateway.url(arena);
    const frag_pos = std.mem.indexOf(u8, opened_url, api.token_fragment).?;
    const token = opened_url[frag_pos + api.token_fragment.len ..];
    try std.testing.expectEqual(@as(usize, api.token_len), token.len);
    for (token) |c| try std.testing.expect((c >= '0' and c <= '9') or (c >= 'a' and c <= 'f'));

    const body = try g.get(arena, api.paths.info);
    const parsed = try std.json.parseFromSlice(std.json.Value, arena, body, .{});
    const root = parsed.value.object;

    try std.testing.expectEqualStrings("mycli", root.get("exe_name").?.string);
    try std.testing.expectEqualStrings("mydaemon", root.get("daemon_exe_name").?.string);
    try std.testing.expectEqualStrings("9.8.7", root.get("version").?.string);
    try std.testing.expectEqual(@as(i64, protocol.api.version), root.get("protocol").?.integer);
    try std.testing.expectEqualStrings("mycli web 9.8.7", root.get("client_name").?.string);
    try std.testing.expectEqualStrings("/work", root.get("cwd").?.string);
    try std.testing.expectEqualStrings(api.panel_suffix, root.get("panel_suffix").?.string);

    const mismatch = root.get("version_mismatch").?.string;
    try messages.validateFormat(mismatch);
    try std.testing.expectEqualStrings(
        "mydaemon {[daemon_version]s} is running, but this page is from mycli 9.8.7. Stop it with 'mycli daemon stop' when no run is in progress.",
        mismatch,
    );

    // Every wording entry and its level are present and match `messages.lineLevel`.
    const run_msgs = root.get("messages").?.object;
    const run_lvls = root.get("message_levels").?.object;
    inline for (comptime std.meta.fieldNames(messages.RunMessageKey)) |name| {
        const expected_text: []const u8 = @field(messages.run, name);
        try std.testing.expectEqualStrings(expected_text, run_msgs.get(name).?.string);
        try std.testing.expectEqualStrings(@tagName(messages.lineLevel(expected_text)), run_lvls.get(name).?.string);
    }

    const diag_msgs = root.get("diagnostics").?.object;
    inline for (comptime std.meta.fieldNames(messages.DiagnosticMessageKey)) |name| {
        try std.testing.expectEqualStrings(@field(messages.diagnostics, name), diag_msgs.get(name).?.string);
    }

    const diag_line = root.get("diagnostic_line").?.object;
    inline for (comptime std.meta.fieldNames(messages.DiagnosticLineKey)) |name| {
        try std.testing.expectEqualStrings(@field(messages.diagnostic_line, name), diag_line.get(name).?.string);
    }

    const diag_lvls = root.get("diagnostic_levels").?.object;
    inline for (comptime std.meta.fieldNames(messages.DiagnosticSeverity)) |name| {
        const expected_level = messages.diagnostic_levels.get(@field(messages.DiagnosticSeverity, name));
        try std.testing.expectEqualStrings(@tagName(expected_level), diag_lvls.get(name).?.string);
    }
}

test "/api/files serializes as api.Listing" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var g: CustomGateway = undefined;
    try g.start(&t, "operor", "operord", "test");
    defer g.stop();

    try t.workspace.makePath("dir/sub");
    try t.workspace.writeFile("dir/r.yaml", "tasks: []\n");
    try t.workspace.writeFile("dir/p" ++ api.panel_suffix, "{}\n");
    const dir_path = try t.path(arena, "dir");
    const target = try std.fmt.allocPrint(arena, "{s}?{s}={s}", .{ api.paths.files, api.params.dir, dir_path });

    const body = try g.get(arena, target);
    const listing = try serde.json.fromSlice(api.Listing, arena, body);
    try std.testing.expectEqualStrings(dir_path, listing.dir);
    try std.testing.expectEqual(@as(usize, 3), listing.entries.len);
    try std.testing.expectEqualDeep(api.Entry{ .name = "sub", .directory = true, .kind = null }, listing.entries[0]);
    try std.testing.expectEqualDeep(api.Entry{ .name = "p" ++ api.panel_suffix, .directory = false, .kind = .panel }, listing.entries[1]);
    try std.testing.expectEqualDeep(api.Entry{ .name = "r.yaml", .directory = false, .kind = .recipe }, listing.entries[2]);
}

test "/repl identifies itself to operord using the gateway's configured executable name" {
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
    var g: CustomGateway = undefined;
    try g.start(&t, "mycli", "mydaemon", "9.8.7");
    defer g.stop();

    var headers_buf: [128]u8 = undefined;
    const headers = try std.fmt.bufPrint(&headers_buf, "Host: {s}\r\nOrigin: http://{s}", .{ g.gateway.hosts[0], g.gateway.hosts[0] });
    var client: ws_client.Client = try .init(std.testing.io, std.testing.allocator, .{ .port = g.gateway.port(), .host = "127.0.0.1" });
    defer client.deinit();
    var path_buf: [128]u8 = undefined;
    try client.handshake(
        try std.fmt.bufPrint(&path_buf, "{s}?{s}={s}", .{ api.paths.repl, api.params.token, &g.gateway.token }),
        .{ .timeout_ms = 5000, .headers = headers },
    );
    try client.readTimeout(5000);

    const prompt = tty.styledText("repl> ", .{.aqua});
    const psu_prompt = tty.styledText("repl[psu]> ", .{.aqua});
    try drainUntil(&client, arena, prompt);
    var cmd = "open TCPIP0::FAKE-PSU::INSTR as psu\r".*;
    try client.write(&cmd);
    try drainUntil(&client, arena, psu_prompt);

    // Another client attempting to open the same instrument sees the configured
    // executable name in the session owner's conflict message.
    var checker = try t.connect();
    defer checker.deinit();
    const reply = try checker.call(arena, .@"session.open", .{ .resource = "TCPIP0::FAKE-PSU::INSTR" });
    try std.testing.expectEqual(protocol.rpc.Code.instrument_in_use, reply.failure.code);
    try std.testing.expect(std.mem.indexOf(u8, reply.failure.message, "(mycli web REPL 9.8.7)") != null);
    client.close(.{}) catch {};
}

fn drainUntil(client: *ws_client.Client, arena: std.mem.Allocator, suffix: []const u8) !void {
    var out: std.ArrayList(u8) = .empty;
    while (!std.mem.endsWith(u8, out.items, suffix)) {
        const message = (try client.read()) orelse return error.Timeout;
        defer client.done(message);
        try out.appendSlice(arena, message.data);
    }
}

fn httpRequest(
    arena: std.mem.Allocator,
    port: u16,
    host: []const u8,
    method: []const u8,
    target: []const u8,
    token: []const u8,
    body: []const u8,
) !struct { status: u16, body: []const u8 } {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", port);
    const stream = try address.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    var write_buffer: [1024]u8 = undefined;
    var writer = stream.writer(io, &write_buffer);
    if (body.len > 0) {
        try writer.interface.print(
            "{s} {s} HTTP/1.1\r\nHost: {s}\r\nAuthorization: {s}{s}\r\nContent-Type: application/json\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n{s}",
            .{ method, target, host, api.auth_scheme, token, body.len, body },
        );
    } else {
        try writer.interface.print(
            "{s} {s} HTTP/1.1\r\nHost: {s}\r\nAuthorization: {s}{s}\r\nConnection: close\r\n\r\n",
            .{ method, target, host, api.auth_scheme, token },
        );
    }
    try writer.interface.flush();
    var read_buffer: [4096]u8 = undefined;
    var reader = stream.reader(io, &read_buffer);
    const raw = try reader.interface.allocRemaining(arena, .limited(1 << 20));
    const split = std.mem.indexOf(u8, raw, "\r\n\r\n") orelse return error.InvalidResponse;
    const first_line_end = std.mem.indexOf(u8, raw, "\r\n") orelse return error.InvalidResponse;
    var parts = std.mem.splitScalar(u8, raw[0..first_line_end], ' ');
    _ = parts.next();
    const status = try std.fmt.parseInt(u16, parts.next() orelse return error.InvalidResponse, 10);
    return .{ .status = status, .body = raw[split + 4 ..] };
}

test "/api/settings reads, validates, writes structured and raw TOML, and restricts non-admins" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    const ws_root = try t.path(arena, ".");
    const config_path = try std.fs.path.join(arena, &.{ ws_root, "nested", "config.toml" });
    const users = [_]protocol.Config.WebUser{
        .{ .user = "alice", .token = "alice-admin-secret-token-2026", .role = .admin },
        .{ .user = "bob", .token = "bob-regular-secret-token-2026", .role = .user },
    };

    var gateway: Gateway = undefined;
    try gateway.init(t.serverAllocator(), t.serverIo(), .{
        .assets = &CustomGateway.assets,
        .operord = .{ .context = undefined, .connectFn = undefined },
        .exe_name = "operor",
        .daemon_exe_name = "operord",
        .version = "test",
        .cwd = "/work",
        .users = &users,
        .config_path = config_path,
        .config_given = true,
        .pg_enabled = false,
    });
    var task = try t.serverIo().concurrent(Gateway.serve, .{&gateway});
    defer {
        gateway.requestShutdown();
        task.await(t.serverIo()) catch {};
        gateway.deinit();
    }

    // Regular user cannot read or write settings.
    const bob_get = try httpRequest(arena, gateway.port(), gateway.hosts[0], "GET", api.paths.settings, users[1].token, "");
    try std.testing.expectEqual(@as(u16, 403), bob_get.status);
    const bob_put = try httpRequest(arena, gateway.port(), gateway.hosts[0], "PUT", api.paths.settings, users[1].token, "{\"raw\":\"\"}");
    try std.testing.expectEqual(@as(u16, 403), bob_put.status);

    // Missing config.toml returns exists=false and defaults.
    const initial = try httpRequest(arena, gateway.port(), gateway.hosts[0], "GET", api.paths.settings, users[0].token, "");
    try std.testing.expectEqual(@as(u16, 200), initial.status);
    const init_res = try serde.json.fromSlice(api.SettingsResponse, arena, initial.body);
    try std.testing.expectEqualStrings(config_path, init_res.path.?);
    try std.testing.expect(!init_res.exists);
    try std.testing.expect(init_res.given);
    try std.testing.expect(!init_res.pg_enabled);
    try std.testing.expectEqualStrings("127.0.0.1", init_res.config.?.api.host);

    // Structured PUT creates parent dir, formats TOML, validates, and writes atomically.
    const put_json = try serde.json.toSlice(arena, api.SettingsWriteRequest{
        .config = .{
            .adapter_dir = "/lab/adapters",
            .operord = .{ .idle_timeout = 120 },
            .web = .{ .port = 7070 },
            .api = .{ .host = "0.0.0.0" },
            .database = .{
                .url = "postgresql://operor:pw@127.0.0.1:5432/lab",
                .pool_size = 6,
                .meta_schema = "operor",
                .data_schema = "optical",
            },
        },
    });
    const saved = try httpRequest(arena, gateway.port(), gateway.hosts[0], "PUT", api.paths.settings, users[0].token, put_json);
    try std.testing.expectEqual(@as(u16, 200), saved.status);
    const saved_res = try serde.json.fromSlice(api.SettingsResponse, arena, saved.body);
    try std.testing.expect(saved_res.exists);
    try std.testing.expectEqualStrings("/lab/adapters", saved_res.config.?.adapter_dir.?);
    try std.testing.expectEqual(@as(?u32, 120), saved_res.config.?.operord.idle_timeout);
    try std.testing.expectEqual(@as(?u16, 7070), saved_res.config.?.web.port);
    try std.testing.expectEqualStrings("0.0.0.0", saved_res.config.?.api.host);
    try std.testing.expectEqualStrings("optical", saved_res.config.?.database.?.data_schema);
    try std.testing.expect(std.mem.indexOf(u8, saved_res.raw, "adapter_dir = \"/lab/adapters\"") != null);

    // Invalid PUT is rejected with 400 and leaves the file on disk untouched.
    const bad = try httpRequest(arena, gateway.port(), gateway.hosts[0], "PUT", api.paths.settings, users[0].token, "{\"raw\":\"[api]\\nhost = \\\"not-an-ip\\\"\\n\"}");
    try std.testing.expectEqual(@as(u16, 400), bad.status);
    try std.testing.expect(std.mem.indexOf(u8, bad.body, "api.host") != null);

    const after_bad = try httpRequest(arena, gateway.port(), gateway.hosts[0], "GET", api.paths.settings, users[0].token, "");
    const after_bad_res = try serde.json.fromSlice(api.SettingsResponse, arena, after_bad.body);
    try std.testing.expectEqualStrings("0.0.0.0", after_bad_res.config.?.api.host);

    // Raw TOML PUT preserves comments.
    const raw_req = try serde.json.toSlice(arena, api.SettingsWriteRequest{
        .raw = "# Lab bench settings\nadapter_dir = \"/bench/adapters\"\n",
    });
    const raw_saved = try httpRequest(arena, gateway.port(), gateway.hosts[0], "PUT", api.paths.settings, users[0].token, raw_req);
    try std.testing.expectEqual(@as(u16, 200), raw_saved.status);
    const raw_res = try serde.json.fromSlice(api.SettingsResponse, arena, raw_saved.body);
    try std.testing.expect(std.mem.startsWith(u8, raw_res.raw, "# Lab bench settings\n"));
    try std.testing.expectEqualStrings("/bench/adapters", raw_res.config.?.adapter_dir.?);
}
