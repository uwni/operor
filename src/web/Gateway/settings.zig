//! `GET /api/settings` and `PUT /api/settings` for `operor web`: reads,
//! formats, validates via `protocol.Config.parse`, and atomically writes the
//! active `config.toml` file (docs/config.md). Restricted to administrators
//! when multi-user authentication is active.
const std = @import("std");
const builtin = @import("builtin");
const protocol = @import("protocol");
const serde = @import("serde");
const api = @import("../api.zig");
const Gateway = @import("../Gateway.zig");
const auth = @import("auth.zig");

const Config = protocol.Config;

const max_settings_len = 64 * 1024;
const max_request_len = 128 * 1024;

const text_type: std.http.Header = .{ .name = "content-type", .value = "text/plain; charset=utf-8" };
const json_type: std.http.Header = .{ .name = "content-type", .value = "application/json" };
const no_store: std.http.Header = .{ .name = "cache-control", .value = "no-store" };
const no_sniff: std.http.Header = .{ .name = "x-content-type-options", .value = "nosniff" };

pub fn handle(
    gateway: *const Gateway,
    request: *std.http.Server.Request,
    identity: auth.Identity,
    arena: std.mem.Allocator,
) !bool {
    if (identity.role == .user) {
        return respondText(arena, request, .forbidden, "only administrators can view or edit settings");
    }
    const method = request.head.method;
    if (method == .GET or method == .HEAD) {
        const body = try readJson(gateway, arena);
        return respondJson(request, body);
    }
    if (method == .PUT) {
        const path = gateway.options.config_path orelse {
            return respondText(arena, request, .bad_request, "no settings file path is available");
        };
        var body_buffer: [8192]u8 = undefined;
        const body_reader = try request.readerExpectContinue(&body_buffer);
        const raw_body = body_reader.allocRemaining(arena, .limited(max_request_len + 1)) catch |err| switch (err) {
            error.StreamTooLong => return respondText(arena, request, .payload_too_large, "settings request is too large"),
            else => |e| return e,
        };
        const req = serde.json.fromSlice(api.SettingsWriteRequest, arena, raw_body) catch {
            return respondText(arena, request, .bad_request, "invalid settings payload");
        };
        const toml_text = if (req.raw) |r|
            r
        else if (req.config) |cfg|
            try formatToml(arena, cfg)
        else
            return respondText(arena, request, .bad_request, "either 'raw' or 'config' is required");

        if (toml_text.len > max_settings_len) {
            return respondText(arena, request, .payload_too_large, "settings file exceeds 64 KiB limit");
        }
        var problem: Config.Problem = .{ .path = path };
        const parsed = Config.parse(arena, toml_text, &problem) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => {
                const msg = try formatProblem(arena, problem, err);
                return respondText(arena, request, .bad_request, msg);
            },
        };
        writeAtomic(gateway.io, path, toml_text) catch |err| switch (err) {
            error.AccessDenied, error.PermissionDenied => return respondText(arena, request, .forbidden, "permission denied writing settings file"),
            else => {
                const msg = try std.fmt.allocPrint(arena, "could not write settings file: {t}", .{err});
                return respondText(arena, request, .internal_server_error, msg);
            },
        };
        const response_json = try serde.json.toSlice(arena, api.SettingsResponse{
            .path = path,
            .exists = true,
            .given = gateway.options.config_given,
            .raw = toml_text,
            .config = parsed,
            .parse_error = null,
            .pg_enabled = gateway.options.pg_enabled,
        });
        return respondJson(request, response_json);
    }
    try request.respond("method not allowed\n", .{
        .status = .method_not_allowed,
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ .{ .name = "allow", .value = "GET, HEAD, PUT" }, text_type },
    });
    return request.head.keep_alive;
}

fn readJson(gateway: *const Gateway, arena: std.mem.Allocator) ![]u8 {
    const path = gateway.options.config_path;
    if (path == null) {
        return serde.json.toSlice(arena, api.SettingsResponse{
            .path = null,
            .exists = false,
            .given = gateway.options.config_given,
            .raw = "",
            .config = .{},
            .parse_error = null,
            .pg_enabled = gateway.options.pg_enabled,
        });
    }
    const raw = std.Io.Dir.cwd().readFileAlloc(gateway.io, path.?, arena, .limited(max_settings_len)) catch |err| switch (err) {
        error.FileNotFound => {
            return serde.json.toSlice(arena, api.SettingsResponse{
                .path = path,
                .exists = false,
                .given = gateway.options.config_given,
                .raw = "",
                .config = .{},
                .parse_error = null,
                .pg_enabled = gateway.options.pg_enabled,
            });
        },
        else => |e| return e,
    };
    var problem: Config.Problem = .{ .path = path.? };
    if (Config.parse(arena, raw, &problem)) |cfg| {
        return serde.json.toSlice(arena, api.SettingsResponse{
            .path = path,
            .exists = true,
            .given = gateway.options.config_given,
            .raw = raw,
            .config = cfg,
            .parse_error = null,
            .pg_enabled = gateway.options.pg_enabled,
        });
    } else |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => {
            return serde.json.toSlice(arena, api.SettingsResponse{
                .path = path,
                .exists = true,
                .given = gateway.options.config_given,
                .raw = raw,
                .config = null,
                .parse_error = try formatProblem(arena, problem, err),
                .pg_enabled = gateway.options.pg_enabled,
            });
        },
    }
}

/// Formats a structured `Config` into clean TOML, omitting unset fields and
/// default-valued optional sections so `config.toml` stays concise.
pub fn formatToml(allocator: std.mem.Allocator, config: Config) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    const w = &out.writer;
    var wrote_any = false;

    const top_strings = .{
        .{ "runtime_dir", config.runtime_dir },
        .{ "state_dir", config.state_dir },
        .{ "recipe_dir", config.recipe_dir },
        .{ "adapter_dir", config.adapter_dir },
        .{ "visa_lib", config.visa_lib },
    };
    inline for (top_strings) |entry| {
        if (entry[1]) |val| {
            try writeKvString(w, entry[0], val);
            wrote_any = true;
        }
    }

    if (config.operord.idle_timeout) |timeout| {
        if (wrote_any) try w.writeByte('\n');
        try w.writeAll("[operord]\n");
        try w.print("idle_timeout = {d}\n", .{timeout});
        wrote_any = true;
    }

    const has_web = config.web.port != null or config.web.trusted_user_header != null or config.web.users.len > 0;
    if (has_web) {
        if (wrote_any) try w.writeByte('\n');
        if (config.web.port != null or config.web.trusted_user_header != null) {
            try w.writeAll("[web]\n");
            if (config.web.port) |port| try w.print("port = {d}\n", .{port});
            if (config.web.trusted_user_header) |hdr| try writeKvString(w, "trusted_user_header", hdr);
        }
        for (config.web.users, 0..) |user, i| {
            if (i > 0 or config.web.port != null or config.web.trusted_user_header != null) try w.writeByte('\n');
            try w.writeAll("[[web.users]]\n");
            try writeKvString(w, "user", user.user);
            try writeKvString(w, "token", user.token);
            try writeKvString(w, "role", @tagName(user.role));
        }
        wrote_any = true;
    }

    const default_api: Config.Api = .{};
    if (!std.mem.eql(u8, config.api.host, default_api.host)) {
        if (wrote_any) try w.writeByte('\n');
        try w.writeAll("[api]\n");
        try writeKvString(w, "host", config.api.host);
        wrote_any = true;
    }

    if (config.database) |db| {
        const default_db: Config.Database = .{ .url = "" };
        if (wrote_any) try w.writeByte('\n');
        try w.writeAll("[database]\n");
        try writeKvString(w, "url", db.url);
        if (db.pool_size != default_db.pool_size) try w.print("pool_size = {d}\n", .{db.pool_size});
        if (!std.mem.eql(u8, db.meta_schema, default_db.meta_schema)) try writeKvString(w, "meta_schema", db.meta_schema);
        if (!std.mem.eql(u8, db.data_schema, default_db.data_schema)) try writeKvString(w, "data_schema", db.data_schema);
    }

    return out.toOwnedSlice();
}

fn writeKvString(w: *std.Io.Writer, key: []const u8, value: []const u8) !void {
    try w.print("{s} = \"", .{key});
    for (value) |c| {
        switch (c) {
            '\\' => try w.writeAll("\\\\"),
            '"' => try w.writeAll("\\\""),
            '\x08' => try w.writeAll("\\b"),
            '\t' => try w.writeAll("\\t"),
            '\n' => try w.writeAll("\\n"),
            '\x0c' => try w.writeAll("\\f"),
            '\r' => try w.writeAll("\\r"),
            else => if (c < 0x20 or c == 0x7f)
                try w.print("\\u{X:0>4}", .{c})
            else
                try w.writeByte(c),
        }
    }
    try w.writeAll("\"\n");
}

fn writeAtomic(io: std.Io, path: []const u8, data: []const u8) !void {
    const dir_path = std.fs.path.dirname(path) orelse return error.IsDir;
    const name = std.fs.path.basename(path);
    try std.Io.Dir.cwd().createDirPath(io, dir_path);
    var dir = try std.Io.Dir.openDirAbsolute(io, dir_path, .{});
    defer dir.close(io);

    const default_perms: std.Io.File.Permissions = if (builtin.os.tag == .windows) .default_file else .fromMode(0o600);
    const permissions = if (dir.statFile(io, name, .{})) |stat| stat.permissions else |_| default_perms;
    var atomic = try dir.createFileAtomic(io, name, .{ .permissions = permissions, .replace = true });
    defer atomic.deinit(io);
    var writer = atomic.file.writer(io, &.{});
    writer.interface.writeAll(data) catch return writer.err.?;
    try atomic.replace(io);
}

fn formatProblem(arena: std.mem.Allocator, problem: Config.Problem, err: anyerror) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    try Config.writeProblem(&out.writer, problem, err);
    return out.toOwnedSlice();
}

fn respondJson(request: *std.http.Server.Request, json: []const u8) !bool {
    try request.respond(json, .{
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ json_type, no_store, no_sniff },
    });
    return request.head.keep_alive;
}

fn respondText(arena: std.mem.Allocator, request: *std.http.Server.Request, status: std.http.Status, text: []const u8) !bool {
    const body = try std.fmt.allocPrint(arena, "{s}\n", .{text});
    try request.respond(body, .{
        .status = status,
        .keep_alive = false,
        .extra_headers = &.{ text_type, no_store, no_sniff },
    });
    return false;
}

test "formatToml round-trips through Config.parse and escapes paths cleanly" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const input: Config = .{
        .runtime_dir = "/tmp/operor",
        .visa_lib = "C:\\Windows\\System32\\visa64.dll",
        .operord = .{ .idle_timeout = 300 },
        .web = .{
            .port = 7070,
            .trusted_user_header = "X-Auth-User",
            .users = &.{
                .{ .user = "alice", .token = "alice-long-random-token-1234", .role = .admin },
            },
        },
        .api = .{ .host = "0.0.0.0" },
        .database = .{
            .url = "postgresql://operor:s\"ecret@db.lab:5432/meas",
            .pool_size = 8,
            .meta_schema = "lab_meta",
            .data_schema = "lab_runs",
        },
    };
    const formatted = try formatToml(arena, input);
    var problem: Config.Problem = .{ .path = "config.toml" };
    const parsed = try Config.parse(arena, formatted, &problem);

    try std.testing.expectEqualStrings("/tmp/operor", parsed.runtime_dir.?);
    try std.testing.expectEqualStrings("C:\\Windows\\System32\\visa64.dll", parsed.visa_lib.?);
    try std.testing.expectEqual(@as(?u32, 300), parsed.operord.idle_timeout);
    try std.testing.expectEqual(@as(?u16, 7070), parsed.web.port);
    try std.testing.expectEqualStrings("X-Auth-User", parsed.web.trusted_user_header.?);
    try std.testing.expectEqual(@as(usize, 1), parsed.web.users.len);
    try std.testing.expectEqualStrings("alice", parsed.web.users[0].user);
    try std.testing.expectEqual(Config.Role.admin, parsed.web.users[0].role);
    try std.testing.expectEqualStrings("0.0.0.0", parsed.api.host);
    try std.testing.expectEqualStrings("postgresql://operor:s\"ecret@db.lab:5432/meas", parsed.database.?.url);
    try std.testing.expectEqual(@as(u16, 8), parsed.database.?.pool_size);
    try std.testing.expectEqualStrings("lab_meta", parsed.database.?.meta_schema);
    try std.testing.expectEqualStrings("lab_runs", parsed.database.?.data_schema);

    // Default config formats to an empty file and parses back to defaults.
    const empty_toml = try formatToml(arena, .{});
    try std.testing.expectEqualStrings("", empty_toml);
    const default_parsed = try Config.parse(arena, empty_toml, &problem);
    try std.testing.expectEqualStrings("127.0.0.1", default_parsed.api.host);
    try std.testing.expect(default_parsed.database == null);
}
