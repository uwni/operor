const std = @import("std");
const protocol = @import("protocol");
const api = @import("../api.zig");
const Gateway = @import("../Gateway.zig");
const auth = @import("auth.zig");
const http = @import("http.zig");

const proto_api = protocol.api;

const zip_type: std.http.Header = .{ .name = "content-type", .value = "application/zip" };

pub fn handle(
    gateway: *Gateway,
    request: *std.http.Server.Request,
    identity: auth.Identity,
    query: []const u8,
    arena: std.mem.Allocator,
) !bool {
    if (!http.isRead(request.head.method)) {
        return http.respondMethodNotAllowed(request, "GET, HEAD");
    }

    const raw_run = auth.queryParam(query, api.params.run) orelse
        return http.respondText(request, .bad_request, api.params.run ++ " is required");
    const run_buf = try arena.dupe(u8, raw_run);
    const run_id = std.Uri.percentDecodeInPlace(run_buf);
    if (!isSafeRunId(run_id)) {
        return http.respondText(request, .bad_request, "invalid run ID");
    }

    const stream = gateway.options.operord.connectFn(gateway.options.operord.context) catch |err| {
        const msg = try arena.print("could not reach {s}: {t}", .{ gateway.options.daemon_exe_name, err });
        return http.respondText(request, .bad_gateway, msg);
    };
    var client: protocol.Client = try .init(gateway.io, gateway.gpa, stream);
    defer client.deinit();

    const client_name = try api.webClientName(arena, gateway.options.exe_name, gateway.options.version);
    switch (try client.call(arena, .hello, .{
        .protocol = proto_api.version,
        .client = client_name,
        .user = identity.user,
        .role = identity.role,
    })) {
        .result => {},
        .failure => |f| return http.respondText(request, .bad_gateway, f.message),
    }

    // The daemon owns packaging. A queued request does not allocate a
    // second copy of the archive or hold a mutable run record.
    var scratch = std.heap.ArenaAllocator.init(gateway.gpa);
    defer scratch.deinit();
    const path = while (true) {
        _ = scratch.reset(.retain_capacity);
        const got = switch (try client.call(scratch.allocator(), .@"run.get", .{ .run = run_id })) {
            .result => |r| r,
            .failure => |f| return http.respondText(request, if (f.code == .run_not_found) .not_found else .bad_gateway, f.message),
        };
        if (!got.run.status.isFinal()) return http.respondText(request, .conflict, "the run has not finished yet");
        if (got.archive_error) return http.respondText(request, .internal_server_error, "archive generation failed");
        if (got.archive_file) |path| break path;
        try gateway.io.sleep(.fromMilliseconds(250), .awake);
    };
    const file = try std.Io.Dir.cwd().openFile(gateway.io, path, .{});
    defer file.close(gateway.io);
    const disposition = try arena.print("attachment; filename=\"{s}.zip\"", .{run_id});
    var buf: [16384]u8 = undefined;
    const size = try file.length(gateway.io);
    var body = try request.respondStreaming(&buf, .{ .content_length = size, .respond_options = .{
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ zip_type, .{ .name = "content-disposition", .value = disposition }, http.no_store, http.no_sniff },
    } });
    if (request.head.method != .HEAD) {
        var chunk: [65536]u8 = undefined;
        var offset: u64 = 0;
        while (offset < size) {
            const n = try file.readPositionalAll(gateway.io, chunk[0..@min(size - offset, chunk.len)], offset);
            if (n == 0) return error.TruncatedArchive;
            try body.writer.writeAll(chunk[0..n]);
            offset += n;
            if (offset < size) try gateway.io.sleep(.fromMilliseconds(2), .awake);
        }
    }
    try body.end();
    return request.head.keep_alive;
}

fn isSafeRunId(id: []const u8) bool {
    if (id.len == 0 or id.len > 128 or id[0] == '.') return false;
    for (id) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return false;
    }
    return true;
}
