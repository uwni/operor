//! `GET /api/run-archive?run=<id>`: bundles all artifacts of an ended run
//! (metadata `run.json`, raw `events.jsonl`, plain-text `log.txt`, compiled
//! recipe/adapter snapshots, and CSV/database measurement output) into a
//! single downloadable `<id>.zip`.
const std = @import("std");
const protocol = @import("protocol");
const serde = @import("serde");
const TextRenderer = @import("../../executor/TextRenderer.zig");
const sinks = @import("../../executor/pipeline/sinks.zig");
const api = @import("../api.zig");
const Gateway = @import("../Gateway.zig");
const ZipWriter = @import("../ZipWriter.zig");
const auth = @import("auth.zig");
const http = @import("http.zig");

const proto_api = protocol.api;

/// Maximum measurement CSV payload bundled into one ZIP download (64 MiB).
const max_artifact_bytes: usize = 64 * 1024 * 1024;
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

    const got = switch (try client.call(arena, .@"run.get", .{ .run = run_id })) {
        .result => |r| r,
        .failure => |f| {
            const status: std.http.Status = if (f.code == .run_not_found) .not_found else .bad_gateway;
            return http.respondText(request, status, f.message);
        },
    };
    if (!got.run.status.isFinal()) {
        return http.respondText(request, .conflict, "the run has not finished yet");
    }

    const zip_bytes = try buildZip(gateway.gpa, gateway.io, arena, &client, run_id, got);
    defer gateway.gpa.free(zip_bytes);

    const disposition = try arena.print("attachment; filename=\"{s}.zip\"", .{run_id});
    try request.respond(zip_bytes, .{
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{
            zip_type,
            .{ .name = "content-disposition", .value = disposition },
            http.no_store,
            http.no_sniff,
        },
    });
    return request.head.keep_alive;
}

fn buildZip(
    gpa: std.mem.Allocator,
    io: std.Io,
    arena: std.mem.Allocator,
    client: *protocol.Client,
    run_id: []const u8,
    got: proto_api.run_get.Result,
) ![]u8 {
    var zw: ZipWriter = try .init(gpa);
    defer zw.deinit();

    // 1. Metadata (`run.json`).
    {
        var json_buf: std.Io.Writer.Allocating = .init(arena);
        try serde.json.toWriter(&json_buf.writer, got);
        try json_buf.writer.writeByte('\n');
        try zw.addFile(try entryName(arena, run_id, "run.json"), json_buf.written());
    }

    // 2. Event log (`events.jsonl` + plain-text `log.txt`).
    try addEventLogs(arena, client, run_id, &zw);

    // 3. Compiled snapshots (`recipe/...`, `adapters/...`).
    for (got.files) |file_name| {
        const reply = try client.call(arena, .@"run.file", .{ .run = run_id, .name = file_name });
        switch (reply) {
            .result => |res| {
                const bytes = try res.data.decode(arena);
                try zw.addFile(try entryName(arena, run_id, file_name), bytes);
            },
            .failure => {},
        }
    }

    // 4. Persisted measurement data (local CSV file, or exported CSV from database).
    var included_data = false;
    if (got.data_file) |data_path| {
        if (std.Io.Dir.cwd().readFileAlloc(io, data_path, arena, .limited(max_artifact_bytes))) |csv_bytes| {
            const rel = try arena.print("data/{s}", .{std.Io.Dir.path.basename(data_path)});
            try zw.addFile(try entryName(arena, run_id, rel), csv_bytes);
            included_data = true;
        } else |_| {}
    }
    if (!included_data) {
        if (got.database_table) |table| {
            if (try exportDatabaseCsv(arena, client, run_id)) |csv_bytes| {
                const rel = try arena.print("data/{s}.csv", .{sanitizeTableName(arena, table)});
                try zw.addFile(try entryName(arena, run_id, rel), csv_bytes);
            }
        }
    }

    return zw.finish();
}

fn addEventLogs(
    arena: std.mem.Allocator,
    client: *protocol.Client,
    run_id: []const u8,
    zw: *ZipWriter,
) !void {
    const expected_seq = switch (try client.call(arena, .@"run.subscribe", .{
        .run = run_id,
        .from_seq = 1,
        .frames = false,
    })) {
        .result => |res| res.seq,
        .failure => return,
    };
    defer _ = client.call(arena, .@"run.unsubscribe", .{ .run = run_id }) catch {};

    var jsonl: std.Io.Writer.Allocating = .init(arena);
    var plain_log: std.Io.Writer.Allocating = .init(arena);

    var received: u64 = 0;
    while (received < expected_seq) {
        const note = (try client.next(arena)) orelse break;
        switch (note) {
            .@"run.event" => |ev_params| {
                if (!std.mem.eql(u8, ev_params.run, run_id)) continue;
                const seq = ev_params.seq orelse continue;
                try protocol.rpc.write(&jsonl.writer, ev_params);
                try TextRenderer.writePlain(arena, &plain_log.writer, ev_params.event);
                received = @max(received, seq);
            },
            else => {},
        }
    }

    try zw.addFile(try entryName(arena, run_id, "events.jsonl"), jsonl.written());
    try zw.addFile(try entryName(arena, run_id, "log.txt"), plain_log.written());
}

fn exportDatabaseCsv(
    arena: std.mem.Allocator,
    client: *protocol.Client,
    run_id: []const u8,
) !?[]const u8 {
    var csv: std.Io.Writer.Allocating = .init(arena);
    var offset: u64 = 0;
    var wrote_header = false;

    while (csv.written().len < max_artifact_bytes) {
        const page = switch (try client.call(arena, .@"run.data", .{
            .run = run_id,
            .source = .database,
            .offset = offset,
            .limit = proto_api.run_data.max_limit,
            .stride = 1,
        })) {
            .result => |res| res,
            .failure => return if (wrote_header) csv.written() else null,
        };
        if (!wrote_header) {
            try writeCsvRow(&csv.writer, page.columns);
            wrote_header = true;
        }
        for (page.rows) |row| {
            try writeCsvOptionalRow(&csv.writer, row);
            if (csv.written().len >= max_artifact_bytes) break;
        }
        offset += page.rows.len;
        if (page.rows.len == 0 or offset >= page.total_rows) break;
    }
    return if (wrote_header) csv.written() else null;
}

fn writeCsvRow(w: *std.Io.Writer, cells: []const []const u8) !void {
    for (cells, 0..) |cell, i| {
        if (i > 0) try w.writeByte(',');
        try sinks.writeCsvField(w, cell);
    }
    try w.writeByte('\n');
}

fn writeCsvOptionalRow(w: *std.Io.Writer, cells: []const ?[]const u8) !void {
    for (cells, 0..) |cell, i| {
        if (i > 0) try w.writeByte(',');
        if (cell) |text| try sinks.writeCsvField(w, text);
    }
    try w.writeByte('\n');
}

fn sanitizeTableName(arena: std.mem.Allocator, table: []const u8) []const u8 {
    const out = arena.dupe(u8, table) catch return "database";
    for (out) |*c| {
        if (!std.ascii.isAlphanumeric(c.*) and c.* != '_' and c.* != '-') c.* = '_';
    }
    return out;
}

fn entryName(arena: std.mem.Allocator, run_id: []const u8, rel: []const u8) ![]u8 {
    return arena.print("{s}/{s}", .{ run_id, rel });
}

fn isSafeRunId(id: []const u8) bool {
    if (id.len == 0 or id.len > 128 or id[0] == '.') return false;
    for (id) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return false;
    }
    return true;
}
