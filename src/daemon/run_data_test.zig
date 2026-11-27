//! End-to-end daemon tests for `run.data` over CSV files and `RunStore`.
const std = @import("std");
const protocol = @import("protocol");
const visa = @import("../visa/root.zig");
const MockStore = @import("../store/store_test.zig").MockStore;
const TestServer = @import("TestServer.zig");

const collectEvents = TestServer.collectEvents;
const Code = protocol.rpc.Code;

test "run.data reads persisted CSV rows with pagination, stride, and error handling" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &visa.fake.vtable };
    try t.workspace.makePath("adapters");
    try t.workspace.writeFile("recipes/csv_sweep.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [idx, v]
        \\  file_path: "out-{run}.csv"
        \\vars:
        \\  idx: 0
        \\  v: 0.0
        \\tasks:
        \\  - name: sweep
        \\    while: "$ITER < 6"
        \\    steps:
        \\      - compute: "$ITER"
        \\        assign: idx
        \\      - compute: "$ITER * 0.5"
        \\        assign: v
    );
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();

    const run_id = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/csv_sweep.yaml"),
        .dry_run = false,
    })).result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    _ = try collectEvents(&client, arena);

    // 1. Default auto source reads CSV.
    const page1 = (try client.call(arena, .@"run.data", .{
        .run = run_id,
        .offset = 0,
        .limit = 2,
    })).result;
    try std.testing.expectEqual(protocol.api.ActualDataSource.csv, page1.source);
    try std.testing.expectEqual(@as(u64, 6), page1.total_rows);
    try std.testing.expectEqual(@as(usize, 1), page1.available_sources.len);
    try std.testing.expectEqual(protocol.api.ActualDataSource.csv, page1.available_sources[0]);
    try std.testing.expectEqual(@as(usize, 2), page1.columns.len);
    try std.testing.expectEqualStrings("idx", page1.columns[0]);
    try std.testing.expectEqualStrings("v", page1.columns[1]);
    try std.testing.expectEqual(@as(usize, 2), page1.rows.len);
    try std.testing.expectEqualStrings("0", page1.rows[0][0].?);
    try std.testing.expectEqualStrings("0.5", page1.rows[1][1].?);

    // 2. Stride sampling from offset 1 with stride 2 -> indices 1, 3, 5.
    const strided = (try client.call(arena, .@"run.data", .{
        .run = run_id,
        .source = .csv,
        .offset = 1,
        .limit = 10,
        .stride = 2,
    })).result;
    try std.testing.expectEqual(@as(u64, 6), strided.total_rows);
    try std.testing.expectEqual(@as(usize, 3), strided.rows.len);
    try std.testing.expectEqualStrings("1", strided.rows[0][0].?);
    try std.testing.expectEqualStrings("3", strided.rows[1][0].?);
    try std.testing.expectEqualStrings("5", strided.rows[2][0].?);

    // 3. Invalid params and missing sources.
    try std.testing.expectEqual(Code.invalid_params, (try client.call(arena, .@"run.data", .{ .run = run_id, .limit = 0 })).failure.code);
    try std.testing.expectEqual(Code.invalid_params, (try client.call(arena, .@"run.data", .{ .run = run_id, .stride = 0 })).failure.code);
    try std.testing.expectEqual(Code.invalid_params, (try client.call(arena, .@"run.data", .{ .run = run_id, .source = .database })).failure.code);
    try std.testing.expectEqual(Code.run_not_found, (try client.call(arena, .@"run.data", .{ .run = "missing" })).failure.code);

    // 4. Dry run has no persisted data.
    const dry_id = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/csv_sweep.yaml"),
        .dry_run = true,
    })).result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = dry_id })).result;
    _ = try collectEvents(&client, arena);
    try std.testing.expectEqual(Code.invalid_params, (try client.call(arena, .@"run.data", .{ .run = dry_id })).failure.code);

    // 5. Missing CSV file on disk reports a clear internal_error.
    try std.Io.Dir.cwd().deleteFile(std.testing.io, page1.location);
    const missing = (try client.call(arena, .@"run.data", .{ .run = run_id })).failure;
    try std.testing.expectEqual(Code.internal_error, missing.code);
    try std.testing.expect(std.mem.indexOf(u8, missing.message, "FileNotFound") != null);
}

test "run.data supports dual database+CSV runs and falls back to CSV when store is unconfigured" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var mock: MockStore = .{ .allocator = std.testing.allocator };
    defer mock.cleanup();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &visa.fake.vtable };
    t.store = mock.asRunStore();

    try t.workspace.makePath("adapters");
    try t.workspace.writeFile("recipes/dual.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [x]
        \\  file_path: "dual-{run}.csv"
        \\  database:
        \\    prefix: dual
        \\vars:
        \\  x: 0
        \\tasks:
        \\  - name: step
        \\    while: "$ITER < 4"
        \\    steps:
        \\      - compute: "$ITER * 10"
        \\        assign: x
    );

    try t.start(null);
    const run_id = run_blk: {
        var client = try t.connect();
        defer client.deinit();
        const id = (try client.call(arena, .@"run.start", .{
            .adapter_dir = try t.path(arena, "adapters"),
            .recipe = try t.path(arena, "recipes/dual.yaml"),
            .dry_run = false,
        })).result.run;
        _ = (try client.call(arena, .@"run.subscribe", .{ .run = id })).result;
        _ = try collectEvents(&client, arena);

        // `auto` prefers database when configured and reports both sources.
        const from_db = (try client.call(arena, .@"run.data", .{ .run = id })).result;
        try std.testing.expectEqual(protocol.api.ActualDataSource.database, from_db.source);
        try std.testing.expectEqual(@as(usize, 2), from_db.available_sources.len);
        try std.testing.expectEqual(@as(u64, 4), from_db.total_rows);
        try std.testing.expectEqualStrings("seq", from_db.columns[0]);
        try std.testing.expectEqualStrings("x", from_db.columns[1]);
        try std.testing.expectEqualStrings("30", from_db.rows[3][1].?);

        // Explicit CSV reads the CSV file on the same dual-sink run.
        const from_csv = (try client.call(arena, .@"run.data", .{
            .run = id,
            .source = .csv,
            .offset = 1,
            .limit = 2,
        })).result;
        try std.testing.expectEqual(protocol.api.ActualDataSource.csv, from_csv.source);
        try std.testing.expectEqual(@as(u64, 4), from_csv.total_rows);
        try std.testing.expectEqual(@as(usize, 2), from_csv.rows.len);
        try std.testing.expectEqualStrings("10", from_csv.rows[0][0].?);
        try std.testing.expectEqualStrings("20", from_csv.rows[1][0].?);
        break :run_blk id;
    };
    try t.stop();

    // Restart operord WITHOUT database store: `auto` falls back to CSV, while
    // explicit `database` fails with a clear message.
    t.store = null;
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var client = try t.connect();
    defer client.deinit();

    const fallback = (try client.call(arena, .@"run.data", .{ .run = run_id })).result;
    try std.testing.expectEqual(protocol.api.ActualDataSource.csv, fallback.source);
    try std.testing.expectEqual(@as(usize, 2), fallback.available_sources.len);
    try std.testing.expectEqual(@as(u64, 4), fallback.total_rows);

    const db_err = (try client.call(arena, .@"run.data", .{ .run = run_id, .source = .database })).failure;
    try std.testing.expectEqual(Code.internal_error, db_err.code);
    try std.testing.expect(std.mem.indexOf(u8, db_err.message, "not configured") != null);
}
