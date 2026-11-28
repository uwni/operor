//! Tests for the PostgreSQL `RunStore` backend.
//!
//! Offline tests run without a PostgreSQL server. Live end-to-end integration
//! tests run when `OPEROR_TEST_DATABASE_URL` is set in the environment and
//! create/drop isolated schemas so no tables are left behind.
const std = @import("std");
const operor = @import("operor");
const root = @import("root.zig");
const Store = @import("Store.zig");

const gpa = std.testing.allocator;
const io = std.testing.io;

fn testDatabaseUrl() ?[]const u8 {
    const raw = std.c.getenv("OPEROR_TEST_DATABASE_URL") orelse return null;
    const slice = std.mem.span(raw);
    return if (slice.len > 0) slice else null;
}

test "postgres store initializes lazily without connecting and sanitizes its name" {
    const store = try root.open(gpa, io, .{
        .url = "postgresql://operor:topsecret@127.0.0.1:1/lab",
        .pool_size = 2,
        .meta_schema = "operor",
        .data_schema = "runs",
    });
    defer store.deinit();
    try std.testing.expectEqualStrings("postgresql://127.0.0.1:1/lab", store.name());
}

test "live PostgreSQL dual-schema storage round-trip" {
    const url = testDatabaseUrl() orelse return error.SkipZigTest;

    var rand_bytes: [4]u8 = undefined;
    io.random(&rand_bytes);
    const suffix = std.fmt.bytesToHex(rand_bytes, .lower);
    const meta_schema = try gpa.print("operor_test_meta_{s}", .{&suffix});
    defer gpa.free(meta_schema);
    const data_schema = try gpa.print("operor_test_runs_{s}", .{&suffix});
    defer gpa.free(data_schema);

    const pg_store = try Store.create(gpa, io, .{
        .url = url,
        .pool_size = 2,
        .meta_schema = meta_schema,
        .data_schema = data_schema,
    });
    const run_store = pg_store.asRunStore();
    defer {
        var cleanup_arena: std.heap.ArenaAllocator = .init(gpa);
        defer cleanup_arena.deinit();
        var failure: root.Database.Failure = .{};
        if (pg_store.db.acquire(cleanup_arena.allocator(), &failure)) |conn| {
            defer pg_store.db.release(conn);
            var sql: std.Io.Writer.Allocating = .init(cleanup_arena.allocator());
            sql.writer.print("drop schema if exists \"{s}\" cascade", .{data_schema}) catch {};
            _ = conn.exec(sql.written(), .{}) catch {};
            sql.clearRetainingCapacity();
            sql.writer.print("drop schema if exists \"{s}\" cascade", .{meta_schema}) catch {};
            _ = conn.exec(sql.written(), .{}) catch {};
        } else |_| {}
        run_store.deinit();
    }

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "adapters");
    try tmp.dir.createDirPath(io, "recipes");
    try tmp.dir.writeFile(io, .{
        .sub_path = "adapters/psu.yaml",
        .data = "metadata: {}\ncommands:\n  noop:\n    write: \"*IDN?\"\n",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "recipes/sweep.yaml",
        .data =
        \\instruments: {}
        \\vars:
        \\  x: 0
        \\  y: 0.0
        \\  ok: false
        \\  label: "hi"
        \\  arr: [0.5, 2]
        \\  idx: 0
        \\pipeline:
        \\  record: [x, y, ok, label, arr, idx]
        \\  database:
        \\    prefix: phase_power
        \\tasks:
        \\  - name: count
        \\    while: "$ITER < 3"
        \\    steps:
        \\      - compute: "$ITER * 2"
        \\        assign: x
        \\      - compute: "$ITER * 0.25"
        \\        assign: y
        \\      - compute: "$ITER >= 1"
        \\        assign: ok
        \\      - compute: "$ITER"
        \\        assign: idx
        ,
    });

    const adapter_dir = try tmp.dir.realPathFileAlloc(io, "adapters", gpa);
    defer gpa.free(adapter_dir);
    const recipe_path = try tmp.dir.realPathFileAlloc(io, "recipes/sweep.yaml", gpa);
    defer gpa.free(recipe_path);

    var env: operor.Env = try .init(gpa, io, .{
        .visa = .{ .library = null },
        .store = run_store,
    });
    // Prevent Env.deinit from double-freeing since outer defer cleans schemas first.
    defer {
        env.store = null;
        env.deinit();
    }

    for ([_][]const u8{ "20261127_032055_001_aaaa", "20261127_032055_002_bbbb" }) |run_id| {
        const run = try operor.Run.init(gpa, &env, .{
            .adapter_dir = adapter_dir,
            .recipe_path = recipe_path,
            .id = run_id,
            .dry_run = false,
            .user = "alice",
            .note = "live pg check",
        }, .discard);
        defer run.deinit();
        try run.start();
        try run.wait();
        try std.testing.expectEqual(operor.Run.Status.finished, run.status());
    }

    // Verify metadata deduplication and per-run unquoted data tables.
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var failure: root.Database.Failure = .{};
    const conn = try pg_store.db.acquire(arena, &failure);
    defer pg_store.db.release(conn);

    // 1. Recipe snapshot deduplicated across both runs.
    const recipe_count = blk: {
        const q = try arena.print("select count(*) from \"{s}\".recipes", .{meta_schema});
        var res = try conn.query(q, .{});
        defer res.deinit();
        const n = try (try res.next()).?.get(i64, 0);
        try res.drain();
        break :blk n;
    };
    try std.testing.expectEqual(@as(i64, 1), recipe_count);

    // 2. Both runs recorded as finished with owner and note.
    const finished_runs = blk: {
        const q = try arena.print(
            "select count(*) from \"{s}\".runs where status = 'finished' and owner = 'alice' and note = 'live pg check' and finished_at is not null",
            .{meta_schema},
        );
        var res = try conn.query(q, .{});
        defer res.deinit();
        const n = try (try res.next()).?.get(i64, 0);
        try res.drain();
        break :blk n;
    };
    try std.testing.expectEqual(@as(i64, 2), finished_runs);

    // 3. Dedicated unquoted table holds 3 typed rows with no run_id column.
    const q = try arena.print(
        "select seq, x, y, ok, label, idx, recorded_at from {s}.phase_power_20261127_032055_001_aaaa order by seq",
        .{data_schema},
    );
    var res = try conn.query(q, .{});
    defer res.deinit();
    var seq: i64 = 1;
    while (try res.next()) |row| : (seq += 1) {
        try std.testing.expectEqual(seq, try row.get(i64, 0));
        try std.testing.expectEqual((seq - 1) * 2, try row.get(i64, 1));
        try std.testing.expectApproxEqAbs(@as(f64, @floatFromInt(seq - 1)) * 0.25, try row.get(f64, 2), 1e-9);
        try std.testing.expectEqual(seq >= 2, try row.get(bool, 3));
        try std.testing.expectEqualStrings("hi", try row.get([]const u8, 4));
        try std.testing.expectEqual(seq - 1, try row.get(i64, 5));
        try std.testing.expect(try row.get(i64, 6) > 1_700_000_000_000_000);
    }
    try std.testing.expectEqual(@as(i64, 4), seq);

    // 4. RunStore.readRows reads back columns and strided rows as text.
    var read_problem: operor.RunStore.ReadProblem = .{};
    const page = try run_store.readRows(arena, &.{
        .table_name = try arena.print("{s}.phase_power_20261127_032055_001_aaaa", .{data_schema}),
        .offset = 0,
        .limit = 10,
        .stride = 2,
    }, &read_problem);
    try std.testing.expectEqual(@as(u64, 3), page.total_rows);
    try std.testing.expectEqual(@as(usize, 8), page.columns.len);
    try std.testing.expectEqualStrings("seq", page.columns[0]);
    try std.testing.expectEqualStrings("x", page.columns[2]);
    try std.testing.expectEqual(@as(usize, 2), page.rows.len);
    try std.testing.expectEqualStrings("1", page.rows[0][0].?);
    try std.testing.expectEqualStrings("3", page.rows[1][0].?);
    try std.testing.expectEqualStrings("4", page.rows[1][2].?);

    // 5. Archived run events were written asynchronously to <meta_schema>.run_events.
    const event_count = blk: {
        const eq = try arena.print(
            "select count(*) from \"{s}\".run_events where run_id = '20261127_032055_001_aaaa' and kind in ('plan', 'task', 'summary', 'state') and jsonb_typeof(payload) = 'object'",
            .{meta_schema},
        );
        var eres = try conn.query(eq, .{});
        defer eres.deinit();
        const n = try (try eres.next()).?.get(i64, 0);
        try eres.drain();
        break :blk n;
    };
    try std.testing.expect(event_count >= 4);
}
