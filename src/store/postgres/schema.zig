//! Pure SQL builders and SHA-256 content-addressing helpers for the
//! dual-schema PostgreSQL storage layout:
//! - `<meta_schema>`: `recipes`, `adapters`, `runs`, `run_adapters`, `run_events`
//! - `<data_schema>`: one unquoted-accessible table per run
//!   (`seq bigint primary key, recorded_at timestamptz not null, <vars...>`)
const std = @import("std");
const operor = @import("operor");

const recipe_db = operor.recipe.database;
pub const ColumnType = operor.recipe.ColumnType;
pub const fixed_columns = recipe_db.fixed_columns;
pub const formatTableName = recipe_db.formatTableName;
pub const sqlType = recipe_db.sqlType;

/// Maximum rows inserted per multi-row `INSERT` statement. PostgreSQL permits
/// at most 65,535 bind parameters per statement.
pub const max_batch_rows: usize = 256;
/// Maximum `run_events` rows inserted per multi-row `INSERT` statement.
pub const event_batch_rows: usize = 64;

/// Lowercase 64-character SHA-256 hex digest of `bytes`.
pub fn sha256Hex(bytes: []const u8) [64]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// Maximum rows one multi-row `INSERT` statement can carry for `column_count`
/// user columns alongside `fixed_columns` (`seq`, `recorded_at`).
pub fn batchRows(column_count: usize) usize {
    const per_row = fixed_columns.len + column_count;
    return @max(@as(usize, 1), @min(max_batch_rows, std.math.maxInt(u16) / per_row));
}

/// Writes `ident` as a double-quoted PostgreSQL identifier.
pub fn writeIdentifier(w: *std.Io.Writer, ident: []const u8) std.Io.Writer.Error!void {
    try w.writeByte('"');
    for (ident) |c| {
        if (c == '"') try w.writeByte('"');
        try w.writeByte(c);
    }
    try w.writeByte('"');
}

/// Writes `"schema"."table"`. Because generated data table names are lowercase
/// `[a-z_][a-z0-9_]*`, querying them unquoted in SQL (`SELECT * FROM runs.r_...`)
/// resolves to the exact same identifier.
pub fn writeTableRef(w: *std.Io.Writer, schema_name: []const u8, table_name: []const u8) std.Io.Writer.Error!void {
    try writeIdentifier(w, schema_name);
    try w.writeByte('.');
    try writeIdentifier(w, table_name);
}

/// Writes a single-quoted SQL string literal, doubling embedded single quotes
/// and stripping NUL bytes.
pub fn writeStringLiteral(w: *std.Io.Writer, text: []const u8) std.Io.Writer.Error!void {
    try w.writeByte('\'');
    for (text) |c| {
        if (c == 0) continue;
        if (c == '\'') try w.writeByte('\'');
        try w.writeByte(c);
    }
    try w.writeByte('\'');
}

pub fn writeCreateSchema(w: *std.Io.Writer, schema_name: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("create schema if not exists ");
    try writeIdentifier(w, schema_name);
}

pub fn writeCreateRecipesTable(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("create table if not exists ");
    try writeTableRef(w, meta_schema, "recipes");
    try w.writeAll(
        " (sha256 text primary key, name text not null, source text not null, created_at timestamp with time zone not null default now())",
    );
}

pub fn writeCreateAdaptersTable(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("create table if not exists ");
    try writeTableRef(w, meta_schema, "adapters");
    try w.writeAll(
        " (sha256 text primary key, name text not null, source text not null, created_at timestamp with time zone not null default now())",
    );
}

pub fn writeCreateRunsTable(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("create table if not exists ");
    try writeTableRef(w, meta_schema, "runs");
    try w.writeAll(" (run_id text primary key, recipe_sha256 text not null references ");
    try writeTableRef(w, meta_schema, "recipes");
    try w.writeAll(
        "(sha256), recipe_name text not null, recipe_path text not null, data_schema text not null, data_table text not null, " ++
            "owner text, note text, status text not null, err text, dry_run boolean not null default false, " ++
            "started_at timestamp with time zone not null, finished_at timestamp with time zone, unique (data_schema, data_table))",
    );
}

pub fn writeCreateRunAdaptersTable(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("create table if not exists ");
    try writeTableRef(w, meta_schema, "run_adapters");
    try w.writeAll(" (run_id text not null references ");
    try writeTableRef(w, meta_schema, "runs");
    try w.writeAll("(run_id) on delete cascade, adapter_name text not null, adapter_sha256 text not null references ");
    try writeTableRef(w, meta_schema, "adapters");
    try w.writeAll("(sha256), primary key (run_id, adapter_name))");
}

pub fn writeCreateRunEventsTable(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("create table if not exists ");
    try writeTableRef(w, meta_schema, "run_events");
    try w.writeAll(" (run_id text not null references ");
    try writeTableRef(w, meta_schema, "runs");
    try w.writeAll(
        "(run_id) on delete cascade, seq bigint not null, created_at timestamp with time zone not null, " ++
            "level text not null, kind text not null, message text not null, payload jsonb not null, primary key (run_id, seq))",
    );
}

pub fn writeUpsertRecipe(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("insert into ");
    try writeTableRef(w, meta_schema, "recipes");
    try w.writeAll(" (sha256, name, source) values ($1, $2, $3) on conflict (sha256) do nothing");
}

pub fn writeUpsertAdapter(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("insert into ");
    try writeTableRef(w, meta_schema, "adapters");
    try w.writeAll(" (sha256, name, source) values ($1, $2, $3) on conflict (sha256) do nothing");
}

pub fn writeInsertRun(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("insert into ");
    try writeTableRef(w, meta_schema, "runs");
    try w.writeAll(
        " (run_id, recipe_sha256, recipe_name, recipe_path, data_schema, data_table, owner, note, status, dry_run, started_at) " ++
            "values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    );
}

pub fn writeInsertRunAdapter(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("insert into ");
    try writeTableRef(w, meta_schema, "run_adapters");
    try w.writeAll(" (run_id, adapter_name, adapter_sha256) values ($1, $2, $3)");
}

pub fn writeFinishRun(w: *std.Io.Writer, meta_schema: []const u8) std.Io.Writer.Error!void {
    try w.writeAll("update ");
    try writeTableRef(w, meta_schema, "runs");
    try w.writeAll(" set status = $1, finished_at = $2, err = $3 where run_id = $4");
}

/// DDL for a dedicated per-run measurement table (no `run_id` column).
pub fn writeCreateDataTable(
    w: *std.Io.Writer,
    data_schema: []const u8,
    data_table: []const u8,
    columns: []const []const u8,
    types: []const ColumnType,
) std.Io.Writer.Error!void {
    try w.writeAll("create table ");
    try writeTableRef(w, data_schema, data_table);
    try w.writeAll(" (\"seq\" bigint primary key, \"recorded_at\" timestamp with time zone not null");
    for (columns, types) |column, column_type| {
        try w.writeAll(", ");
        try writeIdentifier(w, column);
        try w.print(" {s}", .{sqlType(column_type)});
    }
    try w.writeByte(')');
}

/// Writes `COMMENT ON TABLE <data_schema>.<data_table> IS '...'`.
pub fn writeCommentOnDataTable(
    w: *std.Io.Writer,
    data_schema: []const u8,
    data_table: []const u8,
    comment: []const u8,
) std.Io.Writer.Error!void {
    try w.writeAll("comment on table ");
    try writeTableRef(w, data_schema, data_table);
    try w.writeAll(" is ");
    try writeStringLiteral(w, comment);
}

/// Multi-row `INSERT` for `rows` frames into `sql_table` (already formatted via `writeTableRef`).
pub fn writeInsertFrames(
    w: *std.Io.Writer,
    sql_table: []const u8,
    columns: []const []const u8,
    rows: usize,
) std.Io.Writer.Error!void {
    try w.print("insert into {s} (", .{sql_table});
    for (fixed_columns, 0..) |col, i| {
        if (i > 0) try w.writeAll(", ");
        try writeIdentifier(w, col.name);
    }
    for (columns) |col| {
        try w.writeAll(", ");
        try writeIdentifier(w, col);
    }
    try w.writeAll(") values ");
    const per_row = fixed_columns.len + columns.len;
    for (0..rows) |row| {
        try w.writeAll(if (row > 0) ", (" else "(");
        for (0..per_row) |i| {
            try w.print("{s}${d}", .{ if (i > 0) ", " else "", row * per_row + i + 1 });
        }
        try w.writeByte(')');
    }
}

/// Multi-row idempotent `INSERT` for `rows` archived run events into `sql_table`
/// (already formatted via `writeTableRef`).
pub fn writeInsertRunEvents(w: *std.Io.Writer, sql_table: []const u8, rows: usize) std.Io.Writer.Error!void {
    try w.print("insert into {s} (run_id, seq, created_at, level, kind, message, payload) values ", .{sql_table});
    const per_row = 7;
    for (0..rows) |row| {
        const base = row * per_row;
        try w.print(
            "{s}(${d}, ${d}, ${d}, ${d}, ${d}, ${d}, ${d}::jsonb)",
            .{ if (row > 0) ", " else "", base + 1, base + 2, base + 3, base + 4, base + 5, base + 6, base + 7 },
        );
    }
    try w.writeAll(" on conflict (run_id, seq) do nothing");
}

test "sha256Hex computes standard SHA-256 digest" {
    const empty = sha256Hex("");
    try std.testing.expectEqualStrings("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", &empty);
    const abc = sha256Hex("abc");
    try std.testing.expectEqualStrings("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", &abc);
}

test "per-run data table DDL omits run_id and uses seq primary key" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try writeCreateDataTable(
        &out.writer,
        "runs",
        "r_20261127_032055_123_a4f9",
        &.{ "voltage", "$ITER", "trace" },
        &.{ .float, .int, .float_list },
    );
    try std.testing.expectEqualStrings(
        "create table \"runs\".\"r_20261127_032055_123_a4f9\" (\"seq\" bigint primary key, " ++
            "\"recorded_at\" timestamp with time zone not null, \"voltage\" double precision, " ++
            "\"$ITER\" bigint, \"trace\" double precision[])",
        out.written(),
    );
}

test "multi-row insert SQL and batchRows match column counts without run_id" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try writeInsertFrames(&out.writer, "\"runs\".\"r_1\"", &.{"v"}, 2);
    try std.testing.expectEqualStrings(
        "insert into \"runs\".\"r_1\" (\"seq\", \"recorded_at\", \"v\") values ($1, $2, $3), ($4, $5, $6)",
        out.written(),
    );
    try std.testing.expectEqual(@as(usize, max_batch_rows), batchRows(1));
    try std.testing.expectEqual(@as(usize, 65), batchRows(1000));
}

test "comment escaping handles single quotes and metadata upserts use ON CONFLICT DO NOTHING" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try writeCommentOnDataTable(&out.writer, "runs", "r_1", "alice's sweep");
    try std.testing.expectEqualStrings("comment on table \"runs\".\"r_1\" is 'alice''s sweep'", out.written());

    out.clearRetainingCapacity();
    try writeUpsertRecipe(&out.writer, "operor");
    try std.testing.expectEqualStrings(
        "insert into \"operor\".\"recipes\" (sha256, name, source) values ($1, $2, $3) on conflict (sha256) do nothing",
        out.written(),
    );

    out.clearRetainingCapacity();
    try writeCreateRunEventsTable(&out.writer, "operor");
    try std.testing.expect(std.mem.find(u8, out.written(), "\"operor\".\"run_events\"") != null);
    try std.testing.expect(std.mem.find(u8, out.written(), "payload jsonb not null, primary key (run_id, seq)") != null);

    out.clearRetainingCapacity();
    try writeInsertRunEvents(&out.writer, "\"operor\".\"run_events\"", 2);
    try std.testing.expectEqualStrings(
        "insert into \"operor\".\"run_events\" (run_id, seq, created_at, level, kind, message, payload) values " ++
            "($1, $2, $3, $4, $5, $6, $7::jsonb), ($8, $9, $10, $11, $12, $13, $14::jsonb) " ++
            "on conflict (run_id, seq) do nothing",
        out.written(),
    );
}
