//! Bounded page and strided-sample row reader for PostgreSQL per-run tables.
//!
//! Casts every column to `::text` on the server so `pg.Row.get(?[]const u8, i)`
//! handles all PostgreSQL types (scalars, timestamps, arrays, NULL) uniformly
//! without OID-specific binary decoders.
const std = @import("std");
const pg = @import("pg");
const protocol = @import("protocol");
const operor = @import("operor");
const Database = @import("Database.zig");
const schema = @import("schema.zig");
const PgStore = @import("Store.zig");

const Config = protocol.Config;
const RunStore = operor.store;

/// Maximum time a single `readRows` call waits for PostgreSQL.
pub const read_timeout: std.Io.Duration = .fromSeconds(5);

pub const TableRef = struct {
    schema_name: []const u8,
    table_name: []const u8,
};

/// Parses `<schema>.<table>` into validated PostgreSQL identifiers.
pub fn parseTableRef(table_ref: []const u8) error{InvalidTableRef}!TableRef {
    const dot = std.mem.indexOfScalar(u8, table_ref, '.') orelse return error.InvalidTableRef;
    if (std.mem.indexOfScalarPos(u8, table_ref, dot + 1, '.') != null) return error.InvalidTableRef;
    const schema_name = table_ref[0..dot];
    const table_name = table_ref[dot + 1 ..];
    if (!Config.isValidPgIdentifier(schema_name) or !Config.isValidPgIdentifier(table_name)) {
        return error.InvalidTableRef;
    }
    return .{ .schema_name = schema_name, .table_name = table_name };
}

pub fn writeColumnsQuery(w: *std.Io.Writer) std.Io.Writer.Error!void {
    try w.writeAll(
        "select column_name from information_schema.columns " ++
            "where table_schema = $1 and table_name = $2 order by ordinal_position",
    );
}

pub fn writeCountQuery(w: *std.Io.Writer, ref: TableRef) std.Io.Writer.Error!void {
    try w.writeAll("select count(*) from ");
    try schema.writeTableRef(w, ref.schema_name, ref.table_name);
}

/// Builds the bounded `SELECT` query with every column cast to `::text`.
/// - `stride == 1`: parameters `($1 = limit, $2 = offset)`.
/// - `stride > 1`: parameters `($1 = offset, $2 = stride, $3 = limit)`.
pub fn writeSelectRows(
    w: *std.Io.Writer,
    ref: TableRef,
    columns: []const []const u8,
    stride: u32,
) std.Io.Writer.Error!void {
    try w.writeAll("select ");
    for (columns, 0..) |col, i| {
        if (i > 0) try w.writeAll(", ");
        try schema.writeIdentifier(w, col);
        try w.writeAll("::text");
    }
    try w.writeAll(" from ");
    try schema.writeTableRef(w, ref.schema_name, ref.table_name);
    if (stride <= 1) {
        try w.writeAll(" order by \"seq\" limit $1 offset $2");
    } else {
        try w.writeAll(" where \"seq\" > $1 and ((\"seq\" - $1 - 1) % $2) = 0 order by \"seq\" limit $3");
    }
}

pub fn readRowsFn(
    ptr: *anyopaque,
    arena: std.mem.Allocator,
    request: *const RunStore.ReadRequest,
    problem: *RunStore.ReadProblem,
) anyerror!RunStore.DataPage {
    const self: *PgStore = @ptrCast(@alignCast(ptr));
    const ref = parseTableRef(request.table_name) catch |err| {
        problem.message = try arena.print("invalid table reference '{s}'", .{request.table_name});
        return err;
    };

    var failure: Database.Failure = .{};
    return runReadWithTimeout(self, ref, request, arena, &failure) catch |err| {
        problem.message = if (failure.message != null or failure.err != error.Unexpected)
            failure.reason()
        else
            @errorName(err);
        return err;
    };
}

fn runReadWithTimeout(
    self: *PgStore,
    ref: TableRef,
    request: *const RunStore.ReadRequest,
    arena: std.mem.Allocator,
    failure: *Database.Failure,
) anyerror!RunStore.DataPage {
    const io = self.db.io;
    const Outcome = union(enum) {
        done: anyerror!RunStore.DataPage,
        timeout: std.Io.Cancelable!void,
    };
    var buffer: [2]Outcome = undefined;
    var select: std.Io.Select(Outcome) = .init(io, &buffer);
    select.concurrent(.done, readWithRetry, .{ self, ref, request, arena, failure }) catch |err| {
        select.cancelDiscard();
        return err;
    };
    select.concurrent(.timeout, std.Io.sleep, .{ io, read_timeout, .awake }) catch |err| {
        select.cancelDiscard();
        return err;
    };
    const outcome = select.await();
    select.cancelDiscard();
    return switch (try outcome) {
        .done => |done| try done,
        .timeout => {
            failure.* = .{ .err = error.Timeout };
            return error.Timeout;
        },
    };
}

fn readWithRetry(
    self: *PgStore,
    ref: TableRef,
    request: *const RunStore.ReadRequest,
    arena: std.mem.Allocator,
    failure: *Database.Failure,
) anyerror!RunStore.DataPage {
    return readOnce(self, ref, request, arena, failure) catch |err| {
        if (err == error.Canceled or !failure.connectionBroke()) return err;
        return readOnce(self, ref, request, arena, failure);
    };
}

fn readOnce(
    self: *PgStore,
    ref: TableRef,
    request: *const RunStore.ReadRequest,
    arena: std.mem.Allocator,
    failure: *Database.Failure,
) anyerror!RunStore.DataPage {
    failure.* = .{};
    const conn = try self.db.acquire(arena, failure);
    defer self.db.release(conn);
    return executeRead(conn, ref, request, arena) catch |err| {
        if (err == error.TableNotFound) {
            failure.* = .{
                .err = err,
                .message = try arena.print("table '{s}.{s}' not found", .{ ref.schema_name, ref.table_name }),
            };
        } else {
            failure.* = .of(arena, conn, err);
        }
        return err;
    };
}

fn executeRead(
    conn: *pg.Conn,
    ref: TableRef,
    request: *const RunStore.ReadRequest,
    arena: std.mem.Allocator,
) !RunStore.DataPage {
    var sql: std.Io.Writer.Allocating = .init(arena);

    try writeColumnsQuery(&sql.writer);
    var columns: std.ArrayList([]const u8) = .empty;
    {
        var res = try conn.query(sql.written(), .{ ref.schema_name, ref.table_name });
        defer res.deinit();
        while (try res.next()) |row| {
            const name = try row.get([]const u8, 0);
            try columns.append(arena, try arena.dupe(u8, name));
        }
        try res.drain();
    }
    if (columns.items.len == 0) return error.TableNotFound;

    sql.clearRetainingCapacity();
    try writeCountQuery(&sql.writer, ref);
    const total_rows: u64 = blk: {
        var res = try conn.query(sql.written(), .{});
        defer res.deinit();
        const count = if (try res.next()) |row| try row.get(i64, 0) else 0;
        try res.drain();
        break :blk if (count > 0) @intCast(count) else 0;
    };

    const offset_i64 = std.math.cast(i64, request.offset) orelse return .{
        .columns = columns.items,
        .rows = &.{},
        .total_rows = total_rows,
        .truncated = false,
    };
    if (total_rows == 0 or request.offset >= total_rows or request.limit == 0) {
        return .{
            .columns = columns.items,
            .rows = &.{},
            .total_rows = total_rows,
            .truncated = false,
        };
    }

    const stride: u32 = @max(@as(u32, 1), request.stride);
    sql.clearRetainingCapacity();
    try writeSelectRows(&sql.writer, ref, columns.items, stride);

    var res = if (stride <= 1)
        try conn.query(sql.written(), .{ @as(i64, request.limit), offset_i64 })
    else
        try conn.query(sql.written(), .{ offset_i64, @as(i64, stride), @as(i64, request.limit) });
    defer res.deinit();

    var rows: std.ArrayList([]const ?[]const u8) = .empty;
    var used_bytes: usize = 0;
    var truncated = false;
    while (try res.next()) |row| {
        if (rows.items.len > 0 and used_bytes >= request.max_bytes) {
            truncated = true;
            break;
        }
        const cells = try arena.alloc(?[]const u8, columns.items.len);
        for (0..columns.items.len) |col_i| {
            if (try row.get(?[]const u8, col_i)) |text| {
                cells[col_i] = try arena.dupe(u8, text);
                used_bytes += text.len + 4;
            } else {
                cells[col_i] = null;
                used_bytes += 5;
            }
        }
        used_bytes += 4;
        try rows.append(arena, cells);
    }
    try res.drain();

    return .{
        .columns = columns.items,
        .rows = rows.items,
        .total_rows = total_rows,
        .truncated = truncated,
    };
}

test "parseTableRef validates schema.table references" {
    const ok = try parseTableRef("runs.phase_power_20261127_032055_123_a4f9");
    try std.testing.expectEqualStrings("runs", ok.schema_name);
    try std.testing.expectEqualStrings("phase_power_20261127_032055_123_a4f9", ok.table_name);

    try std.testing.expectError(error.InvalidTableRef, parseTableRef("no_dot"));
    try std.testing.expectError(error.InvalidTableRef, parseTableRef("a.b.c"));
    try std.testing.expectError(error.InvalidTableRef, parseTableRef(".table"));
    try std.testing.expectError(error.InvalidTableRef, parseTableRef("schema."));
    try std.testing.expectError(error.InvalidTableRef, parseTableRef("schema.bad\x00name"));
}

test "writeSelectRows builds text-cast SQL for page and strided reads" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();

    const ref: TableRef = .{ .schema_name = "runs", .table_name = "r_1" };
    try writeCountQuery(&out.writer, ref);
    try std.testing.expectEqualStrings("select count(*) from \"runs\".\"r_1\"", out.written());

    out.clearRetainingCapacity();
    try writeSelectRows(&out.writer, ref, &.{ "seq", "voltage", "$ITER" }, 1);
    try std.testing.expectEqualStrings(
        "select \"seq\"::text, \"voltage\"::text, \"$ITER\"::text from \"runs\".\"r_1\" order by \"seq\" limit $1 offset $2",
        out.written(),
    );

    out.clearRetainingCapacity();
    try writeSelectRows(&out.writer, ref, &.{ "seq", "a\"b" }, 5);
    try std.testing.expectEqualStrings(
        "select \"seq\"::text, \"a\"\"b\"::text from \"runs\".\"r_1\" where \"seq\" > $1 and ((\"seq\" - $1 - 1) % $2) = 0 order by \"seq\" limit $3",
        out.written(),
    );
}
