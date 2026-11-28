//! Streaming RFC-4180 CSV reader for `run.data`.
//!
//! Reads a run's CSV file with a fixed stack buffer (never loads the entire
//! file into memory), counts exact `total_rows`, and allocates cell text only
//! for the bounded window matching `(offset, limit, stride, max_bytes)`.
//! Unquoted empty cells (`,,`, as `FileSink` writes for missing frame values)
//! become `null`; quoted empty cells (`""`) stay `""`.
const std = @import("std");
const RunStore = @import("../../store/RunStore.zig");
const pipeline = @import("../../executor/pipeline/root.zig");
const sinks = @import("../../executor/pipeline/sinks.zig");

const read_buffer_len = 16 * 1024;

/// Reads header columns and a bounded window of data rows from the CSV file at
/// `path`. All returned slices live in `arena`.
pub fn readFile(
    arena: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    offset: u64,
    limit: u32,
    stride: u32,
    max_bytes: usize,
) !RunStore.DataPage {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_only });
    defer file.close(io);

    var buffer: [read_buffer_len]u8 = undefined;
    var file_reader = file.reader(io, &buffer);
    return readFromReader(arena, &file_reader, offset, limit, stride, max_bytes);
}

fn readFromReader(
    arena: std.mem.Allocator,
    file_reader: anytype,
    offset: u64,
    limit: u32,
    stride: u32,
    max_bytes: usize,
) !RunStore.DataPage {
    const r = &file_reader.interface;
    // Strip optional UTF-8 BOM.
    if (r.peek(3)) |bom| {
        if (std.mem.eql(u8, bom, "\xef\xbb\xbf")) r.toss(3);
    } else |err| switch (err) {
        error.EndOfStream => {},
        error.ReadFailed => return file_reader.err.?,
    }

    var scratch: std.ArrayList(u8) = .empty;
    const header_cells = try readRecord(file_reader, arena, &scratch, true, null) orelse {
        return .{ .columns = &.{}, .rows = &.{}, .total_rows = 0, .truncated = false };
    };
    const columns = try arena.alloc([]const u8, header_cells.len);
    for (header_cells, columns) |cell, *col| {
        col.* = cell orelse "";
    }

    const step: u64 = @max(@as(u64, 1), @as(u64, stride));
    var rows: std.ArrayList([]const ?[]const u8) = .empty;
    var total_rows: u64 = 0;
    var used_bytes: usize = 0;
    var truncated = false;

    while (true) {
        const want_row = !truncated and
            rows.items.len < limit and
            total_rows >= offset and
            ((total_rows - offset) % step) == 0;
        const collect = want_row and !(rows.items.len > 0 and used_bytes >= max_bytes);

        const maybe_cells = try readRecord(file_reader, arena, &scratch, collect, columns.len);
        const cells = maybe_cells orelse break;
        total_rows += 1;

        if (want_row and !collect) {
            truncated = true;
            continue;
        }
        if (collect) {
            for (cells) |cell| {
                used_bytes += if (cell) |s| s.len + 4 else 5;
            }
            used_bytes += 4;
            try rows.append(arena, cells);
        }
    }

    return .{
        .columns = columns,
        .rows = rows.items,
        .total_rows = total_rows,
        .truncated = truncated,
    };
}

/// Reads one logical RFC-4180 record. Returns `null` at EOF. When `collect` is
/// false, advances through quotes and embedded newlines without allocating.
fn readRecord(
    file_reader: anytype,
    arena: std.mem.Allocator,
    scratch: *std.ArrayList(u8),
    collect: bool,
    expected_cols: ?usize,
) !?[]const ?[]const u8 {
    const r = &file_reader.interface;
    _ = r.peekByte() catch |err| switch (err) {
        error.EndOfStream => return null,
        error.ReadFailed => return file_reader.err.?,
    };

    var cells: std.ArrayList(?[]const u8) = .empty;
    var field_index: usize = 0;

    while (true) {
        scratch.clearRetainingCapacity();
        const first = r.takeByte() catch |err| switch (err) {
            error.EndOfStream => {
                // Trailing comma right before EOF produces a final null cell.
                if (collect) try appendCell(arena, &cells, expected_cols, field_index, null);
                break;
            },
            error.ReadFailed => return file_reader.err.?,
        };

        var end_of_record = false;
        var cell: ?[]const u8 = null;

        if (first == ',') {
            cell = null;
        } else if (first == '\n') {
            cell = null;
            end_of_record = true;
        } else if (first == '\r') {
            try consumeOptionalLf(file_reader);
            cell = null;
            end_of_record = true;
        } else if (first == '"') {
            // Quoted field: "" escapes a literal quote; newlines are preserved.
            while (true) {
                const b = r.takeByte() catch |err| switch (err) {
                    error.EndOfStream => {
                        end_of_record = true;
                        break;
                    },
                    error.ReadFailed => return file_reader.err.?,
                };
                if (b == '"') {
                    const next = r.peekByte() catch |err| switch (err) {
                        error.EndOfStream => {
                            end_of_record = true;
                            break;
                        },
                        error.ReadFailed => return file_reader.err.?,
                    };
                    if (next == '"') {
                        r.toss(1);
                        if (collect) try scratch.append(arena, '"');
                        continue;
                    }
                    // Consume until delimiter or line ending.
                    end_of_record = try consumeAfterQuote(file_reader);
                    break;
                }
                if (collect) try scratch.append(arena, b);
            }
            if (collect) cell = try arena.dupe(u8, scratch.items);
        } else {
            // Unquoted non-empty field.
            if (collect) try scratch.append(arena, first);
            while (true) {
                const b = r.takeByte() catch |err| switch (err) {
                    error.EndOfStream => {
                        end_of_record = true;
                        break;
                    },
                    error.ReadFailed => return file_reader.err.?,
                };
                if (b == ',') break;
                if (b == '\n') {
                    end_of_record = true;
                    break;
                }
                if (b == '\r') {
                    try consumeOptionalLf(file_reader);
                    end_of_record = true;
                    break;
                }
                if (collect) try scratch.append(arena, b);
            }
            if (collect) cell = try arena.dupe(u8, scratch.items);
        }

        if (collect) try appendCell(arena, &cells, expected_cols, field_index, cell);
        field_index += 1;
        if (end_of_record) break;
    }

    if (!collect) return &.{};
    if (expected_cols) |cols| {
        while (cells.items.len < cols) try cells.append(arena, null);
    }
    return cells.items;
}

fn appendCell(
    arena: std.mem.Allocator,
    cells: *std.ArrayList(?[]const u8),
    expected_cols: ?usize,
    field_index: usize,
    cell: ?[]const u8,
) !void {
    if (expected_cols) |cols| {
        if (field_index >= cols) return;
    }
    try cells.append(arena, cell);
}

fn consumeAfterQuote(file_reader: anytype) !bool {
    const r = &file_reader.interface;
    while (true) {
        const b = r.takeByte() catch |err| switch (err) {
            error.EndOfStream => return true,
            error.ReadFailed => return file_reader.err.?,
        };
        if (b == ',') return false;
        if (b == '\n') return true;
        if (b == '\r') {
            try consumeOptionalLf(file_reader);
            return true;
        }
    }
}

fn consumeOptionalLf(file_reader: anytype) !void {
    const r = &file_reader.interface;
    const next = r.peekByte() catch |err| switch (err) {
        error.EndOfStream => return,
        error.ReadFailed => return file_reader.err.?,
    };
    if (next == '\n') r.toss(1);
}

test "csv_read round-trips FileSink quotes, newlines, empty strings, and null cells" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", gpa);
    defer gpa.free(dir_path);
    const csv_path = try std.Io.Dir.path.join(gpa, &.{ dir_path, "roundtrip.csv" });
    defer gpa.free(csv_path);

    const cols = [_][]const u8{ "v", "note", "empty" };
    var sink: sinks.FileSink = try .init(gpa, io, csv_path, &cols);
    defer sink.deinit();

    // Row 0: float, escaped string with comma/quote/newline, empty string
    {
        const vals = try gpa.alloc(?pipeline.Value, 3);
        vals[0] = .{ .float = 1.25 };
        vals[1] = try (pipeline.Value{ .string = .borrow("a,\"b\"\nc") }).dupe(gpa);
        vals[2] = try (pipeline.Value{ .string = .borrow("") }).dupe(gpa);
        var frame: pipeline.Frame = .{ .values = vals };
        defer frame.deinit(gpa);
        try sink.writeFrame(&frame);
    }
    // Row 1: null, null, float
    {
        const vals = try gpa.alloc(?pipeline.Value, 3);
        vals[0] = null;
        vals[1] = null;
        vals[2] = .{ .int = 42 };
        var frame: pipeline.Frame = .{ .values = vals };
        defer frame.deinit(gpa);
        try sink.writeFrame(&frame);
    }

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const page = try readFile(arena.allocator(), io, csv_path, 0, 10, 1, 64 * 1024);
    try std.testing.expectEqual(@as(u64, 2), page.total_rows);
    try std.testing.expect(!page.truncated);
    try std.testing.expectEqual(@as(usize, 3), page.columns.len);
    try std.testing.expectEqualStrings("v", page.columns[0]);
    try std.testing.expectEqualStrings("note", page.columns[1]);
    try std.testing.expectEqualStrings("empty", page.columns[2]);

    try std.testing.expectEqual(@as(usize, 2), page.rows.len);
    try std.testing.expectEqualStrings("1.25", page.rows[0][0].?);
    try std.testing.expectEqualStrings("a,\"b\"\nc", page.rows[0][1].?);
    try std.testing.expectEqualStrings("", page.rows[0][2].?);
    try std.testing.expect(page.rows[1][0] == null);
    try std.testing.expect(page.rows[1][1] == null);
    try std.testing.expectEqualStrings("42", page.rows[1][2].?);
}

test "csv_read supports BOM, CRLF, offset, stride, header-only, and byte truncation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", gpa);
    defer gpa.free(dir_path);

    // 1. BOM + CRLF + 10 rows
    const data_path = try std.Io.Dir.path.join(gpa, &.{ dir_path, "sweep.csv" });
    defer gpa.free(data_path);
    {
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        try out.writer.writeAll("\xef\xbb\xbfa,b\r\n");
        for (0..10) |i| {
            try out.writer.print("{d},\"val-{d}\"\r\n", .{ i, i * 10 });
        }
        try tmp.dir.writeFile(io, .{ .sub_path = "sweep.csv", .data = out.written() });
    }

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    // Offset 2, stride 3, limit 10 -> rows 2, 5, 8
    const strided = try readFile(a, io, data_path, 2, 10, 3, 64 * 1024);
    try std.testing.expectEqual(@as(u64, 10), strided.total_rows);
    try std.testing.expectEqual(@as(usize, 3), strided.rows.len);
    try std.testing.expectEqualStrings("2", strided.rows[0][0].?);
    try std.testing.expectEqualStrings("5", strided.rows[1][0].?);
    try std.testing.expectEqualStrings("8", strided.rows[2][0].?);
    try std.testing.expectEqualStrings("val-80", strided.rows[2][1].?);

    // Payload budget truncation still counts all 10 rows accurately.
    const trunc = try readFile(a, io, data_path, 0, 10, 1, 20);
    try std.testing.expectEqual(@as(u64, 10), trunc.total_rows);
    try std.testing.expect(trunc.truncated);
    try std.testing.expect(trunc.rows.len >= 1 and trunc.rows.len < 10);

    // Out-of-range offset returns 0 rows with accurate total_rows.
    const past = try readFile(a, io, data_path, 50, 10, 1, 64 * 1024);
    try std.testing.expectEqual(@as(u64, 10), past.total_rows);
    try std.testing.expectEqual(@as(usize, 0), past.rows.len);

    // Header-only CSV
    try tmp.dir.writeFile(io, .{ .sub_path = "header.csv", .data = "\"x\",\"y\"\n" });
    const header_path = try std.Io.Dir.path.join(gpa, &.{ dir_path, "header.csv" });
    defer gpa.free(header_path);
    const empty_rows = try readFile(a, io, header_path, 0, 10, 1, 64 * 1024);
    try std.testing.expectEqual(@as(u64, 0), empty_rows.total_rows);
    try std.testing.expectEqual(@as(usize, 2), empty_rows.columns.len);
    try std.testing.expectEqual(@as(usize, 0), empty_rows.rows.len);

    // Empty 0-byte CSV
    try tmp.dir.writeFile(io, .{ .sub_path = "zero.csv", .data = "" });
    const zero_path = try std.Io.Dir.path.join(gpa, &.{ dir_path, "zero.csv" });
    defer gpa.free(zero_path);
    const zero = try readFile(a, io, zero_path, 0, 10, 1, 64 * 1024);
    try std.testing.expectEqual(@as(u64, 0), zero.total_rows);
    try std.testing.expectEqual(@as(usize, 0), zero.columns.len);
}
