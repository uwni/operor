//! Thin Zig wrapper over the statically linked SQLite C API.
const std = @import("std");
const c = @import("sqlite_c");
const Database = @This();

h: *c.sqlite3,

pub const Mode = enum { read, write, create };

pub fn open(path: [:0]const u8, mode: Mode) !Database {
    if (std.mem.findScalar(u8, path, 0) != null) return error.InvalidPath;
    var handle: ?*c.sqlite3 = null;
    errdefer if (handle) |h| {
        _ = c.sqlite3_close_v2(h);
    };
    const flags: c_int = switch (mode) {
        .read => c.SQLITE_OPEN_READONLY,
        .write => c.SQLITE_OPEN_READWRITE,
        .create => c.SQLITE_OPEN_READWRITE | c.SQLITE_OPEN_CREATE,
    };
    try check(c.sqlite3_open_v2(path, &handle, flags, null));
    return .{ .h = handle.? };
}

fn check(code: c_int) !void {
    return switch (code) {
        c.SQLITE_OK => {},
        c.SQLITE_BUSY, c.SQLITE_LOCKED => error.DatabaseBusy,
        c.SQLITE_NOMEM => error.OutOfMemory,
        c.SQLITE_FULL => error.NoSpaceLeft,
        c.SQLITE_CORRUPT, c.SQLITE_NOTADB => error.InvalidDatabase,
        c.SQLITE_CANTOPEN => error.CannotOpenDatabase,
        else => error.SQLiteFailure,
    };
}

pub fn close(self: Database) void {
    _ = c.sqlite3_close_v2(self.h);
}

pub fn prepare(self: Database, sql: []const u8) !Statement {
    var q: ?*c.sqlite3_stmt = null;
    try check(c.sqlite3_prepare_v2(self.h, sql.ptr, @intCast(sql.len), &q, null));
    return .{ .q = q orelse return error.EmptyStatement };
}

pub fn exec(self: Database, sql: []const u8) !void {
    const stmt = try self.prepare(sql);
    defer stmt.deinit();
    while (try stmt.next()) {}
}

pub const Statement = struct {
    q: *c.sqlite3_stmt,

    pub fn deinit(self: Statement) void {
        _ = c.sqlite3_finalize(self.q);
    }
    pub fn reset(self: Statement) !void {
        _ = c.sqlite3_reset(self.q);
        try check(c.sqlite3_clear_bindings(self.q));
    }
    pub fn text(self: Statement, i: c_int, v: ?[]const u8) !void {
        const s = v orelse return check(c.sqlite3_bind_null(self.q, i));
        // SQLITE_TRANSIENT is `(sqlite3_destructor_type)-1`, an odd sentinel
        // that cannot be represented as an aligned Zig function pointer on aarch64.
        const bindText: *const fn (*c.sqlite3_stmt, c_int, [*]const u8, c_int, isize) callconv(.c) c_int = @ptrCast(&c.sqlite3_bind_text);
        try check(bindText(self.q, i, s.ptr, std.math.cast(c_int, s.len) orelse return error.CellTooLarge, -1));
    }
    pub fn integer(self: Statement, i: c_int, v: i64) !void {
        try check(c.sqlite3_bind_int64(self.q, i, v));
    }
    pub fn real(self: Statement, i: c_int, v: f64) !void {
        try check(c.sqlite3_bind_double(self.q, i, v));
    }
    pub fn next(self: Statement) !bool {
        const rc = c.sqlite3_step(self.q);
        switch (rc) {
            c.SQLITE_ROW => return true,
            c.SQLITE_DONE => return false,
            else => try check(rc),
        }
        unreachable;
    }
    pub fn execute(self: Statement) !void {
        if (try self.next()) return error.UnexpectedRow;
    }
    pub fn count(self: Statement) usize {
        return @intCast(c.sqlite3_column_count(self.q));
    }
    pub fn name(self: Statement, i: c_int) ![]const u8 {
        return std.mem.span(c.sqlite3_column_name(self.q, i) orelse return error.OutOfMemory);
    }
    pub fn cell(self: Statement, i: c_int) !?[]const u8 {
        if (c.sqlite3_column_type(self.q, i) == c.SQLITE_NULL) return null;
        const p = c.sqlite3_column_text(self.q, i) orelse return error.OutOfMemory;
        return p[0..@intCast(c.sqlite3_column_bytes(self.q, i))];
    }
    pub fn number(self: Statement, i: c_int) i64 {
        return c.sqlite3_column_int64(self.q, i);
    }
};

test "sqlite binds text by length, preserves null and uses typed numbers" {
    const db = try Database.open(":memory:", .create);
    defer db.close();
    const s = try db.prepare("SELECT ?1 AS value, ?2, ?3, ?4");
    defer s.deinit();
    try s.text(1, "測定\x00値");
    try s.text(2, null);
    try s.integer(3, 42);
    try s.real(4, 1.25);
    try std.testing.expect(try s.next());
    try std.testing.expectEqualStrings("測定\x00値", (try s.cell(0)).?);
    try std.testing.expect(try s.cell(1) == null);
    try std.testing.expectEqual(@as(i64, 42), s.number(2));
    try std.testing.expectEqualStrings("1.25", (try s.cell(3)).?);
}
