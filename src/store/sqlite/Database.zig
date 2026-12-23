//! SQLite C ABI. Keep library lifetime outside connections and statements.
const std = @import("std");
const Database = @This();
const Handle = opaque {};
const Query = opaque {};
const Result = c_int;
// zlinter-disable field_naming - field names are the suffixes of the SQLite C symbols loaded below
const Api = struct {
    open_v2: *const fn ([*:0]const u8, *?*Handle, c_int, ?[*:0]const u8) callconv(.c) Result,
    close_v2: *const fn (*Handle) callconv(.c) Result,
    prepare_v2: *const fn (*Handle, [*]const u8, c_int, *?*Query, ?*[*]const u8) callconv(.c) Result,
    finalize: *const fn (*Query) callconv(.c) Result,
    step: *const fn (*Query) callconv(.c) Result,
    reset: *const fn (*Query) callconv(.c) Result,
    clear_bindings: *const fn (*Query) callconv(.c) Result,
    bind_null: *const fn (*Query, c_int) callconv(.c) Result,
    bind_text: *const fn (*Query, c_int, [*]const u8, c_int, usize) callconv(.c) Result,
    bind_int64: *const fn (*Query, c_int, i64) callconv(.c) Result,
    bind_double: *const fn (*Query, c_int, f64) callconv(.c) Result,
    column_count: *const fn (*Query) callconv(.c) c_int,
    column_name: *const fn (*Query, c_int) callconv(.c) ?[*:0]const u8,
    column_text: *const fn (*Query, c_int) callconv(.c) ?[*]const u8,
    column_bytes: *const fn (*Query, c_int) callconv(.c) c_int,
    column_int64: *const fn (*Query, c_int) callconv(.c) i64,
    column_type: *const fn (*Query, c_int) callconv(.c) c_int,
};
// zlinter-enable field_naming
pub const Library = struct {
    lib: std.DynLib,
    api: Api,

    pub fn load() !Library {
        const names: []const []const u8 = switch (@import("builtin").os.tag) {
            .macos => &.{"/usr/lib/libsqlite3.dylib"},
            .windows => &.{ "winsqlite3.dll", "sqlite3.dll" },
            else => &.{ "libsqlite3.so.0", "libsqlite3.so" },
        };
        for (names) |name| {
            var lib = std.DynLib.open(name) catch continue;
            errdefer lib.close();
            var api: Api = undefined;
            inline for (@typeInfo(Api).@"struct".field_names) |field| {
                @field(api, field) = lib.lookup(@FieldType(Api, field), "sqlite3_" ++ field) orelse return error.MissingSQLiteSymbol;
            }
            return .{ .lib = lib, .api = api };
        }
        return error.SQLiteUnavailable;
    }

    pub fn open(self: *const Library, path: [:0]const u8, mode: enum { read, write, create }) !Database {
        if (std.mem.findScalar(u8, path, 0) != null) return error.InvalidPath;
        var handle: ?*Handle = null;
        errdefer if (handle) |h| {
            _ = self.api.close_v2(h);
        };
        const flags: c_int = switch (mode) {
            .read => 1,
            .write => 2,
            .create => 6,
        };
        try check(self.api.open_v2(path, &handle, flags, null));
        return .{ .api = &self.api, .h = handle.? };
    }
};
api: *const Api,
h: *Handle,

fn check(code: Result) !void {
    return switch (code) {
        0 => {},
        5, 6 => error.DatabaseBusy,
        7 => error.OutOfMemory,
        13 => error.NoSpaceLeft,
        11, 26 => error.InvalidDatabase,
        14 => error.CannotOpenDatabase,
        else => error.SQLiteFailure,
    };
}

pub fn close(self: Database) void {
    _ = self.api.close_v2(self.h);
}
pub fn prepare(self: Database, sql: []const u8) !Statement {
    var q: ?*Query = null;
    try check(self.api.prepare_v2(self.h, sql.ptr, @intCast(sql.len), &q, null));
    return .{ .api = self.api, .q = q orelse return error.EmptyStatement };
}
pub fn exec(self: Database, sql: []const u8) !void {
    const stmt = try self.prepare(sql);
    defer stmt.deinit();
    while (try stmt.next()) {}
}

pub const Statement = struct {
    api: *const Api,
    q: *Query,
    pub fn deinit(self: Statement) void {
        _ = self.api.finalize(self.q);
    }
    pub fn reset(self: Statement) !void {
        _ = self.api.reset(self.q);
        try check(self.api.clear_bindings(self.q));
    }
    pub fn text(self: Statement, i: c_int, v: ?[]const u8) !void {
        const s = v orelse return check(self.api.bind_null(self.q, i));
        // SQLITE_TRANSIENT copies the input before returning.
        try check(self.api.bind_text(self.q, i, s.ptr, std.math.cast(c_int, s.len) orelse return error.CellTooLarge, std.math.maxInt(usize)));
    }
    pub fn integer(self: Statement, i: c_int, v: i64) !void {
        try check(self.api.bind_int64(self.q, i, v));
    }
    pub fn real(self: Statement, i: c_int, v: f64) !void {
        try check(self.api.bind_double(self.q, i, v));
    }
    pub fn next(self: Statement) !bool {
        const rc = self.api.step(self.q);
        switch (rc) {
            100 => return true,
            101 => return false,
            else => try check(rc),
        }
        unreachable;
    }
    pub fn execute(self: Statement) !void {
        if (try self.next()) return error.UnexpectedRow;
    }
    pub fn count(self: Statement) usize {
        return @intCast(self.api.column_count(self.q));
    }
    pub fn name(self: Statement, i: c_int) ![]const u8 {
        return std.mem.span(self.api.column_name(self.q, i) orelse return error.OutOfMemory);
    }
    pub fn cell(self: Statement, i: c_int) !?[]const u8 {
        if (self.api.column_type(self.q, i) == 5) return null;
        const p = self.api.column_text(self.q, i) orelse return error.OutOfMemory;
        return p[0..@intCast(self.api.column_bytes(self.q, i))];
    }
    pub fn number(self: Statement, i: c_int) i64 {
        return self.api.column_int64(self.q, i);
    }
};

test "sqlite binds text by length, preserves null and uses typed numbers" {
    var library = try Library.load();
    defer library.lib.close();
    const db = try library.open(":memory:", .create);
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
