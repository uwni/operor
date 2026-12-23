//! Each run owns one database. Readers open independent read-only snapshots.
const Store = @This();
const std = @import("std");
const Allocator = std.mem.Allocator;
const Database = @import("Database.zig");
const Writer = @import("Writer.zig");
const RunStore = @import("../RunStore.zig");

a: Allocator,
io: std.Io,
root: []u8,
library: Database.Library,

pub fn open(a: Allocator, io: std.Io, root: []const u8) !RunStore {
    const self = try a.create(Store);
    errdefer a.destroy(self);
    const path = try a.dupe(u8, root);
    errdefer a.free(path);
    self.* = .{ .a = a, .io = io, .root = path, .library = try Database.Library.load() };
    return .{ .ptr = self, .vtable = &.{ .name = name, .prepareRun = prepare, .finishRun = finish, .readRows = read, .logReachability = log, .deinit = destroy } };
}
fn name(_: *const anyopaque) []const u8 {
    return "SQLite";
}
fn log(_: *anyopaque, _: std.Io, _: *std.Io.Writer) void {}
fn destroy(ptr: *anyopaque) void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    self.library.lib.close();
    self.a.free(self.root);
    self.a.destroy(self);
}
fn file(self: *Store, a: Allocator, id: []const u8) ![:0]u8 {
    if (id.len == 0) return error.InvalidRunId;
    for (id) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.InvalidRunId;
    const path = try std.Io.Dir.path.join(a, &.{ self.root, id, "run.sqlite" });
    defer a.free(path);
    return a.dupeSentinel(u8, path, 0);
}
fn prepare(ptr: *anyopaque, a: Allocator, meta: *const RunStore.RunMeta, arena: Allocator, _: *RunStore.PrepareProblem) !RunStore.PreparedRun {
    const self: *Store = @ptrCast(@alignCast(ptr));
    const path = try self.file(arena, meta.run_id);
    const id = try a.dupe(u8, path);
    errdefer a.free(id);
    const cwd = std.Io.Dir.cwd();
    try cwd.createDirPath(self.io, std.Io.Dir.path.dirname(path).?);
    const f = try cwd.createFile(self.io, path, .{ .exclusive = true });
    f.close(self.io);
    errdefer cwd.deleteFile(self.io, path) catch {};
    const db = try self.library.open(path, .write);
    errdefer db.close();
    return .{ .database_file = id, .sink = try Writer.init(a, self.io, db, meta) };
}
fn finish(ptr: *anyopaque, info: *const RunStore.FinishInfo) void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    self.update(info) catch |err| std.log.warn("cannot finalize SQLite run {s}: {t}", .{ info.run_id, err });
}
fn update(self: *Store, info: *const RunStore.FinishInfo) !void {
    const path = try self.file(self.a, info.run_id);
    defer self.a.free(path);
    const db = try self.library.open(path, .write);
    defer db.close();
    if (info.err) |reason| if (std.mem.eql(u8, reason, "OperordExited")) {
        const check = try db.prepare("PRAGMA integrity_check");
        defer check.deinit();
        if (!try check.next() or !std.mem.eql(u8, try check.cell(0) orelse "", "ok")) return error.InvalidDatabase;
    };
    const s = try db.prepare("UPDATE run SET status=?, finished_ms=?, error=? WHERE id=?");
    defer s.deinit();
    try s.text(1, @tagName(info.status));
    try s.integer(2, info.finished_at_ms);
    try s.text(3, info.err);
    try s.text(4, info.run_id);
    try s.execute();
}
fn read(ptr: *anyopaque, a: Allocator, r: *const RunStore.ReadRequest, problem: *RunStore.ReadProblem) !RunStore.DataPage {
    const self: *Store = @ptrCast(@alignCast(ptr));
    return self.page(a, r) catch |err| {
        problem.message = @errorName(err);
        return err;
    };
}
fn page(self: *Store, a: Allocator, r: *const RunStore.ReadRequest) !RunStore.DataPage {
    if (r.limit == 0 or r.stride == 0) return error.InvalidRange;
    const path = try self.file(a, r.run_id);
    const db = try self.library.open(path, .read);
    defer db.close();
    try db.exec("BEGIN");
    const count = try db.prepare("SELECT count(*) FROM measurements");
    defer count.deinit();
    if (!try count.next()) return error.InvalidDatabase;
    const total: u64 = @intCast(count.number(0));
    const s = try db.prepare("SELECT * FROM measurements ORDER BY seq LIMIT ? OFFSET ?");
    defer s.deinit();
    try s.integer(1, @intCast(@min(total, 1 + @as(u64, r.limit - 1) * r.stride)));
    try s.integer(2, @intCast(@min(total, r.offset)));
    const columns = try a.alloc([]const u8, s.count());
    for (columns, 0..) |*col, i| col.* = try a.dupe(u8, try s.name(@intCast(i)));
    var rows: std.ArrayList([]const ?[]const u8) = .empty;
    var bytes: usize = 0;
    var index: u64 = 0;
    var truncated = false;
    while (try s.next()) : (index += 1) {
        if (index % r.stride != 0) continue;
        const cells = try a.alloc(?[]const u8, columns.len);
        for (cells, 0..) |*cell, i| cell.* = if (try s.cell(@intCast(i))) |v| try a.dupe(u8, v) else null;
        bytes += RunStore.estimateRowBytes(cells);
        if (bytes > r.max_bytes and rows.items.len != 0) {
            truncated = true;
            break;
        }
        try rows.append(a, cells);
    }
    return .{ .columns = columns, .rows = rows.items, .total_rows = total, .truncated = truncated };
}

test {
    _ = @import("Database.zig");
    _ = @import("integration_test.zig");
    _ = @import("Writer.zig");
}
