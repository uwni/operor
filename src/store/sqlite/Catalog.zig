//! Rebuildable inventory, separate from the measurement databases. Cache
//! archived manifests by ZIP size and modification time. Active manifests
//! remain authoritative when a directory and a ZIP coexist.
const Catalog = @This();
const std = @import("std");
const Database = @import("Database.zig");
const serde = @import("serde");
const protocol = @import("protocol");
const Result = protocol.api.run_get.Result;
const Allocator = std.mem.Allocator;
a: Allocator,
io: std.Io,
library: Database.Library,
db: Database,
mutex: std.Io.Mutex = .init,

pub fn open(a: Allocator, io: std.Io, dir: std.Io.Dir) !*Catalog {
    return initialize(a, io, dir) catch |err| switch (err) {
        error.InvalidDatabase => {
            const saved = try a.print("index.sqlite.corrupt.{d}", .{std.Io.Clock.real.now(io).toNanoseconds()});
            defer a.free(saved);
            try dir.renamePreserve("index.sqlite", dir, saved, io);
            return initialize(a, io, dir);
        },
        else => return err,
    };
}
fn initialize(a: Allocator, io: std.Io, dir: std.Io.Dir) !*Catalog {
    const self = try a.create(Catalog);
    errdefer a.destroy(self);
    self.a = a;
    self.io = io;
    self.mutex = .init;
    self.library = try Database.Library.load();
    errdefer self.library.lib.close();
    const root = try dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.Io.Dir.path.join(a, &.{ root, "index.sqlite" });
    defer a.free(path);
    const z = try a.dupeSentinel(u8, path, 0);
    defer a.free(z);
    self.db = try self.library.open(z, .create);
    errdefer self.db.close();
    try self.db.exec("CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,created_ms INTEGER,status TEXT,archived INTEGER,manifest TEXT,size INTEGER,mtime INTEGER,seen INTEGER)");
    try self.db.exec("CREATE TABLE IF NOT EXISTS retries(id TEXT PRIMARY KEY, failures INTEGER NOT NULL)");
    try self.db.exec("UPDATE runs SET seen=0");
    return self;
}
pub fn close(self: *Catalog) void {
    self.db.close();
    self.library.lib.close();
    self.a.destroy(self);
}
pub fn put(self: *Catalog, result: Result, stat: ?std.Io.File.Stat) !void {
    const json = try serde.json.toSlice(self.a, result);
    defer self.a.free(json);
    try self.mutex.lock(self.io);
    defer self.mutex.unlock(self.io);
    const s = try self.db.prepare("INSERT OR REPLACE INTO runs VALUES(?,?,?,?,?,?,?,1)");
    defer s.deinit();
    try s.text(1, result.run.id);
    try s.integer(2, result.run.created_at);
    try s.text(3, @tagName(result.run.status));
    try s.integer(4, @intFromBool(result.run.archived));
    try s.text(5, json);
    if (stat) |st| {
        try s.integer(6, @intCast(st.size));
        try s.integer(7, st.mtime.toMilliseconds());
    }
    try s.execute();
}
pub fn archived(self: *Catalog, a: Allocator, id: []const u8, stat: std.Io.File.Stat) !?[]const u8 {
    const s = try self.db.prepare("SELECT manifest FROM runs WHERE id=? AND archived=1 AND size=? AND mtime=?");
    defer s.deinit();
    try s.text(1, id);
    try s.integer(2, @intCast(stat.size));
    try s.integer(3, stat.mtime.toMilliseconds());
    if (!try s.next()) return null;
    return try a.dupe(u8, (try s.cell(0)).?);
}
pub fn prune(self: *Catalog) !void {
    try self.db.exec("DELETE FROM runs WHERE seen=0");
}
pub fn remove(self: *Catalog, id: []const u8) !void {
    try self.mutex.lock(self.io);
    defer self.mutex.unlock(self.io);
    const s = try self.db.prepare("DELETE FROM runs WHERE id=?");
    defer s.deinit();
    try s.text(1, id);
    try s.execute();
}
pub fn attempts(self: *Catalog, id: []const u8) !u32 {
    try self.mutex.lock(self.io);
    defer self.mutex.unlock(self.io);
    const s = try self.db.prepare("SELECT failures FROM retries WHERE id=?");
    defer s.deinit();
    try s.text(1, id);
    return if (try s.next()) @intCast(s.number(0)) else 0;
}
pub fn setAttempts(self: *Catalog, id: []const u8, n: u32) !void {
    try self.mutex.lock(self.io);
    defer self.mutex.unlock(self.io);
    const s = try self.db.prepare("INSERT OR REPLACE INTO retries VALUES(?,?)");
    defer s.deinit();
    try s.text(1, id);
    try s.integer(2, n);
    try s.execute();
}
