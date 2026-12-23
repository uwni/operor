//! Package one completed run. Publish by rename only after reading every
//! member back and checking its CRC. A failed attempt leaves the originals.
const Bundle = @This();
const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Zip = @import("Zip.zig");
const Database = @import("../store/sqlite/Database.zig");
const TextRenderer = @import("../executor/TextRenderer.zig");
const sinks = @import("../executor/pipeline/sinks.zig");
const Runs = @import("../daemon/Runs.zig");
const Writer = std.Io.Writer;
const Result = protocol.api.run_get.Result;

runs: *Runs,
arena: std.mem.Allocator,
run_dir: std.Io.Dir,
meta: Result,

pub const suffix = ".zip";
pub const name_format = "{s}" ++ suffix;

pub fn create(runs: *Runs, meta: Result) !void {
    var arena = std.heap.ArenaAllocator.init(runs.gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const io = runs.io;
    const id = meta.run.id;
    const path = try a.print(Bundle.name_format, .{id});
    const tmp = try a.print("{s}.zip.part", .{id});
    const dir = try runs.dir.openDir(io, id, .{});
    defer dir.close(io);
    const self: Bundle = .{ .runs = runs, .arena = a, .run_dir = dir, .meta = meta };
    errdefer runs.dir.deleteFile(io, tmp) catch {};
    {
        const file = try runs.dir.createFile(io, tmp, .{ .read = true });
        defer file.close(io);
        var buf: [32768]u8 = undefined;
        var writer = file.writer(io, &buf);
        var zip = try Zip.init(runs.gpa, &writer);
        defer zip.deinit();
        try self.pack(&zip);
        try zip.finish();
        try file.sync(io);
        try Zip.verifyIdle(file, io, runs);
    }
    try runs.dir.rename(tmp, runs.dir, path, io);
}

fn pack(self: *const Bundle, z: *Zip) !void {
    try self.add(z, "run.json", "run.json", .raw);
    try self.add(z, "events.jsonl", "events.jsonl", .raw);
    try self.add(z, "log.txt", "events.jsonl", .log);
    for (self.meta.files) |path| try self.add(z, path, path, .raw);
    if (self.meta.database_file != null) try self.add(z, "run.sqlite", "run.sqlite", .raw);
    if (self.meta.data_file) |path| {
        try self.add(z, try self.arena.print("data/{s}", .{std.Io.Dir.path.basename(path)}), path, .external);
    } else if (self.meta.database_file != null) try self.add(z, "data/data.csv", "run.sqlite", .csv);
}
const Kind = enum { raw, external, log, csv };
fn add(self: *const Bundle, z: *Zip, name: []const u8, path: []const u8, kind: Kind) !void {
    const full = try self.arena.print("{s}/{s}", .{ self.meta.run.id, name });
    try z.add(full, Source{ .bundle = self, .path = path, .kind = kind });
}
fn idle(self: *const Bundle) !void {
    try self.runs.waitForIdle();
}
const Source = struct {
    bundle: *const Bundle,
    path: []const u8,
    kind: Kind,
    pub fn write(src: Source, w: *Writer) !void {
        const b = src.bundle;
        const io = b.runs.io;
        try b.idle();
        if (src.kind == .csv) return b.csv(w);
        const dir = if (src.kind == .external) std.Io.Dir.cwd() else b.run_dir;
        const f = try dir.openFile(io, src.path, .{});
        defer f.close(io);
        if (src.kind == .log) return b.log(f, w);
        var buf: [65536]u8 = undefined;
        var offset: u64 = 0;
        const length = try f.length(io);
        while (offset < length) {
            try b.idle();
            const n = try f.readPositionalAll(io, buf[0..@min(buf.len, length - offset)], offset);
            if (n == 0) return error.TruncatedSource;
            try w.writeAll(buf[0..n]);
            offset += n;
        }
    }
};
fn log(self: *const Bundle, file: std.Io.File, w: *Writer) !void {
    const buf = try self.arena.alloc(u8, protocol.rpc.max_message_len);
    var reader = file.reader(self.runs.io, buf);
    var scratch = std.heap.ArenaAllocator.init(self.runs.gpa);
    defer scratch.deinit();
    while (try reader.interface.takeDelimiter('\n')) |line| {
        try self.idle();
        defer _ = scratch.reset(.retain_capacity);
        const ev = try serde.json.fromSlice(@FieldType(protocol.api.Notification, "run.event"), scratch.allocator(), line);
        try TextRenderer.writePlain(scratch.allocator(), w, ev.event);
    }
}
fn csv(self: *const Bundle, w: *Writer) !void {
    const path = try self.run_dir.realPathFileAlloc(self.runs.io, "run.sqlite", self.arena);
    var library = try Database.Library.load();
    defer library.lib.close();
    const db = try library.open(try self.arena.dupeSentinel(u8, path, 0), .read);
    defer db.close();
    const query = try db.prepare("SELECT * FROM measurements ORDER BY seq");
    defer query.deinit();
    const n = query.count();
    for (0..n) |i| {
        if (i > 0) try w.writeByte(',');
        try sinks.writeCsvField(w, try query.name(@intCast(i)));
    }
    try w.writeByte('\n');
    var row: u64 = 0;
    while (try query.next()) : (row += 1) {
        if (row % 128 == 0) try self.idle();
        for (0..n) |i| {
            if (i > 0) try w.writeByte(',');
            if (try query.cell(@intCast(i))) |value| try sinks.writeCsvField(w, value);
        }
        try w.writeByte('\n');
    }
}
test {
    _ = @import("Zip.zig");
}
