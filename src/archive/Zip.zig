//! Streaming ZIP64 with bounded working space. Patch each local header after
//! compression so readers need neither a data descriptor nor a second pass.
const Zip = @This();
const std = @import("std");
const flate = std.compress.flate;
const Writer = std.Io.Writer;
const File = std.Io.File;
const Runs = @import("../daemon/Runs.zig");
const Crc = struct {
    runs: ?*Runs = null,
    canceled: bool = false,
    crc: std.hash.Crc32 = .init(),
    size: u64 = 0,
    pub fn update(self: *Crc, bytes: []const u8) void {
        if (self.runs) |runs| runs.waitForIdle() catch {
            self.canceled = true;
            return;
        };
        self.size += bytes.len;
        self.crc.update(bytes);
    }
};
const Entry = struct { name: []const u8, start: u64, raw: u64, compressed: u64, crc: u32 };
const max = std.math.maxInt(u32);
a: std.mem.Allocator,
file: *File.Writer,
entries: std.ArrayList(Entry) = .empty,
compressor: *flate.Compress,
window: []u8,

pub fn init(a: std.mem.Allocator, file: *File.Writer) !Zip {
    const compressor = try a.create(flate.Compress);
    errdefer a.destroy(compressor);
    return .{ .a = a, .file = file, .compressor = compressor, .window = try a.alloc(u8, flate.max_window_len) };
}
pub fn deinit(self: *Zip) void {
    self.a.destroy(self.compressor);
    self.a.free(self.window);
    self.entries.deinit(self.a);
}
fn put(w: *Writer, comptime T: type, values: []const T) !void {
    for (values) |v| try w.writeInt(T, v, .little);
}
fn header(w: *Writer, e: Entry, central: bool) !void {
    if (central) {
        try w.writeAll(&std.zip.central_file_header_sig);
        try w.writeInt(u16, 45, .little);
    } else try w.writeAll(&std.zip.local_file_header_sig);
    try put(w, u16, &.{ 45, 0x800, 8, 0, 33 });
    try put(w, u32, &.{ e.crc, max, max });
    const extra: u16 = if (central) 24 else 16;
    try put(w, u16, &.{ @intCast(e.name.len), 4 + extra });
    if (central) {
        try put(w, u16, &.{ 0, 0, 0 });
        try put(w, u32, &.{ 0, max });
    }
    try w.writeAll(e.name);
    try put(w, u16, &.{ 1, extra });
    try put(w, u64, &.{ e.raw, e.compressed });
    if (central) try w.writeInt(u64, e.start, .little);
}
/// Entry names must outlive finish(). A producer writes directly to the encoder.
pub fn add(self: *Zip, name: []const u8, source: anytype) !void {
    if (name.len > 65535) return error.NameTooLong;
    const w = &self.file.interface;
    var e: Entry = .{ .name = name, .start = self.file.logicalPos(), .raw = 0, .compressed = 0, .crc = 0 };
    try header(w, e, false);
    const data = self.file.logicalPos();
    self.compressor.* = try flate.Compress.init(w, self.window, .raw, .level_4);
    var buffer: [16384]u8 = undefined;
    var checked = self.compressor.writer.hashed(Crc{}, &buffer);
    try source.write(&checked.writer);
    try checked.writer.flush();
    try self.compressor.finish();
    const end = self.file.logicalPos();
    e.raw = checked.hasher.size;
    e.crc = checked.hasher.crc.final();
    e.compressed = end - data;
    try self.file.seekTo(e.start);
    try header(w, e, false);
    try self.file.seekTo(end);
    try self.entries.append(self.a, e);
}
pub fn finish(self: *Zip) !void {
    const w = &self.file.interface;
    const offset = self.file.logicalPos();
    for (self.entries.items) |e| try header(w, e, true);
    const pos = self.file.logicalPos();
    const n = self.entries.items.len;
    try w.writeAll(&std.zip.end_record64_sig);
    try w.writeInt(u64, 44, .little);
    try put(w, u16, &.{ 45, 45 });
    try put(w, u32, &.{ 0, 0 });
    try put(w, u64, &.{ n, n, pos - offset, offset });
    try w.writeAll(&std.zip.end_locator64_sig);
    try w.writeInt(u32, 0, .little);
    try w.writeInt(u64, pos, .little);
    try w.writeInt(u32, 1, .little);
    try w.writeAll(&std.zip.end_record_sig);
    try put(w, u16, &.{ 0, 0, 65535, 65535 });
    try put(w, u32, &.{ max, max });
    try w.writeInt(u16, 0, .little);
    try self.file.flush();
}

pub fn verify(file: File, io: std.Io) !void {
    return verifyIdle(file, io, null);
}
pub fn verifyIdle(file: File, io: std.Io, runs: ?*Runs) !void {
    var buf: [16384]u8 = undefined;
    var reader = file.reader(io, &buf);
    var iter = try std.zip.Iterator.init(&reader);
    var total: usize = 0;
    while (try iter.next()) |entry| {
        var scratch: [16384]u8 = undefined;
        var h: Writer.Hashing(Crc) = .initHasher(.{}, &scratch);
        h.hasher.runs = runs;
        try entry.extractTo(&reader, &h.writer);
        try h.writer.flush();
        if (h.hasher.canceled) return error.Canceled;
        if (h.hasher.crc.final() != entry.crc32 or h.hasher.size != entry.uncompressed_size) return error.InvalidArchive;
        total += 1;
    }
    if (total == 0) return error.EmptyArchive;
}
test "ZIP64 roundtrip streams multiple blocks and rejects damaged data" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "run.zip", .{ .read = true });
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    var writer = file.writer(io, &buffer);
    var zip = try init(std.testing.allocator, &writer);
    defer zip.deinit();
    const Input = struct {
        pub fn write(_: @This(), w: *Writer) !void {
            for (0..20000) |_| try w.writeAll("voltage,current\n");
        }
    };
    try zip.add("run/data.csv", Input{});
    try zip.add("run/second.csv", Input{});
    try zip.finish();
    try verify(file, io);
    var reader = file.reader(io, &buffer);
    try std.zip.extract(tmp.dir, &reader, .{});
    try std.testing.expectEqual(320000, (try tmp.dir.statFile(io, "run/data.csv", .{})).size);
    try file.writePositionalAll(io, &.{ 0xff, 0xff }, 62);
    if (verify(file, io)) return error.CorruptionUndetected else |_| {}
}
