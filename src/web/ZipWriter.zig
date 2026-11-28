//! Minimal in-memory ZIP archive writer using raw Deflate
//! (`std.compress.flate.Compress`) with automatic fallback to Store (method 0)
//! when compression does not reduce size.
const ZipWriter = @This();

const std = @import("std");
const flate = std.compress.flate;

const local_header_sig: u32 = 0x04034b50;
const central_header_sig: u32 = 0x02014b50;
const eocd_sig: u32 = 0x06054b50;
const method_store: u16 = 0;
const method_deflate: u16 = 8;
const utf8_flag: u16 = 1 << 11;
const version_needed: u16 = 20;

const Entry = struct {
    name: []u8,
    crc32: u32,
    compressed_size: u32,
    uncompressed_size: u32,
    method: u16,
    local_offset: u32,
};

allocator: std.mem.Allocator,
out: std.Io.Writer.Allocating,
entries: std.ArrayList(Entry) = .empty,
/// Reusable heap-allocated Deflate state (~224 KiB) and sliding window (64 KiB).
compressor: *flate.Compress,
window: []u8,

pub fn init(allocator: std.mem.Allocator) !ZipWriter {
    const compressor = try allocator.create(flate.Compress);
    errdefer allocator.destroy(compressor);
    const window = try allocator.alloc(u8, flate.max_window_len);
    errdefer allocator.free(window);
    return .{
        .allocator = allocator,
        .out = .init(allocator),
        .compressor = compressor,
        .window = window,
    };
}

pub fn deinit(self: *ZipWriter) void {
    for (self.entries.items) |entry| self.allocator.free(entry.name);
    self.entries.deinit(self.allocator);
    self.out.deinit();
    self.allocator.free(self.window);
    self.allocator.destroy(self.compressor);
    self.* = undefined;
}

/// Appends one file entry named `name` (UTF-8, forward-slash path) with `data`.
pub fn addFile(self: *ZipWriter, name: []const u8, data: []const u8) !void {
    if (name.len > std.math.maxInt(u16)) return error.NameTooLong;
    if (data.len > std.math.maxInt(u32)) return error.FileTooLarge;

    const crc = std.hash.Crc32.hash(data);

    var deflated: std.Io.Writer.Allocating = .init(self.allocator);
    defer deflated.deinit();

    var method: u16 = method_store;
    var payload: []const u8 = data;
    if (data.len >= 32) {
        try deflated.ensureUnusedCapacity(64);
        self.compressor.* = try flate.Compress.init(&deflated.writer, self.window, .raw, .level_4);
        try self.compressor.writer.writeAll(data);
        try self.compressor.finish();
        if (deflated.written().len < data.len) {
            method = method_deflate;
            payload = deflated.written();
        }
    }

    const local_offset: u32 = std.math.cast(u32, self.out.written().len) orelse return error.ArchiveTooLarge;
    const w = &self.out.writer;
    try w.writeInt(u32, local_header_sig, .little);
    try w.writeInt(u16, version_needed, .little);
    try w.writeInt(u16, utf8_flag, .little);
    try w.writeInt(u16, method, .little);
    try w.writeInt(u16, 0, .little); // mod time
    try w.writeInt(u16, 0x0021, .little); // mod date (1980-01-01)
    try w.writeInt(u32, crc, .little);
    try w.writeInt(u32, @intCast(payload.len), .little);
    try w.writeInt(u32, @intCast(data.len), .little);
    try w.writeInt(u16, @intCast(name.len), .little);
    try w.writeInt(u16, 0, .little); // extra len
    try w.writeAll(name);
    try w.writeAll(payload);

    try self.entries.append(self.allocator, .{
        .name = try self.allocator.dupe(u8, name),
        .crc32 = crc,
        .compressed_size = @intCast(payload.len),
        .uncompressed_size = @intCast(data.len),
        .method = method,
        .local_offset = local_offset,
    });
}

/// Writes the central directory and end-of-central-directory record, returning
/// the complete ZIP bytes owned by `self.allocator`.
pub fn finish(self: *ZipWriter) ![]u8 {
    if (self.entries.items.len > std.math.maxInt(u16)) return error.TooManyEntries;
    const cd_offset: u32 = std.math.cast(u32, self.out.written().len) orelse return error.ArchiveTooLarge;
    const w = &self.out.writer;

    for (self.entries.items) |entry| {
        try w.writeInt(u32, central_header_sig, .little);
        try w.writeInt(u16, version_needed, .little); // version made by
        try w.writeInt(u16, version_needed, .little); // version needed
        try w.writeInt(u16, utf8_flag, .little);
        try w.writeInt(u16, entry.method, .little);
        try w.writeInt(u16, 0, .little); // mod time
        try w.writeInt(u16, 0x0021, .little); // mod date
        try w.writeInt(u32, entry.crc32, .little);
        try w.writeInt(u32, entry.compressed_size, .little);
        try w.writeInt(u32, entry.uncompressed_size, .little);
        try w.writeInt(u16, @intCast(entry.name.len), .little);
        try w.writeInt(u16, 0, .little); // extra len
        try w.writeInt(u16, 0, .little); // comment len
        try w.writeInt(u16, 0, .little); // disk number start
        try w.writeInt(u16, 0, .little); // internal file attributes
        try w.writeInt(u32, 0, .little); // external file attributes
        try w.writeInt(u32, entry.local_offset, .little);
        try w.writeAll(entry.name);
    }

    const cd_size: u32 = std.math.cast(u32, self.out.written().len - cd_offset) orelse return error.ArchiveTooLarge;
    const count: u16 = @intCast(self.entries.items.len);
    try w.writeInt(u32, eocd_sig, .little);
    try w.writeInt(u16, 0, .little); // disk number
    try w.writeInt(u16, 0, .little); // cd start disk
    try w.writeInt(u16, count, .little);
    try w.writeInt(u16, count, .little);
    try w.writeInt(u32, cd_size, .little);
    try w.writeInt(u32, cd_offset, .little);
    try w.writeInt(u16, 0, .little); // comment len

    return self.out.toOwnedSlice();
}

test "ZipWriter produces valid archives readable by std.zip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;

    var zw: ZipWriter = try .init(gpa);
    defer zw.deinit();

    var repeated_buf: std.Io.Writer.Allocating = .init(gpa);
    defer repeated_buf.deinit();
    for (0..200) |_| try repeated_buf.writer.writeAll("voltage,current\n");
    const repeated = repeated_buf.written();
    try zw.addFile("run1/tiny.txt", "hi");
    try zw.addFile("run1/data/sweep.csv", repeated);
    const bytes = try zw.finish();
    defer gpa.free(bytes);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "bundle.zip", .data = bytes });
    var file = try tmp.dir.openFile(io, "bundle.zip", .{});
    defer file.close(io);
    var read_buf: [4096]u8 = undefined;
    var reader = file.reader(io, &read_buf);
    try std.zip.extract(tmp.dir, &reader, .{});

    const tiny = try tmp.dir.readFileAlloc(io, "run1/tiny.txt", gpa, .limited(64));
    defer gpa.free(tiny);
    try std.testing.expectEqualStrings("hi", tiny);

    const csv = try tmp.dir.readFileAlloc(io, "run1/data/sweep.csv", gpa, .limited(16384));
    defer gpa.free(csv);
    try std.testing.expectEqualStrings(repeated, csv);
}
