//! Validate a run bundle before releasing the expanded copy. Reject unknown
//! local files rather than silently discarding them on archive.
const std = @import("std");
const Bundle = @import("Bundle.zig");
const protocol = @import("protocol");
const Zip = @import("Zip.zig");
const Runs = @import("../daemon/Runs.zig");
const Result = protocol.api.run_get.Result;
const Allocator = std.mem.Allocator;

pub fn manifest(a: Allocator, io: std.Io, file: std.Io.File, id: []const u8) ![]const u8 {
    var buf: [8192]u8 = undefined;
    var reader = file.reader(io, &buf);
    var iter = try std.zip.Iterator.init(&reader);
    var names: [4096]u8 = undefined;
    const expected = try a.print("{s}/run.json", .{id});
    while (try iter.next()) |e| {
        if (!std.mem.eql(u8, try e.getFilename(&reader, &names, .{}), expected)) continue;
        if (e.uncompressed_size > protocol.rpc.max_message_len) return error.ManifestTooLarge;
        var out: std.Io.Writer.Allocating = .init(a);
        try e.extractTo(&reader, &out.writer);
        if (std.hash.Crc32.hash(out.written()) != e.crc32) return error.InvalidArchive;
        return out.written();
    }
    return error.MissingManifest;
}

fn validate(runs: *Runs, a: Allocator, file: std.Io.File, meta: Result, local: bool) !void {
    const io = runs.io;
    const id = meta.run.id;
    try Zip.verifyIdle(file, io, runs);
    const prefix = try a.print("{s}/", .{id});
    var buf: [8192]u8 = undefined;
    var reader = file.reader(io, &buf);
    var iter = try std.zip.Iterator.init(&reader);
    var members: std.StringHashMapUnmanaged(u32) = .empty;
    while (try iter.next()) |entry| {
        const name = try entry.getFilename(&reader, try a.alloc(u8, entry.filename_len), .{});
        const path = std.mem.cutPrefix(u8, name, prefix) orelse return error.WrongRunId;
        if (path.len == 0 or std.mem.findScalar(u8, path, ':') != null) return error.InvalidMember;
        const gop = try members.getOrPut(a, path);
        if (gop.found_existing) return error.DuplicateMember;
        gop.value_ptr.* = entry.crc32;
    }
    for ([_][]const u8{ "run.json", "events.jsonl", "log.txt" }) |key| if (!members.contains(key)) return error.IncompleteArchive;
    for (meta.files) |key| if (!members.contains(key)) return error.IncompleteArchive;
    if (meta.database_file != null and !members.contains("run.sqlite")) return error.IncompleteArchive;
    if (meta.data_file != null or meta.database_file != null) {
        const csv = if (meta.data_file) |path| std.Io.Dir.path.basename(path) else "data.csv";
        if (!members.contains(try a.print("data/{s}", .{csv}))) return error.IncompleteArchive;
    }
    if (!local) return;
    const dir = try runs.dir.openDir(io, id, .{ .iterate = true });
    defer dir.close(io);
    var walker = try dir.walk(a);
    defer walker.deinit();
    while (try walker.next(io)) |e| {
        if (e.kind == .directory) continue;
        if (e.kind != .file) return error.UnknownFile;
        const path = try a.dupe(u8, e.path);
        std.mem.replaceScalar(u8, path, '\\', '/');
        const expected = members.get(path) orelse return error.UnarchivedFile;
        const f = try e.dir.openFile(io, e.basename, .{});
        defer f.close(io);
        var hash = std.hash.Crc32.init();
        var offset: u64 = 0;
        while (true) {
            if (runs.activeCount() != 0) return error.RunActive;
            const n = try f.readPositionalAll(io, &buf, offset);
            if (n == 0) break;
            hash.update(buf[0..n]);
            offset += n;
        }
        if (hash.final() != expected) return error.ChangedFile;
    }
}
pub fn transition(runs: *Runs, meta: Result, archive: bool) !void {
    var arena = std.heap.ArenaAllocator.init(runs.gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const io = runs.io;
    const id = meta.run.id;
    const path = try a.print(Bundle.name_format, .{id});
    const f = try runs.dir.openFile(io, path, .{});
    defer f.close(io);
    try validate(runs, a, f, meta, archive);
    if (runs.activeCount() != 0) return error.RunActive;
    if (archive) {
        const retired = try a.print(".{s}.retired", .{id});
        try runs.dir.renamePreserve(id, runs.dir, retired, io);
        runs.dir.deleteTree(io, retired) catch |err| std.log.warn("cannot remove retired directory {s}: {t}", .{ retired, err });
    } else {
        const tmp = try a.print(".{s}.{d}.restore", .{ id, std.Io.Clock.real.now(io).toNanoseconds() });
        try runs.dir.createDir(io, tmp, .default_dir);
        defer runs.dir.deleteTree(io, tmp) catch {};
        const dir = try runs.dir.openDir(io, tmp, .{});
        defer dir.close(io);
        var buf: [16384]u8 = undefined;
        var reader = f.reader(io, &buf);
        try std.zip.extract(dir, &reader, .{});
        try dir.renamePreserve(id, runs.dir, id, io);
    }
}
