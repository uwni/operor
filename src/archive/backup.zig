//! Copy to an existing mounted directory. Never create a missing mount or
//! overwrite a previous backup. Compare every byte before publishing.
const std = @import("std");
const Runs = @import("../daemon/Runs.zig");
const File = std.Io.File;
pub const State = enum(u8) { off, pending, copying, verified, failed };
pub const limit = 3;

fn idle(runs: *Runs) !void {
    try runs.waitForIdle();
}
fn compare(runs: *Runs, source: File, dest: File) !void {
    const n = try source.length(runs.io);
    if (try dest.length(runs.io) != n) return error.BackupMismatch;
    var left: [32768]u8 = undefined;
    var right: [32768]u8 = undefined;
    var pos: u64 = 0;
    while (pos < n) {
        try idle(runs);
        const count = @min(left.len, n - pos);
        if (try source.readPositionalAll(runs.io, left[0..count], pos) != count or try dest.readPositionalAll(runs.io, right[0..count], pos) != count or !std.mem.eql(u8, left[0..count], right[0..count])) return error.BackupMismatch;
        pos += count;
    }
}
pub fn copy(runs: *Runs, target: []const u8, name: []const u8) !void {
    const io = runs.io;
    const dir = try std.Io.Dir.cwd().openDir(io, target, .{});
    defer dir.close(io);
    const root = try runs.dir.realPathFileAlloc(io, ".", runs.gpa);
    defer runs.gpa.free(root);
    const dest = try dir.realPathFileAlloc(io, ".", runs.gpa);
    defer runs.gpa.free(dest);
    if (std.mem.eql(u8, root, dest) or (std.mem.startsWith(u8, dest, root) and dest[root.len] == std.Io.Dir.path.sep)) return error.NotIndependent;
    const source = try runs.dir.openFile(io, name, .{});
    defer source.close(io);
    if (dir.openFile(io, name, .{})) |existing| {
        defer existing.close(io);
        return compare(runs, source, existing);
    } else |err| if (err != error.FileNotFound) return err;
    const tmp = try runs.gpa.print(".{s}.{d}.operor-part", .{ name, std.Io.Clock.real.now(io).toNanoseconds() });
    defer runs.gpa.free(tmp);
    const file = try dir.createFile(io, tmp, .{ .exclusive = true, .read = true });
    errdefer dir.deleteFile(io, tmp) catch {};
    {
        defer file.close(io);
        var buf: [65536]u8 = undefined;
        const n = try source.length(io);
        var offset: u64 = 0;
        while (offset < n) {
            try idle(runs);
            const count = try source.readPositionalAll(io, buf[0..@min(buf.len, n - offset)], offset);
            if (count == 0) return error.TruncatedSource;
            try file.writePositionalAll(io, buf[0..count], offset);
            offset += count;
        }
        try file.sync(io);
        try compare(runs, source, file);
    }
    try dir.renamePreserve(tmp, dir, name, io);
}
