//! One idle worker serves all archive requests, including jobs rediscovered
//! from completed run directories on restart. Never wait on it from a sampler.
const std = @import("std");
const Runs = @import("../Runs.zig");
const Record = @import("Record.zig");
const Backup = @import("../../archive/backup.zig");
const Bundle = @import("../../archive/Bundle.zig");

pub const State = enum(u8) { pending, building, ready, failed };
pub fn worker(runs: *Runs) void {
    while (true) {
        runs.io.checkCancel() catch return;
        const record = next(runs) orelse {
            runs.io.sleep(.fromMilliseconds(150), .awake) catch return;
            continue;
        };
        defer record.release();
        defer runs.changed(record.id);
        process(runs, record) catch |err| {
            if (err == error.Canceled) return;
            record.pack.store(.failed, .release);
            std.log.warn("cannot package {s}: {t}", .{ record.id, err });
        };
    }
}
fn next(runs: *Runs) ?*Record {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    var found: ?*Record = null;
    for (runs.records.values()) |record| {
        if (!record.hasEnded()) return null;
        if ((record.pack.load(.acquire) == .pending or (record.pack.load(.acquire) == .ready and record.backup.load(.acquire) == .pending)) and found == null) found = record;
    }
    return if (found) |r| r.acquire() else null;
}
fn process(runs: *Runs, record: *Record) !void {
    try record.storage.lock(runs.io);
    defer record.storage.unlock(runs.io);
    if (record.removed) return;
    const final = record.finalResult() orelse return error.NoManifest;
    try runs.waitForIdle();
    record.pack.store(.building, .release);
    const name = try runs.gpa.print(Bundle.name_format, .{record.id});
    defer runs.gpa.free(name);
    if (runs.dir.statFile(runs.io, name, .{})) |stat| {
        if (stat.kind != .file) return error.InvalidArchive;
    } else |err| switch (err) {
        error.FileNotFound => {
            // Retry a failed final manifest write before publishing a ZIP.
            if (!final.run.status.isFinal() or final.run.archived) return error.IncompleteArchive;
            try Record.writeFile(runs.io, runs.dir, record.id, final);
            try Bundle.create(runs, final);
        },
        else => return err,
    }
    record.pack.store(.ready, .release);
    if (runs.backup_dir) |target| {
        if (record.backup.load(.acquire) != .pending) return;
        record.backup.store(.copying, .release);
        runs.changed(record.id);
        backup(runs, record, target, name) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            record.backup.store(.failed, .release);
            std.log.warn("backup failed for {s}: {t}", .{ record.id, err });
            return;
        };
        record.backup.store(.verified, .release);
    }
}
fn backup(runs: *Runs, record: *Record, target: []const u8, name: []const u8) !void {
    const catalog = runs.catalog.?;
    var count = try catalog.attempts(record.id);
    while (count < Backup.limit) {
        Backup.copy(runs, target, name) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            count += 1;
            try catalog.setAttempts(record.id, count);
            if (count == Backup.limit) return err;
            try runs.io.sleep(.fromSeconds(1), .awake);
            continue;
        };
        try catalog.setAttempts(record.id, 0);
        return;
    }
    return error.RetryLimit;
}
test {
    _ = @import("../../archive/Bundle.zig");
}

test "idle worker packages a complete run without an HTTP request" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var activity: @import("../Activity.zig") = .{};
    var backup_root = std.testing.tmpDir(.{});
    defer backup_root.cleanup();
    const destination = try backup_root.dir.realPathFileAlloc(io, ".", a);
    defer a.free(destination);
    try tmp.dir.createDirPath(io, "r1/recipe");
    try tmp.dir.writeFile(io, .{ .sub_path = "r1/recipe/test.yaml", .data = "tasks: []" });
    try tmp.dir.writeFile(io, .{ .sub_path = "r1/events.jsonl", .data = "" });
    const api = @import("protocol").api;
    const json = try @import("serde").json.toSlice(a, api.run_get.Result{
        .run = .{ .id = "r1", .status = .finished, .adapter_dir = ".", .recipe = "test.yaml", .dry_run = true, .created_at = 1, .finished_at = 2, .err = null },
        .columns = &.{},
        .frame_count = 0,
        .latest_frame = null,
        .summary = null,
        .files = &.{"recipe/test.yaml"},
    });
    defer a.free(json);
    try tmp.dir.writeFile(io, .{ .sub_path = "r1/run.json", .data = json });
    {
        var runs = try Runs.init(a, io, try tmp.dir.openDir(io, ".", .{ .iterate = true }), &activity, null);
        defer runs.deinit();
        const r = next(&runs) orelse return error.MissingJob;
        defer r.release();
        runs.backup_dir = destination;
        r.backup.store(.pending, .release);
        try process(&runs, r);
        try std.testing.expectEqual(Backup.State.verified, r.backup.load(.acquire));
        try std.testing.expectEqual(State.ready, r.pack.load(.acquire));
        try std.testing.expect(next(&runs) == null);
        const zip = try tmp.dir.openFile(io, "r1.zip", .{});
        defer zip.close(io);
        try @import("../../archive/Zip.zig").verify(zip, io);
        try tmp.dir.writeFile(io, .{ .sub_path = "r1/extra", .data = "keep" });
        try std.testing.expectError(error.UnarchivedFile, runs.setArchived("r1", true));
        try tmp.dir.deleteFile(io, "r1/extra");
        try runs.setArchived("r1", true);
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "r1", .{}));
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "index.sqlite", .data = "damaged" });
    var restored = try Runs.init(a, io, try tmp.dir.openDir(io, ".", .{ .iterate = true }), &activity, null);
    defer restored.deinit();
    const existing = restored.get("r1") orelse return error.MissingArchive;
    defer existing.release();
    try std.testing.expect(existing.finalResult().?.run.archived);
    try restored.setArchived("r1", false);
    try std.testing.expect(!existing.finalResult().?.run.archived);
    const recipe = try tmp.dir.readFileAlloc(io, "r1/recipe/test.yaml", a, .limited(1024));
    defer a.free(recipe);
    try std.testing.expectEqualStrings("tasks: []", recipe);
    try restored.remove("r1");
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "r1.zip", .{}));
    _ = try backup_root.dir.statFile(io, "r1.zip", .{});
}
