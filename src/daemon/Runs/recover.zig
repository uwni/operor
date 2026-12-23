//! Rebuild the inventory from active manifests first, then ZIP-only runs.
const std = @import("std");
const Bundle = @import("../../archive/Bundle.zig");
const Runs = @import("../Runs.zig");
const Record = @import("Record.zig");
const EventLog = @import("../EventLog.zig");
const protocol = @import("protocol");
const serde = @import("serde");
const stored = @import("../stored.zig");
const api = protocol.api;
const interrupted_err = Runs.interrupted_err;

pub fn load(runs: *Runs) !void {
    var iter = runs.dir.iterate();
    while (try iter.next(runs.io)) |entry| {
        if (entry.kind != .directory or entry.name[0] == '.') continue;
        loadRecord(runs, entry.name, false) catch |err| switch (err) {
            error.OutOfMemory => |e| return e,
            // A missing manifest does not prove there are no measurements to recover.
            error.NotStarted => {},
            else => std.log.warn("ignoring the record of run {s}: {t}", .{ entry.name, err }),
        };
    }
    var zips = runs.dir.iterate();
    while (try zips.next(runs.io)) |e| {
        if (e.kind != .file) continue;
        const id = std.mem.cutSuffix(u8, e.name, Bundle.suffix) orelse continue;
        if (id.len == 0 or id[0] == '.' or runs.records.contains(id)) continue;
        loadRecord(runs, id, true) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => std.log.warn("skipping archive {s}: {t}", .{ id, err }),
        };
    }
    if (runs.catalog) |c| try c.prune();
    // Directories are listed in no particular order.
    runs.records.sort(struct {
        records: []const *Record,

        pub fn lessThan(ctx: @This(), a: usize, b: usize) bool {
            const x = ctx.records[a];
            const y = ctx.records[b];
            if (x.created_at != y.created_at) return x.created_at < y.created_at;
            return std.mem.lessThan(u8, x.id, y.id);
        }
    }{ .records = runs.records.values() });
}

/// Lists the run recorded in directory `name`, with what an older operord's
/// record lacks filled in (`stored.zig`). A run that was in progress when
/// its operord stopped is recorded as failed, as of when its log was last
/// written.
fn loadRecord(runs: *Runs, name: []const u8, archived: bool) !void {
    const io = runs.io;
    var arena_state: std.heap.ArenaAllocator = .init(runs.gpa);
    errdefer arena_state.deinit();
    const arena = arena_state.allocator();

    var stat: ?std.Io.File.Stat = null;
    const json = if (archived) blk: {
        const file = try runs.dir.openFile(io, try arena.print(Bundle.name_format, .{name}), .{});
        defer file.close(io);
        stat = try file.stat(io);
        if (runs.catalog) |c| if (try c.archived(arena, name, stat.?)) |cached| break :blk cached;
        break :blk try @import("../../archive/restore.zig").manifest(arena, io, file, name);
    } else runs.dir.readFileAlloc(io, try std.Io.Dir.path.join(arena, &.{ name, Record.file_name }), arena, .limited(protocol.rpc.max_message_len)) catch |err| switch (err) {
        error.FileNotFound => return error.NotStarted,
        else => |e| return e,
    };
    var result = try serde.json.fromSliceWithMap(api.run_get.Result, arena, json, stored.map);
    if (!std.mem.eql(u8, result.run.id, name)) return error.WrongRunId;
    result.run.archived = archived;
    if (archived and !result.run.status.isFinal()) return error.IncompleteArchive;
    const stopped_at: ?i64 = if (result.run.status.isFinal()) null else stopped_at: {
        const events = try runs.dir.statFile(io, try std.Io.Dir.path.join(arena, &.{ name, EventLog.file_name }), .{});
        break :stopped_at events.mtime.toMilliseconds();
    };

    const log = try runs.gpa.create(EventLog);
    errdefer runs.gpa.destroy(log);
    log.* = if (archived) .init(runs.gpa, io) else try .open(runs.gpa, io, runs.dir, name);
    errdefer log.deinit();
    if (stopped_at) |at| {
        log.end(.{ .status = .failed, .err = interrupted_err }, at);
        result.run.status = .failed;
        result.run.err = interrupted_err;
        result.run.finished_at = at;
        try Record.writeFile(io, runs.dir, name, result);
        if (result.database_file != null) if (runs.store) |store| {
            store.finishRun(&.{
                .run_id = name,
                .status = .failed,
                .finished_at_ms = at,
                .err = interrupted_err,
            });
        };
        std.log.info("run {s} was in progress when operord stopped; recorded it as failed", .{name});
    } else {
        log.restoreEnd(.{ .status = result.run.status, .err = result.run.err }, result.run.finished_at orelse result.run.created_at, result.summary);
    }

    if (runs.catalog) |c| try c.put(result, stat);
    const record = try runs.gpa.create(Record);
    errdefer runs.gpa.destroy(record);
    try runs.records.ensureUnusedCapacity(runs.gpa, 1);
    // Nothing fails from here on, so the arena can move into the record.
    record.* = .{
        .gpa = runs.gpa,
        .io = io,
        .arena = arena_state,
        .id = result.run.id,
        .adapter_dir = result.run.adapter_dir,
        .recipe = result.run.recipe,
        .dry_run = result.run.dry_run,
        .owner = result.run.owner,
        .note = result.run.note,
        .archived = result.run.archived,
        .files = result.files,
        .created_at = result.run.created_at,
        .run = null,
        .log = log,
        .ended = .is_set,
        .pack = .init(if (archived) .ready else .pending),
        .final_result = result,
    };
    runs.records.putAssumeCapacityNoClobber(record.id, record);
}
