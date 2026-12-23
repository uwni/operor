//! A run and its record. Reference-counted: `Runs` holds one reference while
//! the run is listed, and every user takes its own with `acquire`.
const Record = @This();

const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Run = @import("../../executor/Run.zig");
const EventLog = @import("../EventLog.zig");

const api = protocol.api;

gpa: std.mem.Allocator,
io: std.Io,
files_lock: std.Io.Mutex = .init,
storage: std.Io.Mutex = .init,
removed: bool = false,
backup: std.atomic.Value(@import("../../archive/backup.zig").State) = .init(.off),
pack: std.atomic.Value(@import("packaging.zig").State) = .init(.pending),
refs: std.atomic.Value(u32) = .init(1),
/// Holds the strings below and `final_result`.
arena: std.heap.ArenaAllocator,
/// UTC millisecond timestamp + 4 hex chars, e.g. "20261127_032055_123_a4f9".
id: []const u8,
adapter_dir: []const u8,
recipe: []const u8,
dry_run: bool,
/// Authenticated user who started the run, if known.
owner: ?[]const u8 = null,
/// Optional human note attached to the run.
note: ?[]const u8 = null,
/// True once archived (hidden from the default list, kept on disk).
archived: bool = false,
/// The files kept in the run's directory (see `snapshot.zig`).
files: []const []const u8,
/// Milliseconds since the Unix epoch.
created_at: i64,
/// The run while this operord runs it; null for a run found on disk.
run: ?*Run,
log: *EventLog,
/// Guards `final_result`.
mutex: std.Io.Mutex = .init,
/// Set once the run has ended and how it ended has been recorded as far
/// as that was possible.
ended: std.Io.Event = .unset,
/// What `run.get` returns once the run has ended, as `run.json` says.
final_result: ?api.run_get.Result = null,

pub fn acquire(record: *Record) *Record {
    _ = record.refs.fetchAdd(1, .monotonic);
    return record;
}

/// Drops a reference. The last one cancels the run if it is still
/// running, waits for it to stop, and frees it.
pub fn release(record: *Record) void {
    if (record.refs.fetchSub(1, .acq_rel) != 1) return;
    if (record.run) |run| run.deinit();
    record.log.deinit();
    record.gpa.destroy(record.log);
    record.arena.deinit();
    record.gpa.destroy(record);
}

pub fn hasEnded(record: *Record) bool {
    return record.ended.isSet();
}

/// The run no longer executes: its final state is logged. How it ended
/// may still be being recorded, which takes a moment.
pub fn hasStopped(record: *Record) bool {
    const log = record.log;
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    return log.final != null;
}

/// Describes the run, with strings copied into `arena`.
pub fn info(record: *Record, arena: std.mem.Allocator) !api.RunInfo {
    if (record.finalResult()) |final| {
        var output = try protocol.value.clone(api.RunInfo, arena, final.run);
        if (final.summary) |summary| output.missing_frames = summary.frame_buffer_overflows;
        if (final.run.err) |err| {
            output.storage_incomplete = std.mem.eql(u8, err, "OperordExited") or std.mem.eql(u8, err, "FileSinkFailed") or std.mem.eql(u8, err, "DatabaseWriteFailed");
        }
        output.packaging = try arena.dupe(u8, @tagName(record.pack.load(.acquire)));
        output.backup = try arena.dupe(u8, @tagName(record.backup.load(.acquire)));
        return output;
    }
    return protocol.value.clone(api.RunInfo, arena, record.liveInfo());
}

/// What `run.get` returns, with strings copied into `arena`.
pub fn result(record: *Record, arena: std.mem.Allocator) !api.run_get.Result {
    if (record.finalResult()) |final| return protocol.value.clone(api.run_get.Result, arena, final);
    return record.liveResult(arena);
}

pub fn finalResult(record: *Record) ?api.run_get.Result {
    record.mutex.lockUncancelable(record.io);
    defer record.mutex.unlock(record.io);
    return record.final_result;
}

/// Describes a run this operord runs. Strings point into the record.
pub fn liveInfo(record: *Record) api.RunInfo {
    const log = record.log;
    log.mutex.lockUncancelable(log.io);
    defer log.mutex.unlock(log.io);
    return .{
        .id = record.id,
        // The status changes before the final event is logged; the run
        // has ended once that event is in the log.
        .status = if (log.final) |state| state.status else record.run.?.status(),
        .adapter_dir = record.adapter_dir,
        .recipe = record.recipe,
        .dry_run = record.dry_run,
        .created_at = record.created_at,
        .finished_at = log.finished_at,
        .err = if (log.final) |state| state.err else null,
        .owner = record.owner,
        .note = record.note,
        .archived = record.archived,
    };
}

/// What `run.get` returns for a run this operord runs, in `allocator`,
/// which must be an arena.
pub fn liveResult(record: *Record, allocator: std.mem.Allocator) !api.run_get.Result {
    const run = record.run.?;
    const columns = try protocol.value.clone([]const []const u8, allocator, run.frameColumns());
    const latest = try run.latestFrame(allocator);
    return .{
        .run = try protocol.value.clone(api.RunInfo, allocator, record.liveInfo()),
        .columns = columns,
        .frame_count = run.frameCount(),
        .latest_frame = if (latest) |*frame| try frame.toApi(allocator, columns) else null,
        .summary = record.log.lastSummary(),
        .data_file = try protocol.value.clone(?[]const u8, allocator, run.file_path),
        .database_file = try protocol.value.clone(?[]const u8, allocator, run.databaseFile()),
        .files = try protocol.value.clone([]const []const u8, allocator, record.files),
    };
}

/// Records how the run ended, in memory and in `run.json`.
pub fn recordEnd(record: *Record, dir: std.Io.Dir) !void {
    defer record.ended.set(record.io);
    const final = try record.liveResult(record.arena.allocator());
    {
        record.mutex.lockUncancelable(record.io);
        defer record.mutex.unlock(record.io);
        record.final_result = final;
    }
    try writeFile(record.io, dir, record.id, final);
}

/// The name of a run's record in its directory.
pub const file_name = "run.json";

/// Replaces the `run.json` of run `run_id` in `dir` as a whole, so that it
/// is never seen half-written.
pub fn writeFile(io: std.Io, dir: std.Io.Dir, run_id: []const u8, content: api.run_get.Result) !void {
    var path_buffer: [256]u8 = undefined;
    const sub_path = try std.mem.print(&path_buffer, "{s}" ++ std.Io.Dir.path.sep_str ++ file_name, .{run_id});
    var file = try dir.createFileAtomic(io, sub_path, .{ .replace = true });
    defer file.deinit(io);
    var buffer: [4096]u8 = undefined;
    var writer = file.file.writer(io, &buffer);
    serde.json.toWriter(&writer.interface, content) catch |err| switch (err) {
        error.WriteFailed => return writer.err.?,
        else => |e| return e,
    };
    writer.interface.writeByte('\n') catch return writer.err.?;
    writer.interface.flush() catch return writer.err.?;
    try file.replace(io);
}
