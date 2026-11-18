//! The runs operord has started, by ID, oldest first. A run stays here after
//! it has finished, until a client removes it or operord exits.
const Runs = @This();

const std = @import("std");
const protocol = @import("protocol");
const Run = @import("../executor/Run.zig");
const EventLog = @import("EventLog.zig");

gpa: std.mem.Allocator,
io: std.Io,
mutex: std.Io.Mutex = .init,
records: std.StringArrayHashMapUnmanaged(*Record) = .empty,
/// Number of runs started so far; numbers the IDs.
started: u64 = 0,

/// A run with its event log. Reference-counted: `Runs` holds one reference
/// while the run is listed, and every user takes its own with `acquire`.
pub const Record = struct {
    gpa: std.mem.Allocator,
    /// UTC start time and a number that counts up, e.g. "20261118-153012-1".
    id: []u8,
    refs: std.atomic.Value(u32) = .init(1),
    run: *Run,
    log: *EventLog,
    adapter_dir: []u8,
    recipe: []u8,
    dry_run: bool,
    /// Milliseconds since the Unix epoch.
    created_at: i64,

    pub fn acquire(record: *Record) *Record {
        _ = record.refs.fetchAdd(1, .monotonic);
        return record;
    }

    /// Drops a reference. The last one cancels the run if it is still
    /// running, waits for it to stop, and frees it.
    pub fn release(record: *Record) void {
        if (record.refs.fetchSub(1, .acq_rel) != 1) return;
        record.run.deinit();
        record.log.deinit();
        record.gpa.destroy(record.log);
        record.gpa.free(record.id);
        record.gpa.free(record.adapter_dir);
        record.gpa.free(record.recipe);
        record.gpa.destroy(record);
    }

    /// Describes the run. Strings point into the record.
    pub fn info(record: *Record) protocol.api.RunInfo {
        record.log.mutex.lockUncancelable(record.log.io);
        defer record.log.mutex.unlock(record.log.io);
        return .{
            .id = record.id,
            .status = record.run.status(),
            .adapter_dir = record.adapter_dir,
            .recipe = record.recipe,
            .dry_run = record.dry_run,
            .created_at = record.created_at,
            .finished_at = record.log.finished_at,
            .err = if (record.log.final) |state| state.err else null,
        };
    }

    /// `info` with its strings copied into `arena`.
    pub fn infoAlloc(record: *Record, arena: std.mem.Allocator) !protocol.api.RunInfo {
        var run_info = record.info();
        run_info.id = try arena.dupe(u8, run_info.id);
        run_info.adapter_dir = try arena.dupe(u8, run_info.adapter_dir);
        run_info.recipe = try arena.dupe(u8, run_info.recipe);
        if (run_info.err) |err| run_info.err = try arena.dupe(u8, err);
        return run_info;
    }

    pub fn isFinished(record: *Record) bool {
        return record.run.status().isFinal();
    }
};

pub fn init(gpa: std.mem.Allocator, io: std.Io) Runs {
    return .{ .gpa = gpa, .io = io };
}

/// Cancels the runs that are still running, waits for them and frees every
/// run nobody else holds.
pub fn deinit(runs: *Runs) void {
    runs.cancelAll();
    for (runs.records.values()) |record| record.release();
    runs.records.deinit(runs.gpa);
    runs.* = undefined;
}

/// Lists a prepared run under a new ID and takes ownership of `run` and
/// `log`, which must be the run's sink. Returns the record with a reference
/// for the caller.
pub fn add(runs: *Runs, run: *Run, log: *EventLog, spec: protocol.api.run_start.Params) !*Record {
    const record = try runs.gpa.create(Record);
    errdefer runs.gpa.destroy(record);
    const adapter_dir = try runs.gpa.dupe(u8, spec.adapter_dir);
    errdefer runs.gpa.free(adapter_dir);
    const recipe = try runs.gpa.dupe(u8, spec.recipe);
    errdefer runs.gpa.free(recipe);
    const created_at = std.Io.Clock.real.now(runs.io).toMilliseconds();

    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    try runs.records.ensureUnusedCapacity(runs.gpa, 1);
    const id = try formatId(runs.gpa, created_at, runs.started + 1);
    runs.started += 1;
    record.* = .{
        .gpa = runs.gpa,
        .id = id,
        .run = run,
        .log = log,
        .adapter_dir = adapter_dir,
        .recipe = recipe,
        .dry_run = spec.dry_run,
        .created_at = created_at,
    };
    runs.records.putAssumeCapacityNoClobber(id, record);
    return record.acquire();
}

/// Returns the run with a reference for the caller, or null.
pub fn get(runs: *Runs, id: []const u8) ?*Record {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    const record = runs.records.get(id) orelse return null;
    return record.acquire();
}

/// Stops listing a finished run. It is freed once nobody holds it.
pub fn remove(runs: *Runs, id: []const u8) error{ RunNotFound, RunActive }!void {
    const record = record: {
        runs.mutex.lockUncancelable(runs.io);
        defer runs.mutex.unlock(runs.io);
        const record = runs.records.get(id) orelse return error.RunNotFound;
        if (!record.isFinished()) return error.RunActive;
        _ = runs.records.orderedRemove(id);
        break :record record;
    };
    record.release();
}

/// Describes every run, oldest first. Strings are copied into `arena`.
pub fn list(runs: *Runs, arena: std.mem.Allocator) ![]protocol.api.RunInfo {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    const infos = try arena.alloc(protocol.api.RunInfo, runs.records.count());
    for (runs.records.values(), infos) |record, *out| out.* = try record.infoAlloc(arena);
    return infos;
}

/// Asks every run that is still running to stop.
pub fn cancelAll(runs: *Runs) void {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    for (runs.records.values()) |record| record.run.cancel();
}

/// Number of runs that have not finished.
pub fn activeCount(runs: *Runs) usize {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    var active: usize = 0;
    for (runs.records.values()) |record| {
        if (!record.isFinished()) active += 1;
    }
    return active;
}

fn formatId(allocator: std.mem.Allocator, created_at: i64, number: u64) ![]u8 {
    const seconds: std.time.epoch.EpochSeconds = .{ .secs = @intCast(@divFloor(created_at, std.time.ms_per_s)) };
    const year_day = seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = seconds.getDaySeconds();
    return std.fmt.allocPrint(allocator, "{d:0>4}{d:0>2}{d:0>2}-{d:0>2}{d:0>2}{d:0>2}-{d}", .{
        year_day.year,
        month_day.month.numeric(),
        month_day.day_index + 1,
        day_seconds.getHoursIntoDay(),
        day_seconds.getMinutesIntoHour(),
        day_seconds.getSecondsIntoMinute(),
        number,
    });
}

test "run IDs are the UTC start time and a counter" {
    const gpa = std.testing.allocator;
    // 2026-11-18 15:30:12.345 UTC
    const id = try formatId(gpa, 1_795_015_812_345, 7);
    defer gpa.free(id);
    try std.testing.expectEqualStrings("20261118-153012-7", id);
}
