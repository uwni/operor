//! The runs operord knows about, by ID, oldest first: the runs it started
//! and, after a restart, the runs that a previous operord recorded. Each run
//! has a directory in the runs directory that holds its record: `run.json`,
//! which is what `run.get` returns, written when the run starts and again
//! when it ends, and `events.jsonl`, its event log (see `EventLog`). Records
//! stay until a client removes them.
const Runs = @This();

const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const Run = @import("../executor/Run.zig");
const pipeline = @import("../executor/pipeline/root.zig");
const Activity = @import("Activity.zig");
const EventLog = @import("EventLog.zig");

const api = protocol.api;

pub const record_name = "run.json";
/// The error of a run that was still in progress when its operord stopped.
pub const interrupted_err = "OperordExited";

gpa: std.mem.Allocator,
io: std.Io,
/// The runs directory. Owned.
dir: std.Io.Dir,
activity: *Activity,
mutex: std.Io.Mutex = .init,
records: std.StringArrayHashMapUnmanaged(*Record) = .empty,
/// Numbers the IDs of the runs this operord starts.
started: std.atomic.Value(u64) = .init(0),
/// Tasks that wait for runs to end and record how they ended.
watchers: std.Io.Group = .init,
/// Guards `followers` and what they have not taken yet.
followers_mutex: std.Io.Mutex = .init,
/// Broadcast whenever a run changes.
followers_changed: std.Io.Condition = .init,
/// Clients that follow the list of runs (`runs.subscribe`).
followers: std.ArrayList(*Follower) = .empty,

/// A client that follows the list of runs: it learns which runs were added,
/// changed state or were removed since it last looked.
pub const Follower = struct {
    /// IDs of the runs that changed since `nextChanges`. Owned.
    changed: std.StringArrayHashMapUnmanaged(void) = .empty,

    fn note(follower: *Follower, gpa: std.mem.Allocator, id: []const u8) !void {
        if (follower.changed.contains(id)) return;
        const owned = try gpa.dupe(u8, id);
        errdefer gpa.free(owned);
        try follower.changed.putNoClobber(gpa, owned, {});
    }
};

/// The IDs of runs that changed, from `nextChanges`.
pub const Changes = struct {
    ids: std.StringArrayHashMapUnmanaged(void),

    pub fn deinit(changes: *Changes, gpa: std.mem.Allocator) void {
        for (changes.ids.keys()) |id| gpa.free(id);
        changes.ids.deinit(gpa);
        changes.* = undefined;
    }
};

/// A run and its record. Reference-counted: `Runs` holds one reference while
/// the run is listed, and every user takes its own with `acquire`.
pub const Record = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    refs: std.atomic.Value(u32) = .init(1),
    /// Holds the strings below and `final_result`.
    arena: std.heap.ArenaAllocator,
    /// UTC start time and a number that counts up, e.g. "20261118-153012-1".
    id: []const u8,
    adapter_dir: []const u8,
    recipe: []const u8,
    dry_run: bool,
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
    fn hasStopped(record: *Record) bool {
        const log = record.log;
        log.mutex.lockUncancelable(log.io);
        defer log.mutex.unlock(log.io);
        return log.final != null;
    }

    /// Describes the run, with strings copied into `arena`.
    pub fn info(record: *Record, arena: std.mem.Allocator) !api.RunInfo {
        if (record.finalResult()) |final| return protocol.value.clone(api.RunInfo, arena, final.run);
        return protocol.value.clone(api.RunInfo, arena, record.liveInfo());
    }

    /// What `run.get` returns, with strings copied into `arena`.
    pub fn result(record: *Record, arena: std.mem.Allocator) !api.run_get.Result {
        if (record.finalResult()) |final| return protocol.value.clone(api.run_get.Result, arena, final);
        return record.liveResult(arena);
    }

    fn finalResult(record: *Record) ?api.run_get.Result {
        record.mutex.lockUncancelable(record.io);
        defer record.mutex.unlock(record.io);
        return record.final_result;
    }

    /// Describes a run this operord runs. Strings point into the record.
    fn liveInfo(record: *Record) api.RunInfo {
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
        };
    }

    /// What `run.get` returns for a run this operord runs, in `allocator`,
    /// which must be an arena.
    fn liveResult(record: *Record, allocator: std.mem.Allocator) !api.run_get.Result {
        const run = record.run.?;
        const columns = try protocol.value.clone([]const []const u8, allocator, run.frameColumns());
        const latest = try run.latestFrame(allocator);
        return .{
            .run = try protocol.value.clone(api.RunInfo, allocator, record.liveInfo()),
            .columns = columns,
            .frame_count = run.frameCount(),
            .latest_frame = if (latest) |*frame| try apiFrame(allocator, columns, frame) else null,
            .summary = record.log.lastSummary(),
        };
    }

    /// Records how the run ended, in memory and in `run.json`.
    fn recordEnd(record: *Record, dir: std.Io.Dir) !void {
        defer record.ended.set(record.io);
        const final = try record.liveResult(record.arena.allocator());
        {
            record.mutex.lockUncancelable(record.io);
            defer record.mutex.unlock(record.io);
            record.final_result = final;
        }
        try writeRecord(record.io, dir, record.id, final);
    }
};

/// Lists the runs recorded in `dir`, the runs directory, and takes ownership
/// of it, also when this fails. A record that cannot be read is skipped.
pub fn init(gpa: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, activity: *Activity) !Runs {
    var runs: Runs = .{ .gpa = gpa, .io = io, .dir = dir, .activity = activity };
    errdefer runs.deinit();
    try runs.load();
    return runs;
}

/// Cancels the runs that are still running, waits for them to end, and
/// frees every record nobody else holds.
pub fn deinit(runs: *Runs) void {
    runs.cancelAll();
    runs.watchers.await(runs.io) catch {};
    for (runs.records.values()) |record| record.release();
    runs.records.deinit(runs.gpa);
    // The connections, which own the followers, have ended.
    std.debug.assert(runs.followers.items.len == 0);
    runs.followers.deinit(runs.gpa);
    runs.dir.close(runs.io);
    runs.* = undefined;
}

/// The ID and directory of a run that is being prepared, so that it can be
/// named while it is, for example to a run that wants one of its
/// instruments. `add` or `unreserve` follows.
pub const Reservation = struct {
    /// Owned.
    id: []u8,
    /// Milliseconds since the Unix epoch; the ID is this time.
    created_at: i64,
};

/// Gives the next run an ID and creates its directory. A directory without
/// a `run.json`, left when operord stopped during the preparation, is
/// removed when operord starts.
pub fn reserve(runs: *Runs) !Reservation {
    const created_at = std.Io.Clock.real.now(runs.io).toMilliseconds();
    return .{ .id = try runs.createDir(runs.gpa, created_at), .created_at = created_at };
}

/// Gives back the reservation of a run that could not be prepared.
pub fn unreserve(runs: *Runs, reservation: Reservation) void {
    runs.dir.deleteTree(runs.io, reservation.id) catch {};
    runs.gpa.free(reservation.id);
}

/// Lists a prepared run under its reservation, writes its record and starts
/// persisting `log`, which must be the run's sink. On success, takes
/// ownership of `reservation`, `run` and `log`, and returns the record with
/// a reference for the caller.
pub fn add(runs: *Runs, reservation: Reservation, run: *Run, log: *EventLog, spec: api.run_start.Params) !*Record {
    const record = try runs.gpa.create(Record);
    errdefer runs.gpa.destroy(record);
    record.* = .{
        .gpa = runs.gpa,
        .io = runs.io,
        .arena = .init(runs.gpa),
        .id = "",
        .adapter_dir = "",
        .recipe = "",
        .dry_run = spec.dry_run,
        .created_at = reservation.created_at,
        .run = run,
        .log = log,
    };
    errdefer record.arena.deinit();
    const arena = record.arena.allocator();
    record.adapter_dir = try arena.dupe(u8, spec.adapter_dir);
    record.recipe = try arena.dupe(u8, spec.recipe);
    record.id = try arena.dupe(u8, reservation.id);

    try log.persist(runs.dir, record.id);
    {
        var scratch: std.heap.ArenaAllocator = .init(runs.gpa);
        defer scratch.deinit();
        try writeRecord(runs.io, runs.dir, record.id, try record.liveResult(scratch.allocator()));
    }

    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    try runs.records.putNoClobber(runs.gpa, record.id, record);
    runs.gpa.free(reservation.id);
    return record.acquire();
}

/// Waits in the background for a started run to end, then records how it
/// ended. When no task can wait for it, cancels the run and waits here.
pub fn watch(runs: *Runs, record: *Record) void {
    runs.activity.runStarted(runs.io);
    runs.changed(record.id);
    runs.watchers.concurrent(runs.io, finish, .{ runs, record.acquire() }) catch {
        record.run.?.cancel();
        finish(runs, record);
    };
}

/// Takes back a run that could not be started: removes it, with its record
/// on disk.
pub fn discard(runs: *Runs, record: *Record) void {
    // Its end is all there is to record; `remove` may be waiting for it.
    record.ended.set(runs.io);
    {
        runs.mutex.lockUncancelable(runs.io);
        defer runs.mutex.unlock(runs.io);
        _ = runs.records.orderedRemove(record.id);
    }
    runs.changed(record.id);
    runs.dir.deleteTree(runs.io, record.id) catch {};
    record.release();
}

/// Asks the run to stop, if this operord runs it and it has not ended.
pub fn cancel(runs: *Runs, record: *Record) void {
    const run = record.run orelse return;
    const before = run.status();
    run.cancel();
    if (run.status() != before) runs.changed(record.id);
}

/// Returns the run with a reference for the caller, or null.
pub fn get(runs: *Runs, id: []const u8) ?*Record {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    const record = runs.records.get(id) orelse return null;
    return record.acquire();
}

/// Removes a run that has ended, with its record on disk. A run that has
/// just stopped is removed once how it ended is recorded, so that a client
/// that saw its final state can remove it right away.
pub fn remove(runs: *Runs, id: []const u8) !void {
    const record = runs.get(id) orelse return error.RunNotFound;
    defer record.release();
    if (!record.hasStopped()) return error.RunActive;
    record.ended.waitUncancelable(runs.io);
    {
        runs.mutex.lockUncancelable(runs.io);
        defer runs.mutex.unlock(runs.io);
        // Another client may have removed it in the meantime.
        const listed = runs.records.fetchOrderedRemove(id) orelse return error.RunNotFound;
        listed.value.release();
    }
    runs.changed(record.id);
    try runs.dir.deleteTree(runs.io, record.id);
    std.log.info("run {s} removed", .{record.id});
}

/// Describes every run, oldest first. Strings are copied into `arena`.
pub fn list(runs: *Runs, arena: std.mem.Allocator) ![]api.RunInfo {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    const infos = try arena.alloc(api.RunInfo, runs.records.count());
    for (runs.records.values(), infos) |record, *out| out.* = try record.info(arena);
    return infos;
}

/// Asks every run that is still running to stop.
pub fn cancelAll(runs: *Runs) void {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    for (runs.records.values()) |record| runs.cancel(record);
}

/// Starts telling `follower` which runs change. Call it before listing the
/// runs, so that no change after the list is missed; a change while the
/// list is made is reported again.
pub fn follow(runs: *Runs, follower: *Follower) !void {
    runs.followers_mutex.lockUncancelable(runs.io);
    defer runs.followers_mutex.unlock(runs.io);
    try runs.followers.append(runs.gpa, follower);
}

/// Stops telling `follower` about changes and frees what it has not taken.
pub fn unfollow(runs: *Runs, follower: *Follower) void {
    runs.followers_mutex.lockUncancelable(runs.io);
    defer runs.followers_mutex.unlock(runs.io);
    for (runs.followers.items, 0..) |item, i| {
        if (item != follower) continue;
        _ = runs.followers.swapRemove(i);
        break;
    }
    var rest: Changes = .{ .ids = follower.changed };
    rest.deinit(runs.gpa);
    follower.changed = .empty;
}

/// Waits until runs changed since the last call, and hands over their IDs.
/// A run that was removed in the meantime is no longer listed.
pub fn nextChanges(runs: *Runs, follower: *Follower) std.Io.Cancelable!Changes {
    try runs.followers_mutex.lock(runs.io);
    defer runs.followers_mutex.unlock(runs.io);
    while (follower.changed.count() == 0) try runs.followers_changed.wait(runs.io, &runs.followers_mutex);
    const ids = follower.changed;
    follower.changed = .empty;
    return .{ .ids = ids };
}

/// Tells the followers that run `id` was added, changed state or was removed.
fn changed(runs: *Runs, id: []const u8) void {
    runs.followers_mutex.lockUncancelable(runs.io);
    defer runs.followers_mutex.unlock(runs.io);
    for (runs.followers.items) |follower| {
        follower.note(runs.gpa, id) catch std.log.warn("a client misses a change of run {s}: out of memory", .{id});
    }
    runs.followers_changed.broadcast(runs.io);
}

/// Number of runs that have not ended.
pub fn activeCount(runs: *Runs) usize {
    runs.mutex.lockUncancelable(runs.io);
    defer runs.mutex.unlock(runs.io);
    var active: usize = 0;
    for (runs.records.values()) |record| {
        if (!record.hasEnded()) active += 1;
    }
    return active;
}

/// Converts a frame for the protocol. The values are not copied.
pub fn apiFrame(allocator: std.mem.Allocator, columns: []const []const u8, frame: *const pipeline.Frame) !api.Frame {
    var fields: std.ArrayList(api.Frame.Field) = try .initCapacity(allocator, columns.len);
    for (columns, 0..) |name, i| {
        const value = frame.getColumn(i) orelse continue;
        fields.appendAssumeCapacity(.{ .name = name, .value = value });
    }
    return .{ .fields = fields.items };
}

/// Runs in a task of `watchers`, which owns the reference to `record`.
fn finish(runs: *Runs, record: *Record) void {
    defer record.release();
    defer runs.activity.runEnded(runs.io);
    record.run.?.wait() catch {};
    record.recordEnd(runs.dir) catch |err| std.log.err("could not record how run {s} ended: {t}", .{ record.id, err });
    // Only now can the run be removed, so this is when followers learn it ended.
    runs.changed(record.id);

    const ended = if (record.finalResult()) |final| final.run else record.liveInfo();
    if (ended.err) |err| {
        std.log.info("run {s} {t}: {s}", .{ ended.id, ended.status, err });
    } else {
        std.log.info("run {s} {t}", .{ ended.id, ended.status });
    }
}

/// Creates the directory of a new run and returns the run's ID. Numbers
/// that runs recorded before operord restarted already use are skipped.
fn createDir(runs: *Runs, allocator: std.mem.Allocator, created_at: i64) ![]u8 {
    while (true) {
        const number = runs.started.fetchAdd(1, .monotonic) + 1;
        const id = try formatId(allocator, created_at, number);
        runs.dir.createDir(runs.io, id, .default_dir) catch |err| {
            allocator.free(id);
            switch (err) {
                error.PathAlreadyExists => continue,
                else => |e| return e,
            }
        };
        return id;
    }
}

fn load(runs: *Runs) !void {
    var iter = runs.dir.iterate();
    while (try iter.next(runs.io)) |entry| {
        if (entry.kind != .directory) continue;
        runs.loadRecord(entry.name) catch |err| switch (err) {
            error.OutOfMemory => |e| return e,
            // A reservation that operord stopped during: the run never started.
            error.NotStarted => runs.dir.deleteTree(runs.io, entry.name) catch {},
            else => std.log.warn("ignoring the record of run {s}: {t}", .{ entry.name, err }),
        };
    }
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

/// Lists the run recorded in directory `name`. A run that was in progress
/// when its operord stopped is recorded as failed, as of when its log was
/// last written.
fn loadRecord(runs: *Runs, name: []const u8) !void {
    const io = runs.io;
    var arena_state: std.heap.ArenaAllocator = .init(runs.gpa);
    errdefer arena_state.deinit();
    const arena = arena_state.allocator();

    const json = runs.dir.readFileAlloc(io, try std.fs.path.join(arena, &.{ name, record_name }), arena, .limited(protocol.rpc.max_message_len)) catch |err| switch (err) {
        error.FileNotFound => return error.NotStarted,
        else => |e| return e,
    };
    var result = try serde.json.fromSlice(api.run_get.Result, arena, json);
    if (!std.mem.eql(u8, result.run.id, name)) return error.WrongRunId;
    const stopped_at: ?i64 = if (result.run.status.isFinal()) null else stopped_at: {
        const events = try runs.dir.statFile(io, try std.fs.path.join(arena, &.{ name, EventLog.file_name }), .{});
        break :stopped_at events.mtime.toMilliseconds();
    };

    const log = try runs.gpa.create(EventLog);
    errdefer runs.gpa.destroy(log);
    log.* = try .open(runs.gpa, io, runs.dir, name);
    errdefer log.deinit();
    if (stopped_at) |at| {
        log.end(.{ .status = .failed, .err = interrupted_err }, at);
        result.run.status = .failed;
        result.run.err = interrupted_err;
        result.run.finished_at = at;
        try writeRecord(io, runs.dir, name, result);
        std.log.info("run {s} was in progress when operord stopped; recorded it as failed", .{name});
    } else {
        log.restoreEnd(.{ .status = result.run.status, .err = result.run.err }, result.run.finished_at orelse result.run.created_at, result.summary);
    }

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
        .created_at = result.run.created_at,
        .run = null,
        .log = log,
        .ended = .is_set,
        .final_result = result,
    };
    runs.records.putAssumeCapacityNoClobber(record.id, record);
}

/// Replaces the `run.json` of run `run_id` in `dir` as a whole, so that it
/// is never seen half-written.
fn writeRecord(io: std.Io, dir: std.Io.Dir, run_id: []const u8, result: api.run_get.Result) !void {
    var path_buffer: [256]u8 = undefined;
    const sub_path = try std.mem.print(&path_buffer, "{s}" ++ std.fs.path.sep_str ++ record_name, .{run_id});
    var file = try dir.createFileAtomic(io, sub_path, .{ .replace = true });
    defer file.deinit(io);
    var buffer: [4096]u8 = undefined;
    var writer = file.file.writer(io, &buffer);
    serde.json.toWriter(&writer.interface, result) catch |err| switch (err) {
        error.WriteFailed => return writer.err.?,
        else => |e| return e,
    };
    writer.interface.writeByte('\n') catch return writer.err.?;
    writer.interface.flush() catch return writer.err.?;
    try file.replace(io);
}

fn formatId(allocator: std.mem.Allocator, created_at: i64, number: u64) ![]u8 {
    const t: protocol.Utc = .fromMilliseconds(created_at);
    return allocator.print("{d:0>4}{d:0>2}{d:0>2}-{d:0>2}{d:0>2}{d:0>2}-{d}", .{
        t.year, t.month, t.day, t.hour, t.minute, t.second, number,
    });
}

test "run IDs are the UTC start time and a counter" {
    const gpa = std.testing.allocator;
    // 2026-11-18 15:30:12.345 UTC
    const id = try formatId(gpa, 1_795_015_812_345, 7);
    defer gpa.free(id);
    try std.testing.expectEqualStrings("20261118-153012-7", id);
}
