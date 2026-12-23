//! The runs operord knows about, by ID, oldest first: the runs it started
//! and, after a restart, the runs that a previous operord recorded. Each run
//! has a directory in the runs directory that holds its record: `run.json`,
//! which is what `run.get` returns, written when the run starts and again
//! when it ends, `events.jsonl`, its event log (see `EventLog`), and the
//! recipe and adapters it was compiled from (see `Runs/snapshot.zig`).
//! Records stay until a client removes them.
const Runs = @This();

const std = @import("std");
const Bundle = @import("../archive/Bundle.zig");
const protocol = @import("protocol");
const Run = @import("../executor/Run.zig");
const RunStore = @import("../store/RunStore.zig");
const Activity = @import("Activity.zig");
const EventLog = @import("EventLog.zig");
const Catalog = @import("../store/sqlite/Catalog.zig");
const Record = @import("Runs/Record.zig");
const snapshot = @import("Runs/snapshot.zig");

const api = protocol.api;

/// The error of a run that was still in progress when its operord stopped.
pub const interrupted_err = "OperordExited";

gpa: std.mem.Allocator,
io: std.Io,
/// The runs directory. Owned.
dir: std.Io.Dir,
activity: *Activity,
/// Optional storage backend used to mark interrupted runs failed on startup
/// and to serve persisted `run.data` queries.
store: ?RunStore = null,
catalog: ?*Catalog = null,
backup_dir: ?[]const u8 = null,
mutex: std.Io.Mutex = .init,
records: std.array_hash_map.String(*Record) = .empty,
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
    changed: std.array_hash_map.String(void) = .empty,

    fn note(follower: *Follower, gpa: std.mem.Allocator, id: []const u8) !void {
        if (follower.changed.contains(id)) return;
        const owned = try gpa.dupe(u8, id);
        errdefer gpa.free(owned);
        try follower.changed.putNoClobber(gpa, owned, {});
    }
};

/// The IDs of runs that changed, from `nextChanges`.
pub const Changes = struct {
    ids: std.array_hash_map.String(void),

    pub fn deinit(changes: *Changes, gpa: std.mem.Allocator) void {
        for (changes.ids.keys()) |id| gpa.free(id);
        changes.ids.deinit(gpa);
        changes.* = undefined;
    }
};

/// Lists the runs recorded in `dir`, the runs directory, and takes ownership
/// of it, also when this fails. A record that cannot be read is skipped.
pub fn init(gpa: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, activity: *Activity, store: ?RunStore) !Runs {
    var runs: Runs = .{ .gpa = gpa, .io = io, .dir = dir, .activity = activity, .store = store };
    errdefer runs.deinit();
    runs.catalog = try Catalog.open(gpa, io, dir);
    try @import("Runs/recover.zig").load(&runs);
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
    if (runs.catalog) |c| c.close();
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

/// Lists a prepared run under its reservation, keeps the recipe and adapters
/// it was compiled from, writes its record and starts persisting `log`,
/// which must be the run's sink. On success, takes ownership of
/// `reservation`, `run` and `log`, and returns the record with a reference
/// for the caller.
pub fn add(runs: *Runs, reservation: Reservation, run: *Run, log: *EventLog, spec: api.run_start.Params, owner: ?[]const u8) !*Record {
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
        .owner = null,
        .note = null,
        .files = &.{},
        .created_at = reservation.created_at,
        .backup = .init(if (runs.backup_dir != null) .pending else .off),
        .run = run,
        .log = log,
    };
    errdefer record.arena.deinit();
    const arena = record.arena.allocator();
    record.adapter_dir = try arena.dupe(u8, spec.adapter_dir);
    record.recipe = try arena.dupe(u8, spec.recipe);
    record.id = try arena.dupe(u8, reservation.id);
    if (owner) |o| record.owner = try arena.dupe(u8, o);
    if (spec.note) |n| record.note = try arena.dupe(u8, n);
    {
        var run_dir = try runs.dir.openDir(runs.io, record.id, .{});
        defer run_dir.close(runs.io);
        record.files = try snapshot.write(arena, runs.io, run_dir, spec.recipe, &run.compiled);
    }

    try log.persist(runs.dir, record.id);
    {
        var scratch: std.heap.ArenaAllocator = .init(runs.gpa);
        defer scratch.deinit();
        try Record.writeFile(runs.io, runs.dir, record.id, try record.liveResult(scratch.allocator()));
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

/// Reads `name`, one of the files kept with the run, into `arena`. A name
/// that `record.files` does not list is `error.FileNotFound`.
pub fn readFile(runs: *Runs, arena: std.mem.Allocator, record: *const Record, name: []const u8) ![]u8 {
    var run_dir = try runs.dir.openDir(runs.io, record.id, .{});
    defer run_dir.close(runs.io);
    return snapshot.read(arena, runs.io, run_dir, record.files, name);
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
    try record.storage.lock(runs.io);
    defer record.storage.unlock(runs.io);
    try record.files_lock.lock(runs.io);
    defer record.files_lock.unlock(runs.io);
    const zip = try runs.gpa.print(Bundle.name_format, .{id});
    defer runs.gpa.free(zip);
    runs.dir.deleteFile(runs.io, zip) catch |err| if (err != error.FileNotFound) return err;
    record.removed = true;
    if (runs.catalog) |c| c.remove(id) catch |err| std.log.warn("index removal failed: {t}", .{err});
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

/// Archiving removes the expanded directory after ZIP validation.
/// Restoring recreates it from the ZIP. Both changes notify list followers.
pub fn setArchived(runs: *Runs, id: []const u8, archived: bool) !void {
    const record = runs.get(id) orelse return error.RunNotFound;
    defer record.release();
    if (!record.hasStopped()) return error.RunActive;
    record.ended.waitUncancelable(runs.io);
    while (record.pack.load(.acquire) == .pending or record.pack.load(.acquire) == .building) try runs.io.sleep(.fromMilliseconds(50), .awake);
    try record.storage.lock(runs.io);
    defer record.storage.unlock(runs.io);
    try record.files_lock.lock(runs.io);
    defer record.files_lock.unlock(runs.io);
    if (record.removed) return error.RunNotFound;
    if (record.pack.load(.acquire) != .ready) return error.ArchiveFailed;
    var result = record.finalResult() orelse return error.RunActive;
    if (result.run.archived == archived) return;
    if (runs.activeCount() != 0) return error.RunActive;
    try @import("../archive/restore.zig").transition(runs, result, archived);
    if (!archived) try record.log.restoreLocation(runs.dir, id);
    result.run.archived = archived;
    record.mutex.lockUncancelable(runs.io);
    record.archived = archived;
    record.final_result = result;
    record.mutex.unlock(runs.io);
    var archive_path: [256]u8 = undefined;
    if (runs.catalog) |c| c.put(result, if (archived) try runs.dir.statFile(runs.io, try std.mem.print(&archive_path, Bundle.name_format, .{id}), .{}) else null) catch |err| std.log.warn("index update failed: {t}", .{err});
    runs.changed(record.id);
    std.log.info("run {s} {s}", .{ record.id, if (archived) "archived" else "unarchived" });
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
pub fn changed(runs: *Runs, id: []const u8) void {
    runs.followers_mutex.lockUncancelable(runs.io);
    defer runs.followers_mutex.unlock(runs.io);
    for (runs.followers.items) |follower| {
        follower.note(runs.gpa, id) catch std.log.warn("a client misses a change of run {s}: out of memory", .{id});
    }
    runs.followers_changed.broadcast(runs.io);
}

/// Constant-time idle gate for each chunk of background I/O.
pub fn waitForIdle(runs: *Runs) !void {
    while (true) {
        try runs.io.checkCancel();
        runs.activity.mutex.lockUncancelable(runs.io);
        const busy = runs.activity.runs != 0;
        runs.activity.mutex.unlock(runs.io);
        if (!busy) return;
        try runs.io.sleep(.fromMilliseconds(100), .awake);
    }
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

/// Runs in a task of `watchers`, which owns the reference to `record`.
fn finish(runs: *Runs, record: *Record) void {
    defer record.release();
    defer runs.activity.runEnded(runs.io);
    record.run.?.wait() catch {};
    record.recordEnd(runs.dir) catch |err| std.log.err("could not record how run {s} ended: {t}", .{ record.id, err });
    if (runs.catalog) |c| if (record.finalResult()) |final| c.put(final, null) catch |err| std.log.warn("index update failed: {t}", .{err});
    // Only now can the run be removed, so this is when followers learn it ended.
    runs.changed(record.id);

    const ended = if (record.finalResult()) |final| final.run else record.liveInfo();
    if (ended.err) |err| {
        std.log.info("run {s} {t}: {s}", .{ ended.id, ended.status, err });
    } else {
        std.log.info("run {s} {t}", .{ ended.id, ended.status });
    }
}

/// Creates the directory of a new run and returns the 24-char UTC timestamped
/// run ID (`YYYYMMDD_HHMMSS_mmm_xxxx`), retrying if the random suffix collides.
fn createDir(runs: *Runs, allocator: std.mem.Allocator, created_at: i64) ![]u8 {
    while (true) {
        var id_buf: [protocol.Utc.run_id_len]u8 = undefined;
        const formatted = try protocol.Utc.generateRunId(runs.io, created_at, &id_buf);
        const id = try allocator.dupe(u8, formatted);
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

test "run IDs are 24-char UTC millisecond timestamps with 4 lowercase hex digits" {
    var id_buf: [protocol.Utc.run_id_len]u8 = undefined;
    // 2026-11-18 15:30:12.345 UTC
    const id = protocol.Utc.formatRunId(1_795_015_812_345, .{ 0xa4, 0xf9 }, &id_buf);
    try std.testing.expectEqualStrings("20261118_153012_345_a4f9", id);
}
