//! Reading the run records on disk (docs/daemon/protocol.md, 5.4). Events
//! have gained fields since some records were written, and the records of
//! an older operord lack them. They are filled in here, as operord reads the
//! records, so that clients always get them: `run.json` is read with `map`,
//! and `readLog` writes a log's lines anew once, since subscribers get the
//! lines as they are on disk.
const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const usagePercent = @import("../executor/pipeline/root.zig").usagePercent;

const event = protocol.event;
/// One line of `events.jsonl`.
const Line = @FieldType(protocol.api.Notification, "run.event");
const TeardownTimedOut = @FieldType(event.RunError, "teardown_timed_out");

/// Reads the types of records as records of any age hold them; pass it to
/// `serde.json.fromSliceWithMap`.
pub const map = .{
    .{ event.Summary, StoredSummary },
    .{ TeardownTimedOut, StoredTeardownTimedOut },
};

/// The events whose payloads `map` fills in. Lines of other events never
/// lack a field.
const filled_events = [_]std.meta.Tag(event.Event){ .summary, .run_error };

/// The teardown's limit in the runs recorded before the limit was part of
/// the event: what `scheduler.teardown_timeout` was then, whatever it is now.
const old_teardown_limit_s = 20;

const StoredSummary = struct {
    pub fn deserialize(comptime _: type, allocator: std.mem.Allocator, d: anytype) @TypeOf(d.*).Error!event.Summary {
        // The percentages came later.
        const stored = try serde.deserialize(struct {
            overflow_policy: []const u8 = "warn_and_stop",
            buffer_capacity: usize,
            max_buffer_usage: usize,
            current_buffer_usage: usize,
            frame_buffer_overflows: u64,
            max_usage_percent: ?u8 = null,
            current_usage_percent: ?u8 = null,
        }, allocator, d, .{});
        return .{
            .overflow_policy = stored.overflow_policy,
            .buffer_capacity = stored.buffer_capacity,
            .max_buffer_usage = stored.max_buffer_usage,
            .current_buffer_usage = stored.current_buffer_usage,
            .frame_buffer_overflows = stored.frame_buffer_overflows,
            .max_usage_percent = stored.max_usage_percent orelse usagePercent(stored.max_buffer_usage, stored.buffer_capacity),
            .current_usage_percent = stored.current_usage_percent orelse usagePercent(stored.current_buffer_usage, stored.buffer_capacity),
        };
    }
};

const StoredTeardownTimedOut = struct {
    pub fn deserialize(comptime _: type, allocator: std.mem.Allocator, d: anytype) @TypeOf(d.*).Error!TeardownTimedOut {
        const stored = try serde.deserialize(struct { step: usize, limit_s: ?u64 = null }, allocator, d, .{});
        return .{ .step = stored.step, .limit_s = stored.limit_s orelse old_teardown_limit_s };
    }
};

/// What `readLog` found in an event log.
pub const Log = struct {
    /// Number of whole lines.
    lines: u64 = 0,
    /// Length of the whole lines.
    size: u64 = 0,
};

/// Bytes of a line that are replaced.
const Patch = struct {
    offset: u64,
    len: usize,
    line: []const u8,
};

/// Reads the event log at `sub_path` in `dir`, which an earlier operord
/// wrote, and counts its whole lines; a line cut short at the end is left to
/// the caller to remove. When some lines lack fields that their events have
/// since gained, writes the log anew with them filled in, in place of the
/// old one, so that it is never seen half-written.
pub fn readLog(gpa: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, sub_path: []const u8) !Log {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var patches: std.ArrayList(Patch) = .empty;
    var log: Log = .{};
    {
        const file = try dir.openFile(io, sub_path, .{});
        defer file.close(io);
        // Holds the lines of the events that `map` fills in, which are short.
        var buffer: [4096]u8 = undefined;
        var reader = file.reader(io, &buffer);
        while (true) {
            if (reader.interface.peekDelimiterInclusive('\n')) |line| {
                if (try upgradeLine(arena.allocator(), line)) |upgraded| {
                    try patches.append(arena.allocator(), .{ .offset = log.size, .len = line.len, .line = upgraded });
                }
                reader.interface.toss(line.len);
            } else |err| switch (err) {
                error.StreamTooLong => _ = reader.interface.discardDelimiterInclusive('\n') catch |e| switch (e) {
                    error.EndOfStream => break,
                    error.ReadFailed => return reader.err.?,
                },
                error.EndOfStream => break,
                error.ReadFailed => return reader.err.?,
            }
            log.lines += 1;
            log.size = reader.logicalPos();
        }
    }
    if (patches.items.len > 0) log.size = try rewrite(io, dir, sub_path, log.size, patches.items);
    return log;
}

/// `line` of a log, with its newline, as this operord would write it: null
/// when it lacks nothing, or when it cannot be read at all, which leaves it
/// as it is. Allocated in `arena`.
fn upgradeLine(arena: std.mem.Allocator, line: []const u8) !?[]const u8 {
    if (!mayLackFields(line)) return null;
    const read = serde.json.fromSliceWithMap(Line, arena, std.mem.trimEnd(u8, line, "\n"), map) catch |err| switch (err) {
        error.OutOfMemory => |e| return e,
        else => return null,
    };
    var out: std.Io.Writer.Allocating = .init(arena);
    try protocol.rpc.write(&out.writer, read);
    if (std.mem.eql(u8, out.written(), line)) return null;
    return out.written();
}

/// Whether `line` holds one of `filled_events`. Logs can have many lines, so
/// the others are told apart without reading them: by the event's tag as
/// serde writes it, which the escaped quotes in a string cannot imitate.
fn mayLackFields(line: []const u8) bool {
    inline for (filled_events) |tag| {
        if (std.mem.find(u8, line, "\"type\":\"" ++ @tagName(tag) ++ "\"") != null) return true;
    }
    return false;
}

/// Writes the first `size` bytes of the log at `sub_path` anew, in place of
/// the old log, with `patches`, which are in order, applied. Returns the new
/// size.
fn rewrite(io: std.Io, dir: std.Io.Dir, sub_path: []const u8, size: u64, patches: []const Patch) !u64 {
    const old = try dir.openFile(io, sub_path, .{});
    defer old.close(io);
    var read_buffer: [4096]u8 = undefined;
    var reader = old.reader(io, &read_buffer);
    var new = try dir.createFileAtomic(io, sub_path, .{ .replace = true });
    defer new.deinit(io);
    var write_buffer: [4096]u8 = undefined;
    var writer = new.file.writer(io, &write_buffer);

    var pos: u64 = 0;
    var new_size = size;
    for (patches) |patch| {
        try copy(&reader, &writer, patch.offset - pos);
        reader.interface.discardAll(patch.len) catch |err| switch (err) {
            error.ReadFailed => return reader.err.?,
            error.EndOfStream => |e| return e,
        };
        writer.interface.writeAll(patch.line) catch return writer.err.?;
        pos = patch.offset + patch.len;
        new_size = new_size - patch.len + patch.line.len;
    }
    try copy(&reader, &writer, size - pos);
    writer.interface.flush() catch return writer.err.?;
    try new.replace(io);
    return new_size;
}

fn copy(reader: *std.Io.File.Reader, writer: *std.Io.File.Writer, n: u64) !void {
    reader.interface.streamExact64(&writer.interface, n) catch |err| switch (err) {
        error.ReadFailed => return reader.err.?,
        error.WriteFailed => return writer.err.?,
        error.EndOfStream => |e| return e,
    };
}
