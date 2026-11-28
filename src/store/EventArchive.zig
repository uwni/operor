//! Abstract asynchronous event-log archive attached to a `Run` when database
//! storage is enabled.
//!
//! Core execution (`src/executor/`) depends ONLY on this interface, never on
//! any database driver. Implementations (such as `PgEventSink`) batch and write
//! `Record` rows from a background `std.Io` task so archival never blocks
//! sampling or aborts a run.
const EventArchive = @This();

const std = @import("std");
const serde = @import("serde");
const messages = @import("messages");
const tty = @import("../tty.zig");
const event = @import("../executor/event.zig");
const TextRenderer = @import("../executor/TextRenderer.zig");

pub const Event = event.Event;
pub const EventSink = event.EventSink;

ptr: *anyopaque,
vtable: *const VTable,

pub const VTable = struct {
    /// Starts the background archival writer task.
    start: *const fn (ptr: *anyopaque) anyerror!void,
    /// Queues one event for archival. Non-blocking; must never abort the run.
    push: *const fn (ptr: *anyopaque, ev: *const Event) void,
    /// Closes the queue and drains pending events up to the backend's timeout.
    finish: *const fn (ptr: *anyopaque) void,
    /// Releases all resources after `finish` (or if `start` was never called).
    destroy: *const fn (ptr: *anyopaque) void,
};

pub fn start(self: EventArchive) anyerror!void {
    try self.vtable.start(self.ptr);
}

pub fn push(self: EventArchive, ev: *const Event) void {
    self.vtable.push(self.ptr, ev);
}

pub fn finish(self: EventArchive) void {
    self.vtable.finish(self.ptr);
}

pub fn destroy(self: EventArchive) void {
    self.vtable.destroy(self.ptr);
}

/// One formatted event row ready to insert into `run_events`.
pub const Record = struct {
    seq: i64,
    created_at_us: i64,
    /// Static tag name from `messages.LineLevel` (`info`, `warning`, `error`, `dry_run`).
    level: []const u8,
    /// Static event kind (e.g. `plan`, `task`, `sampler_priority_denied`, `state`).
    kind: []const u8,
    /// Plain-text message matching CLI/Web UI wording (without ANSI escapes). Owned.
    message: []u8,
    /// Serialized JSON of the original `Event`. Owned.
    payload: []u8,

    pub fn deinit(self: *Record, allocator: std.mem.Allocator) void {
        allocator.free(self.message);
        allocator.free(self.payload);
        self.* = undefined;
    }

    /// Formats `ev` into a persistable `Record`, or returns `null` for high-frequency
    /// `.live` updates that are not part of the event log.
    pub fn fromEvent(
        allocator: std.mem.Allocator,
        ev: *const Event,
        seq: i64,
        created_at_us: i64,
    ) !?Record {
        if (ev.* == .live) return null;

        var styled: std.Io.Writer.Allocating = .init(allocator);
        defer styled.deinit();
        try TextRenderer.write(&styled.writer, ev.*);

        var plain: std.Io.Writer.Allocating = .init(allocator);
        errdefer plain.deinit();
        try tty.writeWithoutStyles(&plain.writer, styled.written());

        const trimmed = std.mem.trimEnd(u8, plain.written(), "\n");
        const message = if (trimmed.len > 0)
            try allocator.dupe(u8, trimmed)
        else switch (ev.*) {
            .state => |s| try allocator.print("state: {s}", .{@tagName(s.status)}),
            else => try allocator.dupe(u8, ""),
        };
        errdefer allocator.free(message);
        plain.deinit();

        const payload = try serde.json.toSlice(allocator, ev.*);
        errdefer allocator.free(payload);

        return .{
            .seq = seq,
            .created_at_us = created_at_us,
            .level = eventLevel(ev.*, message),
            .kind = eventKind(ev.*),
            .message = message,
            .payload = payload,
        };
    }
};

fn eventLevel(ev: Event, plain_message: []const u8) []const u8 {
    return switch (ev) {
        .state => |s| if (s.status == .failed) @tagName(messages.LineLevel.@"error") else @tagName(messages.LineLevel.info),
        else => @tagName(messages.lineLevel(plain_message)),
    };
}

fn eventKind(ev: Event) []const u8 {
    return switch (ev) {
        .warning => |w| @tagName(w),
        .setup_error => |e| @tagName(e),
        .run_error => |e| @tagName(e),
        else => @tagName(ev),
    };
}

/// Forwards every event emitted by a `Run` to both its primary `EventSink`
/// (CLI renderer or `EventLog`) and an optional `EventArchive`.
pub const TeeSink = struct {
    primary: EventSink,
    archive: ?EventArchive = null,
    finished: bool = false,

    pub fn sink(self: *TeeSink) EventSink {
        return .{
            .ptr = self,
            .vtable = &.{ .emit = emitFn },
        };
    }

    pub fn attach(self: *TeeSink, archive: EventArchive) !void {
        errdefer archive.destroy();
        try archive.start();
        self.archive = archive;
        self.finished = false;
    }

    pub fn emit(self: *TeeSink, ev: *const Event) void {
        self.primary.emit(ev);
        if (self.archive) |archive| {
            if (!self.finished) archive.push(ev);
        }
    }

    pub fn finishArchive(self: *TeeSink) void {
        if (self.finished) return;
        self.finished = true;
        if (self.archive) |archive| archive.finish();
    }

    pub fn destroyArchive(self: *TeeSink) void {
        self.finishArchive();
        if (self.archive) |archive| {
            archive.destroy();
            self.archive = null;
        }
    }

    fn emitFn(ctx: *anyopaque, ev: *const Event) void {
        const self: *TeeSink = @ptrCast(@alignCast(ctx));
        self.emit(ev);
    }
};

test "Record.fromEvent strips ANSI, classifies level and kind, and skips live events" {
    const gpa = std.testing.allocator;

    const live_ev: Event = .{ .live = .{ .task_index = 0, .task_name = "sweep", .values = &.{} } };
    try std.testing.expectEqual(@as(?Record, null), try Record.fromEvent(gpa, &live_ev, 1, 1000));

    const warn_ev: Event = .{ .warning = .sampler_priority_denied };
    var warn_rec = (try Record.fromEvent(gpa, &warn_ev, 2, 2000)).?;
    defer warn_rec.deinit(gpa);
    try std.testing.expectEqualStrings("warning", warn_rec.level);
    try std.testing.expectEqualStrings("sampler_priority_denied", warn_rec.kind);
    try std.testing.expect(std.mem.findScalar(u8, warn_rec.message, 0x1b) == null);
    try std.testing.expect(std.mem.startsWith(u8, warn_rec.message, "[WARN] "));
    try std.testing.expect(std.mem.find(u8, warn_rec.payload, "sampler_priority_denied") != null);

    const info_warn_ev: Event = .{ .warning = .{ .buffer_size_adjusted = .{ .requested = 100, .actual = 128 } } };
    var info_rec = (try Record.fromEvent(gpa, &info_warn_ev, 3, 3000)).?;
    defer info_rec.deinit(gpa);
    try std.testing.expectEqualStrings("info", info_rec.level);
    try std.testing.expectEqualStrings("buffer_size_adjusted", info_rec.kind);
    try std.testing.expect(std.mem.startsWith(u8, info_rec.message, "[INFO] "));

    const state_ev: Event = .{ .state = .{ .status = .finished, .err = null } };
    var state_rec = (try Record.fromEvent(gpa, &state_ev, 4, 4000)).?;
    defer state_rec.deinit(gpa);
    try std.testing.expectEqualStrings("info", state_rec.level);
    try std.testing.expectEqualStrings("state", state_rec.kind);
    try std.testing.expectEqualStrings("state: finished", state_rec.message);

    const failed_ev: Event = .{ .state = .{ .status = .failed, .err = "Timeout" } };
    var failed_rec = (try Record.fromEvent(gpa, &failed_ev, 5, 5000)).?;
    defer failed_rec.deinit(gpa);
    try std.testing.expectEqualStrings("error", failed_rec.level);
    try std.testing.expectEqualStrings("state", failed_rec.kind);
    try std.testing.expect(std.mem.find(u8, failed_rec.message, "Timeout") != null);
}
