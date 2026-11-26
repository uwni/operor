//! Tests of reading what an older operord stored (stored.zig). The events of
//! old_events.json are printed by the web UI's tests too
//! (web/src/lib/events.test.ts), so that `operor attach` and the page are
//! seen to print the same lines for them.
const std = @import("std");
const serde = @import("serde");
const protocol = @import("protocol");
const EventLog = @import("EventLog.zig");
const stored = @import("stored.zig");
const TextRenderer = @import("../executor/TextRenderer.zig");

const Event = protocol.event.Event;

const Fixture = struct {
    /// Lines of `events.jsonl` as an older operord wrote them.
    stored: []const []const u8,
    /// The events operord sends for them.
    events: []const Event,
    /// What `operor attach` and the page print for those events.
    lines: []const []const u8,
};

test "an older operord's log is read with the fields its events have since gained, once" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const fixture = try serde.json.fromSlice(Fixture, arena, @embedFile("old_events.json"));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "r1", .default_dir);
    const path = "r1/" ++ EventLog.file_name;
    var old: std.Io.Writer.Allocating = .init(arena);
    for (fixture.stored) |line| try old.writer.print("{s}\n", .{line});
    try tmp.dir.writeFile(io, .{ .sub_path = path, .data = old.written() });

    var log: EventLog = try .open(gpa, io, tmp.dir, "r1");
    defer log.deinit();
    log.restoreEnd(.{ .status = .failed }, 0, null);
    var sent: std.Io.Writer.Allocating = .init(arena);
    var cursor: EventLog.Cursor = .{ .next_seq = 1 };
    defer cursor.deinit(io);
    try std.testing.expect(try log.writeNew(&cursor, &sent.writer));

    var notifications = std.mem.splitScalar(u8, std.mem.trimEnd(u8, sent.written(), "\n"), '\n');
    var printed: std.Io.Writer.Allocating = .init(arena);
    for (fixture.events) |expected| {
        const params = try protocol.rpc.decodeParams(@FieldType(protocol.api.Notification, "run.event"), arena, notifications.next().?);
        try std.testing.expectEqualStrings(try serde.json.toSlice(arena, expected), try serde.json.toSlice(arena, params.event));
        try print(&printed.writer, params.event);
    }
    try std.testing.expectEqual(@as(?[]const u8, null), notifications.next());
    var expected_lines: std.Io.Writer.Allocating = .init(arena);
    for (fixture.lines) |line| try expected_lines.writer.print("{s}\n", .{line});
    try std.testing.expectEqualStrings(expected_lines.written(), try withoutStyles(arena, printed.written()));

    // The log was written anew, and reading it again leaves it as it is.
    const upgraded = try tmp.dir.readFileAlloc(io, path, arena, .limited(1 << 16));
    try std.testing.expect(!std.mem.eql(u8, old.written(), upgraded));
    var again: EventLog = try .open(gpa, io, tmp.dir, "r1");
    defer again.deinit();
    try std.testing.expectEqual(@as(u64, fixture.stored.len), again.count());
    try std.testing.expectEqualStrings(upgraded, try tmp.dir.readFileAlloc(io, path, arena, .limited(1 << 16)));
}

test "an older operord's run.json is read with the summary's percentages" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const json =
        \\{"run":{"id":"r1","status":"finished","adapter_dir":"/a","recipe":"/r.yaml","dry_run":false,"created_at":0,"finished_at":1,"err":null},
        \\"columns":[],"frame_count":0,"latest_frame":null,
        \\"summary":{"buffer_capacity":64,"max_buffer_usage":16,"current_buffer_usage":3,"frame_buffer_overflows":0}}
    ;
    const result = try serde.json.fromSliceWithMap(protocol.api.run_get.Result, arena_state.allocator(), json, stored.map);
    try std.testing.expectEqual(@as(u8, 25), result.summary.?.max_usage_percent);
    try std.testing.expectEqual(@as(u8, 4), result.summary.?.current_usage_percent);
}

/// Prints `ev` as `operor attach` does.
fn print(writer: *std.Io.Writer, ev: Event) !void {
    switch (ev) {
        .state => |state| if (state.status == .failed) try TextRenderer.writeRunFailed(writer, state.err),
        else => try TextRenderer.write(writer, ev),
    }
}

/// `text` without the escape sequences that color it on a terminal.
fn withoutStyles(arena: std.mem.Allocator, text: []const u8) ![]const u8 {
    var plain: std.ArrayList(u8) = .empty;
    var rest = text;
    while (std.mem.indexOfScalar(u8, rest, 0x1b)) |start| {
        try plain.appendSlice(arena, rest[0..start]);
        rest = rest[std.mem.indexOfScalarPos(u8, rest, start, 'm').? + 1 ..];
    }
    try plain.appendSlice(arena, rest);
    return plain.items;
}
