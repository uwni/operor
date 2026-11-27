//! Tests of how runs go through a task's cross join (scheduler.zig).
const std = @import("std");
const testing = @import("../testing.zig");
const Run = @import("Run.zig");
const Env = @import("Env.zig");
const RecordingSink = @import("run_test.zig").RecordingSink;

/// Dry-runs `tasks` with variables `voltage` and `channel`, and returns the
/// commands it would have sent, owned by `arena`.
fn dryRun(arena: std.mem.Allocator, tasks: []const u8) ![]const []const u8 {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "SET {voltage:float},{channel:int}"
    );
    const recipe = try std.mem.concat(gpa, u8, &.{
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  voltage: 0.0
        \\  channel: 0
        \\
        ,
        tasks,
    });
    defer gpa.free(recipe);
    try workspace.writeFile("recipes/r.yaml", recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var env: Env = try .init(gpa, std.testing.io, .{ .visa = .{ .library = null } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();
    const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, recording.sink());
    defer run.deinit();
    try run.start();
    try run.wait();
    try std.testing.expectEqual(Run.Status.finished, run.status());

    var commands: std.ArrayList([]const u8) = .empty;
    for (recording.events.items) |ev| {
        if (ev == .dry_run) try commands.append(arena, try arena.dupe(u8, ev.dry_run.command));
    }
    return commands.items;
}

test "a cross join runs the steps once for every combination, the last variable fastest, skipping those its guard rejects" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const commands = try dryRun(arena_state.allocator(),
        \\tasks:
        \\  - name: sweep
        \\    cross_join:
        \\      voltage: [1, 2.5]
        \\      channel: [1, 2, 3]
        \\    if: "${voltage} * ${channel} != 5"
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "${voltage}"
        \\          channel: "${channel}"
    );
    const expected = [_][]const u8{ "SET 1,1", "SET 1,2", "SET 1,3", "SET 2.5,1", "SET 2.5,3" };
    try std.testing.expectEqual(expected.len, commands.len);
    for (expected, commands) |want, got| try std.testing.expectEqualStrings(want, got);
}

test "each combination is an iteration, and stop_when is checked between them" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const commands = try dryRun(arena_state.allocator(),
        \\stop_when: "$ITER >= 2"
        \\tasks:
        \\  - name: sweep
        \\    cross_join:
        \\      channel: [1, 2, 3]
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: 0
        \\          channel: "${channel}"
    );
    try std.testing.expectEqual(@as(usize, 2), commands.len);
    try std.testing.expectEqualStrings("SET 0,2", commands[1]);
}
