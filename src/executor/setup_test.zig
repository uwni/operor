//! Tests of what a run reports when it cannot start: the problems of its
//! recipe, as `diagnostic` events, and the errors of its setup.
const std = @import("std");
const serde = @import("serde");
const testing = @import("../testing.zig");
const Run = @import("Run.zig");
const Env = @import("Env.zig");
const event = @import("event.zig");
const RecordingSink = @import("run_test.zig").RecordingSink;

test "recipe problems are reported as diagnostic events" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/bad.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    if: "1 / 0"
        \\    steps: []
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/bad.yaml");
    defer gpa.free(recipe_path);

    var env: Env = try .init(std.testing.allocator, std.testing.io, .{ .visa = .{ .library = null } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    try std.testing.expectError(
        error.Diagnosed,
        Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, recording.sink()),
    );
    try std.testing.expect(recording.events.items.len > 0);
    for (recording.events.items) |ev| {
        try std.testing.expect(ev == .diagnostic);
        try std.testing.expectEqualStrings(recipe_path, ev.diagnostic.file_path);
        try std.testing.expect(ev.diagnostic.item.message == .division_by_zero);
    }
}

test "a problem in a parallel step names the step inside it" {
    // The problem is the diagnostic of event_lines.json whose file is
    // parallel_problem.yaml: this test checks that precompile reports it,
    // TextRenderer.zig's that operor prints its line, and
    // web/src/lib/recipe/recipe.test.ts that the editor marks the step.
    const gpa = std.testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("parallel_problem.yaml", @embedFile("parallel_problem.yaml"));
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("parallel_problem.yaml");
    defer gpa.free(recipe_path);

    var env: Env = try .init(std.testing.allocator, std.testing.io, .{ .visa = .{ .library = null } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    try std.testing.expectError(
        error.Diagnosed,
        Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, recording.sink()),
    );
    try std.testing.expectEqual(@as(usize, 1), recording.events.items.len);
    const reported = recording.events.items[0].diagnostic;

    const Case = struct { event: event.Event, lines: []const []const u8 };
    const cases = try serde.json.fromSlice([]const Case, arena, @embedFile("event_lines.json"));
    const expected = for (cases) |case| {
        if (case.event == .diagnostic and std.mem.eql(u8, case.event.diagnostic.file_path, "parallel_problem.yaml")) break case.event.diagnostic;
    } else return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(expected.file_path, std.Io.Dir.path.basename(reported.file_path));
    try std.testing.expectEqualStrings(try serde.json.toSlice(arena, expected.item), try serde.json.toSlice(arena, reported.item));
}

test "missing adapter directory is reported as a setup error" {
    const gpa = std.testing.allocator;
    var env: Env = try .init(std.testing.allocator, std.testing.io, .{ .visa = .{ .library = null } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    try std.testing.expectError(
        error.Diagnosed,
        Run.init(gpa, &env, .{ .adapter_dir = "/nonexistent/operor-adapters", .recipe_path = "/nonexistent/r.yaml" }, recording.sink()),
    );
    try std.testing.expectEqual(@as(usize, 1), recording.events.items.len);
    try std.testing.expectEqualStrings("/nonexistent/operor-adapters", recording.events.items[0].setup_error.adapter_dir.path);
}
