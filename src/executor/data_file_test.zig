//! Tests of the data file a run writes its frames to (`pipeline.file_path`):
//! its name, the directories it is in, that a run never overwrites one, and
//! that dry runs write none.
const std = @import("std");
const testing = @import("../testing.zig");
const visa = @import("../visa/root.zig");
const Run = @import("Run.zig");
const Env = @import("Env.zig");
const RunSpec = @import("session.zig").RunSpec;
const RecordingSink = @import("run_test.zig").RecordingSink;

const Paths = struct {
    adapter_dir: [:0]u8,
    recipe_path: [:0]u8,

    fn deinit(paths: Paths, allocator: std.mem.Allocator) void {
        allocator.free(paths.adapter_dir);
        allocator.free(paths.recipe_path);
    }
};

/// Writes recipes/sweep.yaml, which records three frames to `file_path`.
fn writeRecipe(workspace: *testing.TestWorkspace, file_path: []const u8) !Paths {
    const gpa = workspace.allocator;
    try workspace.makePath("adapters");
    const recipe = try gpa.print(
        \\instruments: {{}}
        \\pipeline:
        \\  record: [x]
        \\  file_path: "{s}"
        \\vars:
        \\  x: 0
        \\tasks:
        \\  - name: count
        \\    while: "$ITER < 3"
        \\    steps:
        \\      - compute: "$ITER * 2"
        \\        assign: x
    , .{file_path});
    defer gpa.free(recipe);
    try workspace.writeFile("recipes/sweep.yaml", recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    errdefer gpa.free(adapter_dir);
    return .{ .adapter_dir = adapter_dir, .recipe_path = try workspace.realpathAlloc("recipes/sweep.yaml") };
}

test "a run names its data file after its ID and the recipe, and creates its directories" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeRecipe(&workspace, "data/{recipe}/{run}.csv");
    defer paths.deinit(gpa);
    var env: Env = try .init(gpa, std.testing.io, .{ .visa = .{ .functions = &visa.fake.vtable } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    const run = try Run.init(gpa, &env, .{
        .adapter_dir = paths.adapter_dir,
        .recipe_path = paths.recipe_path,
        .id = "20261125-093000-4",
        .dry_run = false,
    }, recording.sink());
    defer run.deinit();
    try run.start();
    try run.wait();

    const expected = try std.Io.Dir.path.join(gpa, &.{ std.Io.Dir.path.dirname(paths.recipe_path).?, "data", "sweep", "20261125-093000-4.csv" });
    defer gpa.free(expected);
    try std.testing.expectEqualStrings(expected, recording.events.items[0].plan.data_file.?);
    const data = try workspace.readFileAlloc(gpa, "recipes/data/sweep/20261125-093000-4.csv", 1024);
    defer gpa.free(data);
    try std.testing.expectEqualStrings("\"x\"\n\"0\"\n\"2\"\n\"4\"\n", data);
}

test "a run without an ID names its data file after the time it is prepared" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeRecipe(&workspace, "{recipe}-{run}.csv");
    defer paths.deinit(gpa);
    var env: Env = try .init(gpa, std.testing.io, .{ .visa = .{ .functions = &visa.fake.vtable } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    const run = try Run.init(gpa, &env, .{ .adapter_dir = paths.adapter_dir, .recipe_path = paths.recipe_path, .dry_run = false }, recording.sink());
    defer run.deinit();

    // As in "sweep-20261127_032055_123_a4f9.csv".
    const name = std.Io.Dir.path.basename(recording.events.items[0].plan.data_file.?);
    try std.testing.expect(std.mem.startsWith(u8, name, "sweep-20"));
    try std.testing.expectEqual(@as(usize, "sweep-YYYYMMDD_HHMMSS_mmm_xxxx.csv".len), name.len);
    try std.testing.expectEqual(@as(u8, '_'), name["sweep-YYYYMMDD".len]);
    try std.testing.expectEqual(@as(u8, '_'), name["sweep-YYYYMMDD_HHMMSS".len]);
    try std.testing.expectEqual(@as(u8, '_'), name["sweep-YYYYMMDD_HHMMSS_mmm".len]);
    const relative = try std.Io.Dir.path.join(gpa, &.{ "recipes", name });
    defer gpa.free(relative);
    const data = try workspace.readFileAlloc(gpa, relative, 1024);
    defer gpa.free(data);
    try std.testing.expectEqualStrings("\"x\"\n", data);
}

test "a run does not start when its data file exists or cannot be created" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    var env: Env = try .init(gpa, std.testing.io, .{ .visa = .{ .functions = &visa.fake.vtable } });
    defer env.deinit();

    {
        const paths = try writeRecipe(&workspace, "samples.csv");
        defer paths.deinit(gpa);
        try workspace.writeFile("recipes/samples.csv", "earlier data\n");
        var recording: RecordingSink = .{ .allocator = gpa };
        defer recording.deinit();

        const spec: RunSpec = .{ .adapter_dir = paths.adapter_dir, .recipe_path = paths.recipe_path, .dry_run = false };
        try std.testing.expectError(error.Diagnosed, Run.init(gpa, &env, spec, recording.sink()));
        const reported = recording.events.items[0].setup_error.data_file_exists;
        try std.testing.expect(std.mem.endsWith(u8, reported.path, "samples.csv"));
        const data = try workspace.readFileAlloc(gpa, "recipes/samples.csv", 1024);
        defer gpa.free(data);
        try std.testing.expectEqualStrings("earlier data\n", data);
    }

    // The recipe is a file, so no directory can be made there.
    const paths = try writeRecipe(&workspace, "sweep.yaml/samples.csv");
    defer paths.deinit(gpa);
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();
    const spec: RunSpec = .{ .adapter_dir = paths.adapter_dir, .recipe_path = paths.recipe_path, .dry_run = false };
    try std.testing.expectError(error.Diagnosed, Run.init(gpa, &env, spec, recording.sink()));
    try std.testing.expectEqualStrings("NotDir", recording.events.items[0].setup_error.data_file.err);
}

test "a dry run writes no data file" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeRecipe(&workspace, "data/samples.csv");
    defer paths.deinit(gpa);
    var env: Env = try .init(gpa, std.testing.io, .{ .visa = .{ .library = null } });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    const run = try Run.init(gpa, &env, .{ .adapter_dir = paths.adapter_dir, .recipe_path = paths.recipe_path }, recording.sink());
    defer run.deinit();
    try run.start();
    try run.wait();

    try std.testing.expect(recording.events.items[0].plan.data_file == null);
    try std.testing.expectError(error.FileNotFound, workspace.realpathAlloc("recipes/data"));
}
