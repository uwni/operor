const std = @import("std");
const ReadProblem = @import("../RunStore.zig").ReadProblem;
test "SQLite default run persists typed pages, isolates IDs and flushes the partial batch" {
    const gpa = std.testing.allocator;
    const testing = @import("../../testing.zig");
    const visa = @import("../../visa/root.zig");
    const Env = @import("../../executor/Env.zig");
    const Run = @import("../../executor/Run.zig");
    const RecordingSink = @import("../../executor/run_test.zig").RecordingSink;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  ping:
        \\    write: "*IDN?"
    );
    try workspace.writeFile("recipes/sweep.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "TCPIP0::FAKE-PSU::INSTR"
        \\pipeline:
        \\  record: [v, idx]
        \\  batch_size: 2
        \\vars:
        \\  v: 0.0
        \\  idx: 0
        \\tasks:
        \\  - name: step
        \\    while: "$ITER < 5"
        \\    steps:
        \\      - compute: "$ITER * 1.5"
        \\        assign: v
        \\      - compute: "$ITER"
        \\        assign: idx
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/sweep.yaml");
    defer gpa.free(recipe_path);

    const store = try @import("Store.zig").open(gpa, std.testing.io, adapter_dir);
    var env: Env = try .init(gpa, std.testing.io, .{ .visa = .{ .functions = &visa.fake.vtable }, .store = store });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();
    const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path, .id = "test-run", .dry_run = false }, recording.sink());
    defer run.deinit();
    try run.start();
    try run.wait();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var problem: ReadProblem = .{};
    const page = try store.readRows(arena.allocator(), &.{ .run_id = "test-run", .offset = 2, .stride = 2, .limit = 2 }, &problem);
    try std.testing.expectEqual(5, page.total_rows);
    try std.testing.expectEqual(2, page.rows.len);
    try std.testing.expectEqualStrings("v", page.columns[2]);
    try std.testing.expectEqualStrings("5", page.rows[1][0].?);
    try std.testing.expectEqualStrings("6.0", page.rows[1][2].?);
    try std.testing.expectError(error.InvalidRunId, store.readRows(arena.allocator(), &.{ .run_id = "../escape" }, &problem));
}
