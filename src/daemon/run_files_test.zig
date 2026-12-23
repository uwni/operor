//! Tests of the files kept with a run (Runs/snapshot.zig) and of its data
//! file, through clients of a TestServer whose instruments are the fake
//! VISA library's (src/visa/fake.zig).
const std = @import("std");
const protocol = @import("protocol");
const TestServer = @import("TestServer.zig");
const fake = @import("../visa/fake.zig");

const Code = protocol.rpc.Code;

const adapter =
    \\metadata: {}
    \\commands:
    \\  set_voltage:
    \\    write: "VOLT {voltage:float}"
;

/// A recipe that sets three voltages on the fake power supply and writes
/// them to `file_path`.
fn recipe(comptime file_path: []const u8) []const u8 {
    return std.fmt.comptimePrint(
        \\instruments:
        \\  psu:
        \\    adapter: psu.yaml
        \\    resource: "TCPIP0::FAKE-PSU::INSTR"
        \\pipeline:
        \\  record: [v]
        \\  file_path: "{s}"
        \\vars:
        \\  v: 0
        \\tasks:
        \\  - name: sweep
        \\    while: "$ITER < 3"
        \\    steps:
        \\      - compute: "$ITER"
        \\        assign: v
        \\      - call: psu.set_voltage
        \\        args:
        \\          voltage: "${{v}}"
    , .{file_path});
}

/// Starts a run of `recipe_name` and waits for it to end. Returns its ID.
fn runToEnd(t: *TestServer, client: *protocol.Client, arena: std.mem.Allocator, recipe_name: []const u8, dry_run: bool) ![]const u8 {
    const run_id = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, recipe_name),
        .dry_run = dry_run,
    })).result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    _ = try TestServer.collectEvents(client, arena);
    _ = (try client.call(arena, .@"run.unsubscribe", .{ .run = run_id })).result;
    return run_id;
}

fn expectFile(client: *protocol.Client, arena: std.mem.Allocator, run_id: []const u8, name: []const u8, expected: []const u8) !void {
    const data = (try client.call(arena, .@"run.file", .{ .run = run_id, .name = name })).result.data;
    try std.testing.expectEqualStrings(expected, try data.decode(arena));
}

test "a run keeps the recipe and adapters it was compiled from, also after operord restarts" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.workspace.writeFile("adapters/psu.yaml", adapter);
    const sweep = recipe("data/{recipe}-{run}.csv");
    try t.workspace.writeFile("recipes/sweep.yaml", sweep);

    try t.start(null);
    const run_id = run_id: {
        var client = try t.connect();
        defer client.deinit();
        const run_id = try runToEnd(&t, &client, arena, "recipes/sweep.yaml", false);

        const got = (try client.call(arena, .@"run.get", .{ .run = run_id })).result;
        const data_file = try std.Io.Dir.path.join(arena, &.{ try t.path(arena, "recipes"), "data", try std.mem.concat(arena, u8, &.{ "sweep-", run_id, ".csv" }) });
        try std.testing.expectEqualStrings(data_file, got.data_file.?);
        try std.testing.expectEqual(@as(usize, 2), got.files.len);
        try std.testing.expectEqualStrings("recipe/sweep.yaml", got.files[0]);
        try std.testing.expectEqualStrings("adapters/psu.yaml", got.files[1]);
        try std.testing.expectEqualStrings("\"v\"\n\"0\"\n\"1\"\n\"2\"\n", try std.Io.Dir.cwd().readFileAlloc(std.testing.io, data_file, arena, .limited(1024)));

        // What the run used stays as it was when the recipe and adapter change.
        try t.workspace.writeFile("recipes/sweep.yaml", "changed");
        try t.workspace.writeFile("adapters/psu.yaml", "changed");
        try expectFile(&client, arena, run_id, "recipe/sweep.yaml", sweep);
        try expectFile(&client, arena, run_id, "adapters/psu.yaml", adapter);
        // Only the files that the run lists can be read.
        for ([_][]const u8{ "run.json", "events.jsonl", "recipe/../run.json", "recipe" }) |name| {
            try std.testing.expectEqual(Code.invalid_params, (try client.call(arena, .@"run.file", .{ .run = run_id, .name = name })).failure.code);
        }
        try std.testing.expectEqual(Code.run_not_found, (try client.call(arena, .@"run.file", .{ .run = "nope", .name = "recipe/sweep.yaml" })).failure.code);
        break :run_id run_id;
    };
    try t.stop();

    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var client = try t.connect();
    defer client.deinit();
    const got = (try client.call(arena, .@"run.get", .{ .run = run_id })).result;
    try std.testing.expect(std.mem.endsWith(u8, got.data_file.?, ".csv"));
    try std.testing.expectEqual(@as(usize, 2), got.files.len);
    try expectFile(&client, arena, run_id, "recipe/sweep.yaml", sweep);
}

test "dry runs keep their files but write no data, and a run never overwrites data" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.workspace.writeFile("adapters/psu.yaml", adapter);
    try t.workspace.writeFile("recipes/fixed.yaml", recipe("fixed.csv"));
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var client = try t.connect();
    defer client.deinit();

    const dry_run_id = try runToEnd(&t, &client, arena, "recipes/fixed.yaml", true);
    const dry_run = (try client.call(arena, .@"run.get", .{ .run = dry_run_id })).result;
    try std.testing.expect(dry_run.data_file == null);
    try std.testing.expectEqual(@as(usize, 2), dry_run.files.len);
    try std.testing.expectError(error.FileNotFound, t.workspace.tmp.dir.statFile(std.testing.io, "recipes/fixed.csv", .{}));

    try t.workspace.writeFile("recipes/fixed.csv", "earlier data\n");
    const refused = (try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/fixed.yaml"),
    })).failure;
    try std.testing.expectEqual(Code.setup_failed, refused.code);
    const exists = refused.data.?.events[0].setup_error.data_file_exists;
    try std.testing.expect(std.mem.endsWith(u8, exists.path, "fixed.csv"));
    // The run that was refused is not listed.
    try std.testing.expectEqual(@as(usize, 1), (try client.call(arena, .@"run.list", .{})).result.runs.len);
}

test "ended runs can be archived and unarchived, broadcast run.updated, and survive restart" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.workspace.writeFile("adapters/psu.yaml", adapter);
    try t.workspace.writeFile("recipes/sweep.yaml", recipe("data/{recipe}-{run}.csv"));

    try t.start(null);
    const run_id = run_id: {
        var client = try t.connect();
        defer client.deinit();
        var observer = try t.connect();
        defer observer.deinit();
        _ = (try observer.call(arena, .@"runs.subscribe", .{})).result;

        const run_id = try runToEnd(&t, &client, arena, "recipes/sweep.yaml", false);
        try std.testing.expect(!(try client.call(arena, .@"run.get", .{ .run = run_id })).result.run.archived);

        // Packaging also broadcasts run.updated before the archive transition.
        while (true) {
            const note = (try observer.next(arena)) orelse return error.UnexpectedEof;
            switch (note) {
                .@"run.updated" => |u| if (u.run.status.isFinal() and std.mem.eql(u8, u.run.packaging orelse "", "ready")) break,
                else => {},
            }
        }

        _ = (try client.call(arena, .@"run.archive", .{ .run = run_id, .archived = true })).result;
        try std.testing.expect((try client.call(arena, .@"run.get", .{ .run = run_id })).result.run.archived);

        const archived_note = (try observer.next(arena)) orelse return error.UnexpectedEof;
        try std.testing.expectEqual(std.meta.Tag(protocol.api.Notification).@"run.updated", std.meta.activeTag(archived_note));
        try std.testing.expect(archived_note.@"run.updated".run.archived);

        try std.testing.expectEqual(Code.run_not_found, (try client.call(arena, .@"run.archive", .{ .run = "missing", .archived = true })).failure.code);
        break :run_id run_id;
    };
    try t.stop();

    // Archived flag persists across operord restart, and can be cleared back to false.
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    var client = try t.connect();
    defer client.deinit();
    try std.testing.expect((try client.call(arena, .@"run.get", .{ .run = run_id })).result.run.archived);

    _ = (try client.call(arena, .@"run.archive", .{ .run = run_id, .archived = false })).result;
    try std.testing.expect(!(try client.call(arena, .@"run.get", .{ .run = run_id })).result.run.archived);
}
