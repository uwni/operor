//! Tests of the requests operord serves: runs and their events, the list of
//! runs, errors and recipes, through clients of a TestServer. Sessions have
//! theirs in session_test.zig.
const std = @import("std");
const protocol = @import("protocol");
const TestServer = @import("TestServer.zig");

const api = protocol.api;
const collectEvents = TestServer.collectEvents;
const dry_run_events = TestServer.dry_run_events;

test "a client starts a dry run and receives its events, and another one resumes" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.writeDryRunRecipe();

    var client = try t.connect();
    defer client.deinit();
    const started = try client.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/r.yaml"),
        .dry_run = true,
    });
    const run_id = started.result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    const all = try collectEvents(&client, arena);
    try std.testing.expectEqualSlices(std.meta.Tag(protocol.event.Event), &dry_run_events, all.kinds);
    for (all.seqs, 1..) |seq, expected| try std.testing.expectEqual(@as(u64, expected), seq);

    // A second client that already saw the first four events gets the rest.
    var second = try t.connect();
    defer second.deinit();
    _ = (try second.call(arena, .@"run.subscribe", .{ .run = run_id, .from_seq = 5 })).result;
    const rest = try collectEvents(&second, arena);
    try std.testing.expectEqualSlices(u64, all.seqs[4..], rest.seqs);

    const listed = (try client.call(arena, .@"run.list", .{})).result.runs;
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqual(protocol.event.Status.finished, listed[0].status);
    const got = (try client.call(arena, .@"run.get", .{ .run = run_id })).result;
    try std.testing.expectEqual(@as(u64, 3), got.frame_count);
    try std.testing.expect(got.summary != null);

    try std.testing.expectEqual(protocol.rpc.Code.already_subscribed, (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).failure.code);
    _ = (try client.call(arena, .@"run.unsubscribe", .{ .run = run_id })).result;
    _ = (try client.call(arena, .@"run.remove", .{ .run = run_id })).result;
    try std.testing.expectEqual(protocol.rpc.Code.run_not_found, (try client.call(arena, .@"run.get", .{ .run = run_id })).failure.code);
}

/// Reads `run.updated` notifications for run `run_id` until it has status
/// `until`, and returns the statuses seen. Updates of other runs are
/// skipped: a run that has just ended is reported again once its end is
/// recorded, which may be after the follower subscribed.
fn collectUpdates(client: *protocol.Client, arena: std.mem.Allocator, run_id: []const u8, until: protocol.event.Status) ![]protocol.event.Status {
    var statuses: std.ArrayList(protocol.event.Status) = .empty;
    while (try client.next(arena)) |notification| {
        const info = switch (notification) {
            .@"run.updated" => |updated| updated.run,
            else => return error.UnexpectedNotification,
        };
        if (!std.mem.eql(u8, run_id, info.id)) continue;
        try statuses.append(arena, info.status);
        if (info.status == until) return statuses.items;
    }
    return error.ConnectionClosed;
}

test "a client follows the list of runs as they start, stop and are removed" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.writeDryRunRecipe();
    try t.workspace.writeFile("recipes/forever.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: forever
        \\    while: true
        \\    steps:
        \\      - sleep_ms: 1
    );
    const adapters = try t.path(arena, "adapters");

    var client = try t.connect();
    defer client.deinit();
    const finished_id = (try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/r.yaml"), .dry_run = true })).result.run;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = finished_id })).result;
    _ = try collectEvents(&client, arena);

    var follower = try t.connect();
    defer follower.deinit();
    const listed = (try follower.call(arena, .@"runs.subscribe", .{})).result.runs;
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqualStrings(finished_id, listed[0].id);
    try std.testing.expectEqual(protocol.rpc.Code.already_subscribed, (try follower.call(arena, .@"runs.subscribe", .{})).failure.code);

    // A run another client starts shows up, and so does its cancellation.
    const run_id = (try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/forever.yaml"), .dry_run = true })).result.run;
    try std.testing.expectEqual(protocol.event.Status.running, (try collectUpdates(&follower, arena, run_id, .running))[0]);
    _ = (try client.call(arena, .@"run.cancel", .{ .run = run_id })).result;
    const statuses = try collectUpdates(&follower, arena, run_id, .cancelled);
    for (statuses[0 .. statuses.len - 1]) |seen| try std.testing.expectEqual(protocol.event.Status.stopping, seen);

    // Once a run is reported to have ended, it can be removed.
    _ = (try client.call(arena, .@"run.remove", .{ .run = run_id })).result;
    while (try follower.next(arena)) |notification| switch (notification) {
        // The end may be reported twice: when it is logged and when it is recorded.
        .@"run.updated" => |updated| try std.testing.expectEqual(protocol.event.Status.cancelled, updated.run.status),
        .@"run.removed" => |removed| {
            try std.testing.expectEqualStrings(run_id, removed.run);
            break;
        },
        else => return error.UnexpectedNotification,
    } else return error.ConnectionClosed;
}

test "requests that cannot be served are answered with errors" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.workspace.makePath("adapters");
    try t.workspace.writeFile("recipes/bad.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    if: "1 / 0"
        \\    steps: []
    );
    try t.workspace.writeFile("recipes/forever.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: forever
        \\    while: true
        \\    steps:
        \\      - sleep_ms: 1
    );

    // Without a successful hello, only the status and shutdown work.
    var greeted_late: protocol.Client = try .connect(std.testing.io, std.testing.allocator, t.runtime_dir.socket_path);
    defer greeted_late.deinit();
    try std.testing.expectEqual(protocol.rpc.Code.hello_required, (try greeted_late.call(arena, .@"run.list", .{})).failure.code);
    try std.testing.expectEqual(protocol.rpc.Code.protocol_mismatch, (try greeted_late.call(arena, .hello, .{ .protocol = api.version + 1, .client = "future" })).failure.code);
    try std.testing.expectEqualStrings("test", (try greeted_late.call(arena, .@"daemon.status", .{})).result.version);

    var client = try t.connect();
    defer client.deinit();
    const adapters = try t.path(arena, "adapters");

    const relative = try client.call(arena, .@"run.start", .{ .adapter_dir = "adapters", .recipe = "/r.yaml" });
    try std.testing.expectEqual(protocol.rpc.Code.invalid_params, relative.failure.code);

    // Recipe problems come back as the events `operor run` would print.
    const bad = try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/bad.yaml"), .dry_run = true });
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, bad.failure.code);
    const events = bad.failure.data.?.events;
    try std.testing.expect(events.len > 0);
    for (events) |ev| try std.testing.expect(ev == .diagnostic);
    const preview = try client.call(arena, .@"recipe.preview", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/bad.yaml") });
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, preview.failure.code);

    // A run in progress blocks removal and a plain shutdown, until it is cancelled.
    const run_id = (try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = try t.path(arena, "recipes/forever.yaml"), .dry_run = true })).result.run;
    try std.testing.expectEqual(protocol.rpc.Code.run_active, (try client.call(arena, .@"run.remove", .{ .run = run_id })).failure.code);
    try std.testing.expectEqual(protocol.rpc.Code.run_active, (try client.call(arena, .@"daemon.shutdown", .{})).failure.code);
    try std.testing.expectEqual(@as(usize, 1), (try client.call(arena, .@"daemon.status", .{})).result.active_runs);
    _ = (try client.call(arena, .@"run.cancel", .{ .run = run_id })).result;
    _ = (try client.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    const cancelled = try collectEvents(&client, arena);
    try std.testing.expectEqual(std.meta.Tag(protocol.event.Event).state, cancelled.kinds[cancelled.kinds.len - 1]);
    try std.testing.expectEqual(protocol.event.Status.cancelled, (try client.call(arena, .@"run.get", .{ .run = run_id })).result.run.status);
}

test "a client describes the adapters and checks a recipe it has not saved" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.writeDryRunRecipe();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    const adapters = try t.path(arena, "adapters");
    const recipe = try t.path(arena, "recipes/r.yaml");

    const described = (try client.call(arena, .@"adapters.describe", .{ .adapter_dir = adapters })).result;
    try std.testing.expectEqual(@as(usize, 1), described.adapters.len);
    const command = described.adapters[0].commands[0];
    try std.testing.expectEqualStrings("set_voltage", command.name);
    try std.testing.expectEqual(api.ArgType.float, command.args[0].type);
    try std.testing.expectEqual(protocol.rpc.Code.invalid_params, (try client.call(arena, .@"adapters.describe", .{ .adapter_dir = "adapters" })).failure.code);
    const missing = (try client.call(arena, .@"adapters.describe", .{ .adapter_dir = "/nonexistent/adapters" })).failure;
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, missing.code);
    try std.testing.expect(missing.data.?.events[0] == .setup_error);

    // The source is compiled instead of the file, which still names the
    // diagnostics, and they say which task and step they are about.
    const edited =
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: only
        \\    steps:
        \\      - sleep_ms: 1
    ;
    const preview = (try client.call(arena, .@"recipe.preview", .{ .adapter_dir = adapters, .recipe = recipe, .source = edited })).result;
    try std.testing.expect(std.mem.indexOf(u8, preview.text, "Instruments: 0") != null);
    try std.testing.expectEqual(@as(usize, 1), preview.outline.tasks.len);
    try std.testing.expect(preview.outline.tasks[0].iter);
    try std.testing.expect(!preview.outline.allows_nested_parallel);
    const broken =
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  v: 0
        \\tasks:
        \\  - name: only
        \\    steps:
        \\      - sleep_ms: 1
        \\      - compute: "${missing} + 1"
        \\        assign: v
    ;
    const failure = (try client.call(arena, .@"recipe.preview", .{ .adapter_dir = adapters, .recipe = recipe, .source = broken })).failure;
    try std.testing.expectEqual(protocol.rpc.Code.setup_failed, failure.code);
    const diagnostic = failure.data.?.events[0].diagnostic;
    try std.testing.expectEqualStrings(recipe, diagnostic.file_path);
    try std.testing.expectEqual(@as(?usize, 0), diagnostic.item.context.task_idx);
    try std.testing.expectEqual(@as(?usize, 1), diagnostic.item.context.step_idx);
    // Even when precompile reports fatal diagnostics, the outline is returned for the editor.
    const partial = failure.data.?.outline orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), partial.steps.len);
    try std.testing.expectEqualStrings("missing", partial.steps[1].reads[0].variable);
    try std.testing.expectEqualStrings("v", partial.steps[1].assigns[0].variable);
}

test "ownership guard restricts cancel and remove to owner or admin" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});
    try t.workspace.makePath("adapters");
    try t.workspace.writeFile("recipes/forever.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: forever
        \\    while: true
        \\    steps:
        \\      - sleep_ms: 1
    );

    var alice = try t.connectAs("alice", .user);
    defer alice.deinit();
    var bob = try t.connectAs("bob", .user);
    defer bob.deinit();
    var admin = try t.connectAs("carol", .admin);
    defer admin.deinit();

    const run_id = (try alice.call(arena, .@"run.start", .{
        .adapter_dir = try t.path(arena, "adapters"),
        .recipe = try t.path(arena, "recipes/forever.yaml"),
        .dry_run = true,
        .note = "alice sweep",
    })).result.run;

    const got = (try bob.call(arena, .@"run.get", .{ .run = run_id })).result;
    try std.testing.expectEqualStrings("alice", got.run.owner.?);
    try std.testing.expectEqualStrings("alice sweep", got.run.note.?);

    // Non-owner user cannot cancel or remove Alice's run.
    try std.testing.expectEqual(protocol.rpc.Code.permission_denied, (try bob.call(arena, .@"run.cancel", .{ .run = run_id })).failure.code);
    try std.testing.expectEqual(protocol.rpc.Code.permission_denied, (try bob.call(arena, .@"run.remove", .{ .run = run_id })).failure.code);

    // Owner can cancel; admin can remove.
    _ = (try alice.call(arena, .@"run.cancel", .{ .run = run_id })).result;
    _ = (try alice.call(arena, .@"run.subscribe", .{ .run = run_id })).result;
    _ = try collectEvents(&alice, arena);
    try std.testing.expectEqual(protocol.rpc.Code.permission_denied, (try bob.call(arena, .@"run.remove", .{ .run = run_id })).failure.code);
    _ = (try admin.call(arena, .@"run.remove", .{ .run = run_id })).result;
}
