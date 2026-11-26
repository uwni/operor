//! Tests of Run: the events a run reports, its teardown, cancelling it, and
//! its frames.
const std = @import("std");
const testing = @import("../testing.zig");
const Run = @import("Run.zig");
const Env = @import("Env.zig");
const event = @import("event.zig");
const session = @import("session.zig");
const pipeline_mod = @import("pipeline/root.zig");

const Status = Run.Status;

/// Keeps a copy of every event it receives.
pub const RecordingSink = struct {
    allocator: std.mem.Allocator,
    events: std.ArrayList(event.Event) = .empty,

    const Kind = @typeInfo(event.Event).@"union".tag_type.?;

    pub fn sink(self: *RecordingSink) event.EventSink {
        return .{
            .ptr = self,
            .vtable = &.{ .emit = emit },
        };
    }

    fn emit(ctx: *anyopaque, ev: *const event.Event) void {
        const self: *RecordingSink = @ptrCast(@alignCast(ctx));
        const copy = ev.clone(self.allocator) catch @panic("out of memory");
        self.events.append(self.allocator, copy) catch @panic("out of memory");
    }

    pub fn deinit(self: *RecordingSink) void {
        for (self.events.items) |*ev| ev.deinit(self.allocator);
        self.events.deinit(self.allocator);
    }

    fn kinds(self: *const RecordingSink, buffer: []Kind) []const Kind {
        for (self.events.items, buffer[0..self.events.items.len]) |ev, *kind| kind.* = ev;
        return buffer[0..self.events.items.len];
    }

    fn finalStatus(self: *const RecordingSink) ?Status {
        const last = self.events.getLastOrNull() orelse return null;
        return if (last == .state) last.state.status else null;
    }
};

const endless_recipe =
    \\instruments: {}
    \\pipeline:
    \\  record: all
    \\tasks:
    \\  - name: forever
    \\    while: true
    \\    steps:
    \\      - sleep_ms: 1
;

test "dry run reports its events in order" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/r.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: set
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 5
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, recording.sink());
    defer run.deinit();
    try std.testing.expectEqual(Status.ready, run.status());
    try run.start();
    try run.wait();
    try std.testing.expectEqual(Status.finished, run.status());

    var buffer: [16]RecordingSink.Kind = undefined;
    try std.testing.expectEqualSlices(RecordingSink.Kind, &.{ .plan, .state, .task, .dry_run, .summary, .state }, recording.kinds(&buffer));
    try std.testing.expectEqualStrings("VOLT 5", recording.events.items[3].dry_run.command);
    try std.testing.expectEqual(Status.finished, recording.finalStatus().?);
}

test "a dry run sets its pipeline up as the recipe says" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/r.yaml",
        \\instruments: {}
        \\pipeline:
        \\  buffer_size: 64
        \\  record: all
        \\tasks:
        \\  - name: once
        \\    steps:
        \\      - sleep_ms: 1
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();

    const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, recording.sink());
    defer run.deinit();
    try run.start();
    try run.wait();

    var buffer: [16]RecordingSink.Kind = undefined;
    try std.testing.expectEqualSlices(RecordingSink.Kind, &.{ .plan, .state, .task, .summary, .state }, recording.kinds(&buffer));
    const summary = recording.events.items[3].summary;
    try std.testing.expectEqual(@as(usize, 64), summary.buffer_capacity);
    try std.testing.expectEqual(@as(u64, 0), summary.frame_buffer_overflows);
}

/// Writes a dry-run adapter and a recipe, and returns their absolute paths.
fn writeTeardownRecipe(workspace: *testing.TestWorkspace, recipe: []const u8) !struct { adapter_dir: [:0]u8, recipe_path: [:0]u8 } {
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/r.yaml", recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    errdefer workspace.allocator.free(adapter_dir);
    return .{ .adapter_dir = adapter_dir, .recipe_path = try workspace.realpathAlloc("recipes/r.yaml") };
}

test "teardown runs after the tasks, also after a cancel" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeTeardownRecipe(&workspace,
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: forever
        \\    while: true
        \\    steps:
        \\      - sleep_ms: 1
        \\teardown:
        \\  - call: d1.set_voltage
        \\    args:
        \\      voltage: 0
    );
    defer gpa.free(paths.adapter_dir);
    defer gpa.free(paths.recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();
    const run = try Run.init(gpa, &env, .{ .adapter_dir = paths.adapter_dir, .recipe_path = paths.recipe_path }, recording.sink());
    defer run.deinit();
    try run.start();
    run.cancel();
    try run.wait();

    var buffer: [16]RecordingSink.Kind = undefined;
    const kinds = recording.kinds(&buffer);
    try std.testing.expectEqualSlices(RecordingSink.Kind, &.{ .teardown, .dry_run, .summary, .state }, kinds[kinds.len - 4 ..]);
    try std.testing.expectEqualStrings("VOLT 0", recording.events.items[kinds.len - 3].dry_run.command);
    try std.testing.expectEqual(Status.cancelled, recording.finalStatus().?);
}

test "a failing teardown step is reported, the rest still runs, and the run fails" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeTeardownRecipe(&workspace,
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  zero: 0
        \\  q: 0
        \\tasks:
        \\  - name: once
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 5
        \\teardown:
        \\  - compute: "1 / ${zero}"
        \\    assign: q
        \\  - call: d1.set_voltage
        \\    args:
        \\      voltage: 0
    );
    defer gpa.free(paths.adapter_dir);
    defer gpa.free(paths.recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    var recording: RecordingSink = .{ .allocator = gpa };
    defer recording.deinit();
    const run = try Run.init(gpa, &env, .{ .adapter_dir = paths.adapter_dir, .recipe_path = paths.recipe_path }, recording.sink());
    defer run.deinit();
    try run.start();
    try std.testing.expectError(error.TeardownFailed, run.wait());

    var buffer: [16]RecordingSink.Kind = undefined;
    try std.testing.expectEqualSlices(RecordingSink.Kind, &.{ .plan, .state, .task, .dry_run, .teardown, .run_error, .dry_run, .summary, .state }, recording.kinds(&buffer));
    try std.testing.expectEqual(@as(usize, 0), recording.events.items[5].run_error.teardown_step_failed.step);
    try std.testing.expectEqualStrings("VOLT 0", recording.events.items[6].dry_run.command);
    const final = recording.events.items[8].state;
    try std.testing.expectEqual(Status.failed, final.status);
    try std.testing.expectEqualStrings("TeardownFailed", final.err.?);
}

test "cancelling one run leaves another running" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/forever.yaml", endless_recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/forever.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    const spec: session.RunSpec = .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path };

    var first_events: RecordingSink = .{ .allocator = gpa };
    defer first_events.deinit();
    const first = try Run.init(gpa, &env, spec, first_events.sink());
    defer first.deinit();
    var second_events: RecordingSink = .{ .allocator = gpa };
    defer second_events.deinit();
    const second = try Run.init(gpa, &env, spec, second_events.sink());
    defer second.deinit();

    try first.start();
    try second.start();
    first.cancel();
    try first.wait();
    try std.testing.expectEqual(Status.cancelled, first.status());
    try std.testing.expectEqual(Status.running, second.status());

    second.cancel();
    try second.wait();
    try std.testing.expectEqual(Status.cancelled, second.status());
    try std.testing.expectEqual(Status.cancelled, first_events.finalStatus().?);
    try std.testing.expectEqual(Status.cancelled, second_events.finalStatus().?);
}

test "run cancelled before start finishes as cancelled" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/forever.yaml", endless_recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/forever.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, .discard);
    defer run.deinit();

    run.cancel();
    try run.start();
    try run.wait();
    try std.testing.expectEqual(Status.cancelled, run.status());
}

test "deinit stops a running run" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/forever.yaml", endless_recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/forever.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, .discard);
    try run.start();
    run.deinit();
}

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

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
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

test "a problem in a parallel step is reported as a diagnostic event" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/bad.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  out: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - parallel:
        \\          - compute: "1 / 0"
        \\            assign: out
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/bad.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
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
        try std.testing.expect(ev.diagnostic.item.message == .division_by_zero);
    }
}

test "missing adapter directory is reported as a setup error" {
    const gpa = std.testing.allocator;
    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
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

test "frame subscribers receive every frame of the run" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/count.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  x: 0
        \\tasks:
        \\  - name: count
        \\    while: "$ITER < 3"
        \\    steps:
        \\      - compute: "$ITER * 2"
        \\        assign: x
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/count.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();

    {
        const run = try Run.init(gpa, &env, .{ .adapter_dir = adapter_dir, .recipe_path = recipe_path }, .discard);
        defer run.deinit();
        try std.testing.expectError(error.FrameSubscriptionsDisabled, run.subscribeFrames(16));
    }

    const run = try Run.init(gpa, &env, .{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .frame_subscriptions = true,
    }, .discard);
    defer run.deinit();
    const subscription = try run.subscribeFrames(16);
    defer run.unsubscribeFrames(subscription);

    try run.start();
    try run.wait();

    const x_column = for (run.frameColumns(), 0..) |name, i| {
        if (std.mem.eql(u8, name, "x")) break i;
    } else return error.TestUnexpectedResult;
    var frames: [8]pipeline_mod.Frame = undefined;
    const count = try subscription.receive(&frames);
    defer for (frames[0..count]) |*frame| frame.deinit(gpa);
    for (frames[0..count], 0..) |frame, i| {
        var expected_buf: [8]u8 = undefined;
        const expected = try std.mem.print(&expected_buf, "{d}", .{i * 2});
        try std.testing.expectEqualStrings(expected, frame.getColumn(x_column).?);
    }
    try std.testing.expectError(error.Closed, subscription.receive(&frames));
    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqual(@as(u64, 0), subscription.droppedCount());
}

test "many runs in one process leave nothing behind" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/r.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\  echo: [v]
        \\vars:
        \\  v: 0
        \\tasks:
        \\  - name: sweep
        \\    while: "$ITER < 5"
        \\    steps:
        \\      - compute: "$ITER"
        \\        assign: v
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "${v}"
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var env: Env = .init(std.testing.allocator, std.testing.io, .{ .library = null });
    defer env.deinit();
    for (0..20) |_| {
        var recording: RecordingSink = .{ .allocator = gpa };
        defer recording.deinit();
        const run = try Run.init(gpa, &env, .{
            .adapter_dir = adapter_dir,
            .recipe_path = recipe_path,
            .frame_subscriptions = true,
        }, recording.sink());
        defer run.deinit();
        const subscription = try run.subscribeFrames(4);
        defer run.unsubscribeFrames(subscription);

        try run.start();
        try run.wait();
        try std.testing.expectEqual(Status.finished, recording.finalStatus().?);
    }
}
