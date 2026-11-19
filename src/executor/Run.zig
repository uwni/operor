//! One execution of a recipe. `init` precompiles the recipe and opens its
//! instruments; `start` runs it on its own threads until it finishes, fails
//! or is cancelled. Everything the run reports goes to its `EventSink`.
const Run = @This();

const std = @import("std");
const recipe_mod = @import("../recipe/root.zig");
const visa = @import("../visa/root.zig");
const testing = @import("../testing.zig");
const Env = @import("Env.zig");
const InstrumentRegistry = @import("InstrumentRegistry.zig");
const event = @import("event.zig");
const session = @import("session.zig");
const pipeline_mod = @import("pipeline/root.zig");
const scheduler = @import("scheduler.zig");

pub const Status = event.Status;

allocator: std.mem.Allocator,
env: *Env,
sink: event.EventSink,
compiled: recipe_mod.PrecompiledRecipe,
instruments: []session.InstrumentRuntime,
ctx: session.Context,
/// `pipeline.file_path` resolved against the recipe's directory.
file_path: ?[]u8,
pipeline: pipeline_mod.Runtime,
/// Canonical names of the instruments claimed in `env.registry`. Owned.
claims: [][]u8 = &.{},
sampler: scheduler.SamplerState,
sampler_thread: ?std.Thread = null,
monitor_thread: ?std.Thread = null,
state: std.atomic.Value(Status) = .init(.ready),
cancel_requested: std.atomic.Value(bool) = .init(false),
/// Set once the run has reached a final status.
done: std.Io.Event = .unset,
/// Why the run failed; only read after `done` is set.
err: ?anyerror = null,

/// Prepares a run: loads VISA unless `spec.dry_run`, precompiles the recipe,
/// opens its instruments and sets up the pipeline. Setup errors and recipe
/// diagnostics are reported to `sink`, followed by `error.Diagnosed`.
pub fn init(allocator: std.mem.Allocator, env: *Env, spec: session.RunSpec, sink: event.EventSink) !*Run {
    const run = try allocator.create(Run);
    errdefer allocator.destroy(run);
    run.* = .{
        .allocator = allocator,
        .env = env,
        .sink = sink,
        .compiled = undefined,
        .instruments = &.{},
        .ctx = undefined,
        .file_path = null,
        .pipeline = undefined,
        .sampler = undefined,
    };

    const resource_manager: ?*visa.ResourceManager = if (spec.dry_run) null else try loadVisa(env, sink);

    run.compiled = try precompile(allocator, env.io, spec.adapter_dir, spec.recipe_path, sink);
    errdefer run.compiled.deinit();

    run.instruments = try allocator.alloc(session.InstrumentRuntime, run.compiled.instruments.count());
    @memset(run.instruments, .{ .handle = null });
    errdefer run.closeInstruments();
    if (resource_manager) |rm| {
        try run.claimInstruments(rm, spec.owner);
        try run.openInstruments(rm);
    }

    run.ctx = try .init(allocator, env.io, run.compiled.initial_values, run.compiled.list_slot_capacities);
    errdefer run.ctx.deinit();

    var config = pipeline_mod.resolveConfig(&run.compiled.pipeline, &spec);
    if (config.file_path) |path| {
        run.file_path = try resolveConfiguredPath(allocator, spec.recipe_path, path);
        config.file_path = run.file_path;
    }
    errdefer if (run.file_path) |path| allocator.free(path);

    run.pipeline = try .init(allocator, env.io, config, run.frameColumns(), sink);
    run.sampler = .{
        .allocator = allocator,
        .compiled_recipe = &run.compiled,
        .instruments = run.instruments,
        .ctx = &run.ctx,
        .pipeline_runtime = &run.pipeline,
        .dry_run = spec.dry_run,
    };
    sink.emit(&.{ .plan = .{ .expected_iterations = run.compiled.expected_iterations } });
    return run;
}

/// Cancels the run if it is still running, waits for it to finish, and frees it.
pub fn deinit(run: *Run) void {
    if (run.monitor_thread) |thread| {
        run.cancel();
        thread.join();
    }
    std.debug.assert(run.sampler_thread == null);
    run.pipeline.deinit();
    run.ctx.deinit();
    run.closeInstruments();
    if (run.file_path) |path| run.allocator.free(path);
    run.compiled.deinit();
    run.allocator.destroy(run);
}

/// Starts executing the recipe. Call at most once. If starting fails the run
/// is already finished (failed) when this returns.
pub fn start(run: *Run) !void {
    std.debug.assert(run.monitor_thread == null);
    try run.pipeline.start();
    // From here until the pipeline finishes, events must go through its queue.
    run.pipeline.emit(.{ .state = .{ .status = .running } });
    _ = run.state.cmpxchgStrong(.ready, .running, .acq_rel, .monotonic);
    if (run.cancel_requested.load(.acquire)) run.cancel();

    var monitor: pipeline_mod.MonitorState = .{};
    run.sampler_thread = std.Thread.spawn(.{}, scheduler.runTasksThread, .{&run.sampler}) catch |err| {
        run.finish(&monitor, err);
        return err;
    };
    run.monitor_thread = std.Thread.spawn(.{}, monitorMain, .{run}) catch |err| {
        run.cancel();
        run.finish(&monitor, err);
        return err;
    };
}

/// Asks the run to stop at its next safe point: between tasks and between
/// loop iterations. Uses only atomic operations, so any thread and any signal
/// handler may call it. Has no effect after the run has finished.
pub fn cancel(run: *Run) void {
    run.cancel_requested.store(true, .release);
    run.sampler.stop_requested.store(true, .release);
    _ = run.state.cmpxchgStrong(.running, .stopping, .acq_rel, .monotonic);
}

/// Blocks until the run has finished and returns the error it failed with.
/// A cancelled run returns normally. Only call after `start`.
pub fn wait(run: *Run) !void {
    run.done.waitUncancelable(run.env.io);
    if (run.err) |err| return err;
}

pub fn status(run: *const Run) Status {
    return run.state.load(.acquire);
}

/// Names of the values in each frame, in column order.
pub fn frameColumns(run: *const Run) []const []const u8 {
    return run.compiled.pipeline.record.?.explicit;
}

/// Number of frames the run has produced. Zero unless frames can be subscribed to.
pub fn frameCount(run: *const Run) u64 {
    const hub = run.pipeline.hub orelse return 0;
    return hub.frameCount();
}

/// Returns a copy of the latest frame, or null before the first frame and
/// when frames cannot be subscribed to.
pub fn latestFrame(run: *const Run, allocator: std.mem.Allocator) !?pipeline_mod.Frame {
    const hub = run.pipeline.hub orelse return null;
    return hub.latest(allocator);
}

/// Subscribes to the frames produced from now on. Requires
/// `RunSpec.frame_subscriptions` or `pipeline.api_port`. Once the run has
/// finished and every frame was delivered, the subscription is closed.
pub fn subscribeFrames(run: *Run, buffer_size: usize) !*pipeline_mod.Subscription {
    return run.pipeline.subscribeFrames(buffer_size);
}

/// Frees a subscription. Must happen before the run is freed.
pub fn unsubscribeFrames(run: *Run, subscription: *pipeline_mod.Subscription) void {
    run.pipeline.unsubscribeFrames(subscription);
}

/// Checks the pipeline for warnings until the sampler exits, then finishes the run.
fn monitorMain(run: *Run) void {
    var monitor: pipeline_mod.MonitorState = .{};
    const interval: std.Io.Timeout = .{ .duration = .{
        .raw = .fromNanoseconds(pipeline_mod.monitor_interval_ns),
        .clock = .awake,
    } };
    while (true) {
        run.pipeline.emitWarnings(&monitor);
        run.sampler.finished.waitTimeout(run.env.io, interval) catch |err| switch (err) {
            error.Timeout => continue,
            error.Canceled => {},
        };
        break;
    }
    run.finish(&monitor, null);
}

/// Waits for the sampler, shuts the pipeline down, and publishes the final status.
fn finish(run: *Run, monitor: *pipeline_mod.MonitorState, start_err: ?anyerror) void {
    if (run.sampler_thread) |thread| {
        thread.join();
        run.sampler_thread = null;
    }
    run.pipeline.finish(monitor);
    // Before the final state is reported: once a client sees the run ended,
    // its instruments are free for the next run.
    run.closeInstruments();

    var err = start_err;
    if (err == null) err = run.sampler.result;
    if (err == null) err = run.pipeline.workerResult();
    // A failed teardown may have left an instrument in an unsafe state, so
    // the run fails, unless it already failed for another reason.
    if (err == null and run.sampler.teardown_failed) err = error.TeardownFailed;
    const final_status: Status = if (err != null)
        .failed
    else if (run.cancel_requested.load(.acquire))
        .cancelled
    else
        .finished;
    run.err = err;
    run.state.store(final_status, .release);
    run.sink.emit(&.{ .state = .{
        .status = final_status,
        .err = if (err) |e| @errorName(e) else null,
    } });
    run.done.set(run.env.io);
}

/// Loads VISA through `env` if it is not loaded yet. A library that cannot
/// be loaded is reported as a `setup_error` event, followed by `error.Diagnosed`.
pub fn loadVisa(env: *Env, sink: event.EventSink) !*visa.ResourceManager {
    var load_diag: visa.loader.LoadDiagnostic = .{};
    return env.resourceManager(&load_diag) catch |err| switch (err) {
        error.VisaLibraryNotFound, error.VisaSymbolMissing => {
            sink.emit(&.{ .setup_error = .{ .visa_library = .{
                .path = load_diag.path,
                .symbol = load_diag.symbol,
            } } });
            return error.Diagnosed;
        },
        else => |other| return other,
    };
}

/// Precompiles a recipe the way `init` does: an adapter directory that cannot
/// be opened is reported as a `setup_error` event and recipe problems as
/// `diagnostic` events, followed by `error.Diagnosed`.
pub fn precompile(
    allocator: std.mem.Allocator,
    io: std.Io,
    adapter_dir_path: []const u8,
    recipe_path: []const u8,
    sink: event.EventSink,
) !recipe_mod.PrecompiledRecipe {
    const adapter_dir = recipe_mod.openAdapterDir(io, adapter_dir_path) catch |err| {
        sink.emit(&.{ .setup_error = .{ .adapter_dir = .{ .path = adapter_dir_path, .err = @errorName(err) } } });
        return error.Diagnosed;
    };
    defer adapter_dir.close(io);

    var diagnostics: event.DiagnosticEvents = .{ .sink = sink, .file_path = recipe_path };
    return recipe_mod.precompile(allocator, io, adapter_dir, recipe_path, diagnostics.reporter());
}

/// Claims the recipe's instruments in the process's registry, as `owner`.
/// One that another run or session of the process uses is reported as a
/// `setup_error` event, followed by `error.Diagnosed`.
fn claimInstruments(run: *Run, rm: *const visa.ResourceManager, owner: []const u8) !void {
    const compiled = &run.compiled.instruments;
    const names = try run.allocator.alloc([]u8, compiled.count());
    var named: usize = 0;
    errdefer {
        for (names[0..named]) |name| run.allocator.free(name);
        run.allocator.free(names);
    }
    for (compiled.values(), names) |*instrument, *name| {
        name.* = try rm.canonicalName(run.allocator, instrument.resource);
        named += 1;
    }

    var arena: std.heap.ArenaAllocator = .init(run.allocator);
    defer arena.deinit();
    var conflict: InstrumentRegistry.Conflict = undefined;
    run.env.registry.claim(names, owner, arena.allocator(), &conflict) catch |err| switch (err) {
        error.InUse => {
            run.sink.emit(&.{ .setup_error = .{ .instrument_in_use = .{
                .instrument = compiled.keys()[conflict.index],
                .resource = compiled.values()[conflict.index].resource,
                .owner = conflict.owner,
            } } });
            return error.Diagnosed;
        },
        else => |e| return e,
    };
    run.claims = names;
}

/// Opens a VISA session for every instrument of the recipe, each with the
/// instrument's exclusive lock. An instrument that cannot be opened is
/// reported as a `setup_error` event, followed by `error.Diagnosed`.
fn openInstruments(run: *Run, rm: *const visa.ResourceManager) !void {
    const compiled = &run.compiled.instruments;
    for (compiled.keys(), compiled.values(), run.instruments) |name, *compiled_instrument, *runtime| {
        var instr: visa.Instrument = .init(rm.session, rm.vtable);
        instr.open(run.allocator, compiled_instrument.resource, compiled_instrument.options) catch |err| switch (err) {
            error.OutOfMemory => |e| return e,
            else => {
                run.sink.emit(&.{ .setup_error = .{ .instrument_open = .{
                    .instrument = name,
                    .resource = compiled_instrument.resource,
                    .err = @errorName(err),
                } } });
                return error.Diagnosed;
            },
        };
        runtime.handle = instr;
    }
}

/// Closes the instruments, which releases their locks, and gives back their
/// claims. Once the run has ended there are none left.
fn closeInstruments(run: *Run) void {
    for (run.instruments) |*runtime| {
        if (runtime.handle) |*instr| instr.deinit();
    }
    run.allocator.free(run.instruments);
    run.instruments = &.{};
    run.env.registry.release(run.claims);
    for (run.claims) |name| run.allocator.free(name);
    run.allocator.free(run.claims);
    run.claims = &.{};
}

fn resolveConfiguredPath(allocator: std.mem.Allocator, recipe_path: []const u8, configured_path: []const u8) ![]u8 {
    if (std.fs.path.isAbsolute(configured_path)) {
        return allocator.dupe(u8, configured_path);
    }

    const recipe_dir = std.fs.path.dirname(recipe_path) orelse ".";
    return std.fs.path.join(allocator, &.{ recipe_dir, configured_path });
}

/// Keeps a copy of every event it receives.
const RecordingSink = struct {
    allocator: std.mem.Allocator,
    events: std.ArrayList(event.Event) = .empty,

    const Kind = @typeInfo(event.Event).@"union".tag_type.?;

    fn sink(self: *RecordingSink) event.EventSink {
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

    fn deinit(self: *RecordingSink) void {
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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
    }
}

test "missing adapter directory is reported as a setup error" {
    const gpa = std.testing.allocator;
    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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

    var env: Env = .init(std.testing.allocator, std.testing.io, null);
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
