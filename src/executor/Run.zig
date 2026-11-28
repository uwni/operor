//! One execution of a recipe. `init` precompiles the recipe and opens its
//! instruments; `start` runs it on its own threads until it finishes, fails
//! or is cancelled. Everything the run reports goes to its `EventSink`.
const Run = @This();

const std = @import("std");
const protocol = @import("protocol");
const recipe_mod = @import("../recipe/root.zig");
const visa = @import("../visa/root.zig");
const RunStore = @import("../store/RunStore.zig");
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
/// Unique ID of this run (from `spec.id` or generated UTC timestamped ID). Owned.
id: []u8,
compiled: recipe_mod.PrecompiledRecipe,
instruments: []session.InstrumentRuntime,
ctx: session.Context,
/// The data file: `pipeline.file_path` with its placeholders filled in,
/// resolved against the recipe's directory. Null in dry runs.
file_path: ?[]u8,
/// Qualified database table (`<schema>.<table>`) prepared in `env.store`.
/// Null when database storage is disabled or in dry runs.
database_table: ?[]u8 = null,
/// True once `env.store.finishRun` has been called for this run.
store_finished: bool = false,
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

/// Prepares a run: precompiles the recipe, checks database availability, loads
/// VISA and opens instruments unless `spec.dry_run`, prepares optional
/// database storage, and sets up the pipeline (including any data file). Setup
/// errors and recipe diagnostics are reported to `sink`, followed by
/// `error.Diagnosed`.
pub fn init(allocator: std.mem.Allocator, env: *Env, spec: session.RunSpec, sink: event.EventSink) !*Run {
    const run = try allocator.create(Run);
    errdefer allocator.destroy(run);

    const created_at_ms = spec.created_at_ms orelse std.Io.Clock.real.now(env.io).toMilliseconds();
    const run_id = if (spec.id) |given|
        try allocator.dupe(u8, given)
    else blk: {
        var id_buf: [protocol.Utc.run_id_len]u8 = undefined;
        break :blk try allocator.dupe(u8, try protocol.Utc.generateRunId(env.io, created_at_ms, &id_buf));
    };
    errdefer allocator.free(run_id);

    run.* = .{
        .allocator = allocator,
        .env = env,
        .sink = sink,
        .id = run_id,
        .compiled = undefined,
        .instruments = &.{},
        .ctx = undefined,
        .file_path = null,
        .pipeline = undefined,
        .sampler = undefined,
    };

    run.compiled = try precompile(allocator, env.io, spec.adapter_dir, spec.recipe_path, null, sink);
    errdefer run.compiled.deinit();

    const db_cfg = if (!spec.dry_run) run.compiled.pipeline.database else null;
    const db_enabled = if (db_cfg) |d| d.isEnabled() else false;
    if (db_enabled and env.store == null) {
        sink.emit(&.{ .setup_error = .database_not_configured });
        return error.Diagnosed;
    }

    const resource_manager: ?*visa.ResourceManager = if (spec.dry_run) null else try loadVisa(env, sink);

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
    config.api_host = env.api_host;
    if (!spec.dry_run) if (config.file_path) |configured| {
        run.file_path = try dataFilePath(allocator, run.id, spec.recipe_path, configured);
    };
    errdefer if (run.file_path) |path| allocator.free(path);
    config.file_path = run.file_path;

    var prepared_sink: ?pipeline_mod.FrameSink = null;
    errdefer {
        if (prepared_sink) |extra| extra.destroy();
        if (run.database_table) |table| {
            run.finishStore(.failed, "SetupFailed");
            allocator.free(table);
        }
    }
    if (db_enabled) {
        const prepared = try run.prepareStore(env.store.?, &spec, db_cfg.?, created_at_ms, config.buffer_size);
        run.database_table = prepared.table_name;
        prepared_sink = prepared.sink;
        config.extra_sink = prepared.sink;
    }

    run.pipeline = try .init(allocator, env.io, config, run.frameColumns(), sink);
    // Ownership of `prepared_sink` has transferred to `run.pipeline`.
    prepared_sink = null;
    run.sampler = .{
        .allocator = allocator,
        .compiled_recipe = &run.compiled,
        .instruments = run.instruments,
        .ctx = &run.ctx,
        .pipeline_runtime = &run.pipeline,
        .dry_run = spec.dry_run,
    };
    sink.emit(&.{ .plan = .{
        .expected_iterations = run.compiled.expected_iterations,
        .data_file = run.file_path,
        .database_table = run.database_table,
    } });
    pipeline_mod.emitBufferSizeNotice(sink, &run.compiled.pipeline, &spec, config.buffer_size);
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
    run.finishStore(.cancelled, null);
    run.ctx.deinit();
    run.closeInstruments();
    if (run.database_table) |table| run.allocator.free(table);
    if (run.file_path) |path| run.allocator.free(path);
    run.compiled.deinit();
    run.allocator.free(run.id);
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

/// Qualified database table (`<schema>.<table>`) prepared for this run, or null.
pub fn databaseTable(run: *const Run) ?[]const u8 {
    return run.database_table;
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
        if (run.pipeline.shouldStop()) run.sampler.stop_requested.store(true, .release);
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
    const err_name: ?[]const u8 = if (err) |e| @errorName(e) else null;
    run.finishStore(final_status, err_name);
    run.err = err;
    run.state.store(final_status, .release);
    run.sink.emit(&.{ .state = .{
        .status = final_status,
        .err = err_name,
    } });
    run.done.set(run.env.io);
}

fn prepareStore(
    run: *Run,
    store: RunStore,
    spec: *const session.RunSpec,
    db_cfg: recipe_mod.database.DatabaseConfig,
    created_at_ms: i64,
    buffer_size: usize,
) !RunStore.PreparedRun {
    var arena_state: std.heap.ArenaAllocator = .init(run.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const adapters = try arena.alloc(RunStore.AdapterSnapshot, run.compiled.adapter_sources.count());
    for (run.compiled.adapter_sources.keys(), run.compiled.adapter_sources.values(), adapters) |name, source, *out| {
        out.* = .{ .name = name, .source = source };
    }
    const meta: RunStore.RunMeta = .{
        .run_id = run.id,
        .recipe_name = std.Io.Dir.path.basename(spec.recipe_path),
        .recipe_path = spec.recipe_path,
        .recipe_source = run.compiled.source,
        .adapters = adapters,
        .owner = spec.user,
        .note = spec.note,
        .dry_run = spec.dry_run,
        .created_at_ms = created_at_ms,
        .schema_override = db_cfg.schema(),
        .table_prefix = db_cfg.prefix(),
        .columns = run.frameColumns(),
        .column_types = run.compiled.record_types,
        .buffer_size = buffer_size,
    };
    var problem: RunStore.PrepareProblem = .{ .server = store.name() };
    return store.prepareRun(run.allocator, &meta, arena, &problem) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        run.sink.emit(&.{ .setup_error = .{ .database = .{
            .server = if (problem.server.len > 0) problem.server else store.name(),
            .err = if (problem.err.len > 0) problem.err else @errorName(err),
        } } });
        return error.Diagnosed;
    };
}

fn finishStore(run: *Run, final_status: Status, err_name: ?[]const u8) void {
    if (run.store_finished or run.database_table == null) return;
    run.store_finished = true;
    const store = run.env.store orelse return;
    store.finishRun(&.{
        .run_id = run.id,
        .status = final_status,
        .finished_at_ms = std.Io.Clock.real.now(run.env.io).toMilliseconds(),
        .err = err_name,
    });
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
/// `diagnostic` events, followed by `error.Diagnosed`. `source`, when given,
/// is the recipe's content, compiled instead of the file at `recipe_path`.
pub fn precompile(
    allocator: std.mem.Allocator,
    io: std.Io,
    adapter_dir_path: []const u8,
    recipe_path: []const u8,
    source: ?[]const u8,
    sink: event.EventSink,
) !recipe_mod.PrecompiledRecipe {
    const adapter_dir = recipe_mod.openAdapterDir(io, adapter_dir_path) catch |err| {
        sink.emit(&.{ .setup_error = .{ .adapter_dir = .{ .path = adapter_dir_path, .err = @errorName(err) } } });
        return error.Diagnosed;
    };
    defer adapter_dir.close(io);

    var diagnostics: event.DiagnosticEvents = .{ .sink = sink, .file_path = recipe_path };
    return recipe_mod.precompile(allocator, io, adapter_dir, recipe_path, source, diagnostics.reporter());
}

/// Like `precompile`, and also builds the recipe's outline in `outline_arena`
/// whenever the document parses, even if later checks fail.
pub fn precompilePreview(
    allocator: std.mem.Allocator,
    outline_arena: std.mem.Allocator,
    io: std.Io,
    adapter_dir_path: []const u8,
    recipe_path: []const u8,
    source: ?[]const u8,
    sink: event.EventSink,
) !recipe_mod.PreviewResult {
    const adapter_dir = recipe_mod.openAdapterDir(io, adapter_dir_path) catch |err| {
        sink.emit(&.{ .setup_error = .{ .adapter_dir = .{ .path = adapter_dir_path, .err = @errorName(err) } } });
        return .{};
    };
    defer adapter_dir.close(io);

    var diagnostics: event.DiagnosticEvents = .{ .sink = sink, .file_path = recipe_path };
    return recipe_mod.precompilePreview(allocator, outline_arena, io, adapter_dir, recipe_path, source, diagnostics.reporter());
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

/// `configured`, the recipe's `pipeline.file_path`, with `run_id` and
/// `recipe_path`'s stem in place of `{run}` and `{recipe}`, resolved against
/// the recipe's directory.
fn dataFilePath(allocator: std.mem.Allocator, run_id: []const u8, recipe_path: []const u8, configured: []const u8) ![]u8 {
    const expanded = try recipe_mod.data_file.expand(allocator, configured, .{
        .run = run_id,
        .recipe = std.Io.Dir.path.stem(recipe_path),
    });
    defer allocator.free(expanded);
    return resolveConfiguredPath(allocator, recipe_path, expanded);
}

fn resolveConfiguredPath(allocator: std.mem.Allocator, recipe_path: []const u8, configured_path: []const u8) ![]u8 {
    if (std.Io.Dir.path.isAbsolute(configured_path)) {
        return allocator.dupe(u8, configured_path);
    }

    const recipe_dir = std.Io.Dir.path.dirname(recipe_path) orelse ".";
    return std.Io.Dir.path.join(allocator, &.{ recipe_dir, configured_path });
}
