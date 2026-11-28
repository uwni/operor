const std = @import("std");
const recipe_mod = @import("../recipe/root.zig");
const session = @import("session.zig");
const pipeline_mod = @import("pipeline/root.zig");
const step_mod = @import("step.zig");
const expr = @import("../expr.zig");
const event = @import("event.zig");
const thread_priority = @import("thread_priority.zig");

/// Executes tasks sequentially in declaration order until they are done or
/// `stop_requested` is set. Sets `stop_requested` itself when the frame
/// buffer overflows.
pub fn runTasks(
    allocator: std.mem.Allocator,
    compiled_recipe: *const recipe_mod.PrecompiledRecipe,
    instruments: []session.InstrumentRuntime,
    ctx: *session.Context,
    pipeline_runtime: *pipeline_mod.Runtime,
    dry_run: bool,
    stop_requested: *std.atomic.Value(bool),
) !void {
    if (compiled_recipe.tasks.len == 0) return;

    ctx.start_ns = std.Io.Timestamp.now(ctx.io, .awake).toNanoseconds();
    ctx.task_idx = 0;
    ctx.iteration = 0;

    var scratch: step_mod.StepScratch = .init(allocator);
    defer scratch.deinit();

    for (compiled_recipe.tasks, 0..) |*task, task_idx| {
        if (stop_requested.load(.acquire)) break;
        if (try shouldStop(compiled_recipe, ctx, allocator)) break;

        switch (task.kind) {
            .sequential => {
                emitTask(pipeline_runtime, task_idx, task.name);
                try runTask(allocator, compiled_recipe, task_idx, instruments, ctx, pipeline_runtime, dry_run, stop_requested, task.iter, &scratch);
                if (task.iter) ctx.iteration += 1;
            },
            .conditional => |cond| {
                if (try cond.@"if".isTruthy(ctx.resolver(), allocator)) {
                    emitTask(pipeline_runtime, task_idx, task.name);
                    try runTask(allocator, compiled_recipe, task_idx, instruments, ctx, pipeline_runtime, dry_run, stop_requested, task.iter, &scratch);
                    if (task.iter) ctx.iteration += 1;
                }
            },
            .cross_join => |cross_join| {
                emitTask(pipeline_runtime, task_idx, task.name);
                try runCrossJoin(allocator, compiled_recipe, task_idx, &cross_join, instruments, ctx, pipeline_runtime, dry_run, stop_requested, &scratch);
            },
            .loop => |loop_task| {
                emitTask(pipeline_runtime, task_idx, task.name);
                while (true) {
                    if (stop_requested.load(.acquire)) break;
                    if (try shouldStop(compiled_recipe, ctx, allocator)) break;

                    if (!try loop_task.condition.isTruthy(ctx.resolver(), allocator)) break;

                    try runTask(allocator, compiled_recipe, task_idx, instruments, ctx, pipeline_runtime, dry_run, stop_requested, task.iter, &scratch);
                    if (task.iter) ctx.iteration += 1;
                }
            },
        }
    }
}

/// Runs the steps for every combination of the cross join's values, as
/// nested loops in the recipe's order would, until it is done or the run is
/// to stop. A combination whose guard is falsy is skipped.
fn runCrossJoin(
    allocator: std.mem.Allocator,
    compiled_recipe: *const recipe_mod.PrecompiledRecipe,
    task_idx: usize,
    cross_join: *const recipe_mod.CrossJoinTask,
    instruments: []session.InstrumentRuntime,
    ctx: *session.Context,
    pipeline_runtime: *pipeline_mod.Runtime,
    dry_run: bool,
    stop_requested: *std.atomic.Value(bool),
    scratch: *step_mod.StepScratch,
) !void {
    const task = &compiled_recipe.tasks[task_idx];
    // The index of each variable's value in the combination; the last
    // changes fastest.
    const indices = try allocator.alloc(usize, cross_join.axes.len);
    defer allocator.free(indices);
    @memset(indices, 0);
    combinations: while (true) {
        if (stop_requested.load(.acquire)) break;
        if (try shouldStop(compiled_recipe, ctx, allocator)) break;

        for (cross_join.axes, indices) |axis, index| try ctx.setSlot(axis.slot, axis.values[index]);
        const guarded = if (cross_join.@"if") |*guard| try guard.isTruthy(ctx.resolver(), allocator) else true;
        if (guarded) {
            try runTask(allocator, compiled_recipe, task_idx, instruments, ctx, pipeline_runtime, dry_run, stop_requested, task.iter, scratch);
            if (task.iter) ctx.iteration += 1;
        }

        var axis = indices.len;
        while (axis > 0) {
            axis -= 1;
            indices[axis] += 1;
            if (indices[axis] < cross_join.axes[axis].values.len) continue :combinations;
            indices[axis] = 0;
        }
        break;
    }
}

/// Executes all steps for one task iteration.
fn runTask(
    allocator: std.mem.Allocator,
    compiled_recipe: *const recipe_mod.PrecompiledRecipe,
    task_idx: usize,
    instruments: []session.InstrumentRuntime,
    ctx: *session.Context,
    pipeline_runtime: *pipeline_mod.Runtime,
    dry_run: bool,
    stop_requested: *std.atomic.Value(bool),
    emit_frame: bool,
    scratch: *step_mod.StepScratch,
) !void {
    const task = &compiled_recipe.tasks[task_idx];

    ctx.task_idx = task_idx;

    for (task.steps()) |*step| {
        const instrument: ?*session.InstrumentRuntime = switch (step.action) {
            .instrument_call => |ic| &instruments[ic.instrument_idx],
            .compute, .sleep, .parallel => null,
        };
        try step_mod.executeStep(
            allocator,
            instrument,
            step,
            ctx,
            dry_run,
            &pipeline_runtime.events,
            scratch,
            instruments,
            compiled_recipe.float_precision,
        );
    }

    if (emit_frame) {
        if (try captureRecordFrame(allocator, compiled_recipe.record_bindings, ctx)) |frame| {
            var owned_frame = frame;
            if (!pipeline_runtime.publish(&owned_frame)) {
                stop_requested.store(true, .release);
                return;
            }
            // After push, ownership has moved to the ring buffer slot.
        }
    }

    emitLiveValues(allocator, compiled_recipe, task_idx, ctx, pipeline_runtime);
}

/// Reports the current values of the recipe's echo variables.
fn emitLiveValues(
    allocator: std.mem.Allocator,
    compiled_recipe: *const recipe_mod.PrecompiledRecipe,
    task_idx: usize,
    ctx: *const session.Context,
    pipeline_runtime: *pipeline_mod.Runtime,
) void {
    if (compiled_recipe.echo_bindings.len == 0) return;
    const columns = compiled_recipe.pipeline.echo.?.explicit;
    if (columns.len == 0) return;

    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();
    const scratch = arena.allocator();

    const values = scratch.alloc(event.Live.Value, columns.len) catch return;
    for (columns, compiled_recipe.echo_bindings, values) |name, binding, *value| {
        var text: std.Io.Writer.Allocating = .init(scratch);
        ctx.resolveBinding(binding).format(&text.writer) catch return;
        value.* = .{ .name = name, .value = text.written() };
    }

    pipeline_runtime.emit(.{ .live = .{
        .task_index = task_idx,
        .task_name = compiled_recipe.tasks[task_idx].name,
        .values = values,
    } });
}

fn captureRecordFrame(
    allocator: std.mem.Allocator,
    bindings: []const expr.VariableBinding,
    ctx: *const session.Context,
) !?pipeline_mod.Frame {
    if (bindings.len == 0) return null;

    const values = try allocator.alloc(?pipeline_mod.Value, bindings.len);
    var cloned: usize = 0;
    errdefer {
        for (values[0..cloned]) |*value| {
            if (value.*) |*owned| owned.free(allocator);
        }
        allocator.free(values);
    }

    for (bindings, values) |binding, *dst| {
        dst.* = try ctx.resolveBinding(binding).dupe(allocator);
        cloned += 1;
    }

    return .{
        .time_us = @intCast(@divFloor(std.Io.Clock.real.now(ctx.io).nanoseconds, std.time.ns_per_us)),
        .values = values,
    };
}

test "record frame samples bindings in column order" {
    const gpa = std.testing.allocator;
    const initial_values = [_]session.Value{
        .{ .int = 7 },
        .{ .bool = true },
    };
    var ctx: session.Context = try .init(gpa, std.testing.io, &initial_values, &.{});
    defer ctx.deinit();
    ctx.iteration = 3;
    ctx.task_idx = 2;

    const bindings = [_]expr.VariableBinding{
        .{ .slot = 0 },
        .{ .builtin = .iter },
        .{ .slot = 1 },
        .{ .builtin = .task_idx },
    };
    var frame = (try captureRecordFrame(gpa, &bindings, &ctx)).?;
    defer frame.deinit(gpa);

    try std.testing.expect(frame.time_us > 0);
    try std.testing.expectEqual(@as(usize, 4), frame.fieldCount());
    try std.testing.expectEqual(@as(i64, 7), frame.getColumn(0).?.int);
    try std.testing.expectEqual(@as(i64, 3), frame.getColumn(1).?.int);
    try std.testing.expectEqual(true, frame.getColumn(2).?.bool);
    try std.testing.expectEqual(@as(i64, 2), frame.getColumn(3).?.int);
}

test "record frame is omitted when no columns are configured" {
    var ctx: session.Context = try .init(std.testing.allocator, std.testing.io, &.{}, &.{});
    defer ctx.deinit();

    try std.testing.expect(try captureRecordFrame(std.testing.allocator, &.{}, &ctx) == null);
}

/// How long a run's teardown may take. It is checked between steps; an
/// instrument call takes at most the instrument's timeout. operord waits
/// longer than this for its runs when it shuts down.
pub const teardown_timeout: std.Io.Duration = .fromSeconds(20);

pub const SamplerState = struct {
    allocator: std.mem.Allocator,
    compiled_recipe: *const recipe_mod.PrecompiledRecipe,
    instruments: []session.InstrumentRuntime,
    ctx: *session.Context,
    pipeline_runtime: *pipeline_mod.Runtime,
    dry_run: bool,
    /// Asks the sampler to stop at the next task or loop iteration.
    stop_requested: std.atomic.Value(bool) = .init(false),
    /// Set when the sampler thread is about to exit.
    finished: std.Io.Event = .unset,
    result: ?anyerror = null,
    /// A teardown step failed or the teardown ran out of time.
    teardown_failed: bool = false,
};

fn emitTask(pipeline_runtime: *pipeline_mod.Runtime, task_idx: usize, name: []const u8) void {
    pipeline_runtime.emit(.{ .task = .{ .index = task_idx, .name = name } });
}

fn shouldStop(compiled_recipe: *const recipe_mod.PrecompiledRecipe, ctx: *session.Context, allocator: std.mem.Allocator) !bool {
    const stop_expr = compiled_recipe.stop_when orelse return false;
    return try stop_expr.isTruthy(ctx.resolver(), allocator);
}

pub fn runTasksThread(state: *SamplerState) void {
    defer state.finished.set(state.ctx.io);
    var sampler_scope: ?thread_priority.SamplerScope = if (!state.dry_run) .enter() else null;
    defer if (sampler_scope) |*scope| scope.deinit();
    if (sampler_scope) |scope| {
        if (scope.priority == .denied) {
            state.pipeline_runtime.emit(.{ .warning = .sampler_priority_denied });
        }
    }
    runTasks(
        state.allocator,
        state.compiled_recipe,
        state.instruments,
        state.ctx,
        state.pipeline_runtime,
        state.dry_run,
        &state.stop_requested,
    ) catch |err| {
        state.result = err;
    };
    runTeardown(state);
}

/// Runs the recipe's teardown steps, however the tasks ended and also when
/// the run was asked to stop. A step that fails is reported and the steps
/// after it still run; steps that would start after `teardown_timeout` do not.
fn runTeardown(state: *SamplerState) void {
    const steps = state.compiled_recipe.teardown;
    if (steps.len == 0) return;
    const ctx = state.ctx;
    state.pipeline_runtime.emit(.{ .teardown = .{} });

    var scratch: step_mod.StepScratch = .init(state.allocator);
    defer scratch.deinit();
    const deadline: std.Io.Clock.Timestamp = .fromNow(ctx.io, .{ .raw = teardown_timeout, .clock = .awake });
    for (steps, 0..) |*step, step_idx| {
        if (deadline.durationFromNow(ctx.io).raw.nanoseconds <= 0) {
            state.pipeline_runtime.emit(.{ .run_error = .{ .teardown_timed_out = .{ .step = step_idx, .limit_s = @intCast(teardown_timeout.toSeconds()) } } });
            state.teardown_failed = true;
            return;
        }
        const instrument: ?*session.InstrumentRuntime = switch (step.action) {
            .instrument_call => |ic| &state.instruments[ic.instrument_idx],
            .compute, .sleep, .parallel => null,
        };
        step_mod.executeStep(
            state.allocator,
            instrument,
            step,
            ctx,
            state.dry_run,
            &state.pipeline_runtime.events,
            &scratch,
            state.instruments,
            state.compiled_recipe.float_precision,
        ) catch |err| {
            state.pipeline_runtime.emit(.{ .run_error = .{ .teardown_step_failed = .{ .step = step_idx, .err = @errorName(err) } } });
            state.teardown_failed = true;
        };
    }
}
