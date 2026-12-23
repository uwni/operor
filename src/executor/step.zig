const std = @import("std");
const recipe_mod = @import("../recipe/root.zig");
const session = @import("session.zig");
const expr = @import("../expr.zig");
const parallel_mod = @import("parallel.zig");
const EventQueue = @import("pipeline/sinks.zig").EventQueue;
const response = @import("response.zig");

pub const command_stack_bytes: usize = 512;

/// An arena for rendering a step's arguments, reset before each step so that its memory is reused.
pub const StepScratch = struct {
    parallel: parallel_mod.Workspace = .empty,
    temp_arena: std.heap.ArenaAllocator,

    pub fn init(allocator: std.mem.Allocator) StepScratch {
        return .{
            .temp_arena = std.heap.ArenaAllocator.init(allocator),
        };
    }

    pub fn deinit(self: *StepScratch) void {
        self.parallel.deinit(self.temp_arena.child_allocator);
        self.temp_arena.deinit();
    }

    pub fn tempAllocator(self: *StepScratch) std.mem.Allocator {
        return self.temp_arena.allocator();
    }

    /// Frees what the last step allocated, keeping the arena's memory.
    pub fn reset(self: *StepScratch) void {
        _ = self.temp_arena.reset(.retain_capacity);
    }
};

/// Renders, sends, and optionally parses the response for a single step.
/// Supports both instrument call steps and local compute steps.
pub fn executeStep(
    allocator: std.mem.Allocator,
    instrument: ?*session.InstrumentRuntime,
    step: *const recipe_mod.Step,
    ctx: *session.Context,
    dry_run: bool,
    events: *EventQueue,
    scratch: *StepScratch,
    instruments: []session.InstrumentRuntime,
    float_precision: ?u8,
) !void {
    if (step.@"if") |if_expr| {
        if (!try if_expr.isTruthy(ctx.resolver(), allocator)) return;
    }

    switch (step.action) {
        .instrument_call => |ic| try executeInstrumentCall(allocator, instrument.?, &ic, ctx, dry_run, events, scratch, float_precision),
        .compute => |comp| try executeCompute(allocator, &comp, ctx),
        .sleep => |s| {
            try ctx.io.sleep(.fromNanoseconds(@as(i96, s.duration_ms) * 1_000_000), .awake);
        },
        .parallel => |p| try parallel_mod.executeParallel(allocator, &p, instruments, ctx, dry_run, events, scratch, float_precision),
    }
}

/// Evaluates a local compute expression and stores the result in the context.
pub fn executeCompute(
    allocator: std.mem.Allocator,
    comp: *const recipe_mod.Step.Compute,
    ctx: *session.Context,
) !void {
    var eval_res = try comp.expression.eval(ctx.resolver(), allocator);
    defer eval_res.deinit();
    const result = eval_res.value;

    const value: session.Value = switch (result) {
        .int => |i| .{ .int = i },
        .float => |f| .{ .float = f },
        .bool => |b| .{ .bool = b },
        .string => |s| .{ .string = session.Value.String.borrow(s) },
    };
    try ctx.setSlot(comp.save_slot, value);
}

/// Resolves step arguments against the current context and renders the precompiled command.
/// Returned bytes may borrow `stack_buffer`, so callers must keep it alive until `deinit`.
pub fn renderInstrumentCall(
    allocator: std.mem.Allocator,
    step: *const recipe_mod.Step.InstrumentCall,
    ctx: *const session.Context,
    scratch: *StepScratch,
    stack_buffer: []u8,
    float_precision: ?u8,
) !recipe_mod.RenderedCommand {
    scratch.reset();
    const alloc = scratch.tempAllocator();
    const resolved_args = try alloc.alloc(session.Value, step.args.len);
    for (step.args, 0..) |arg, idx| {
        resolved_args[idx] = try resolveStepArg(ctx.resolver(), arg, alloc);
    }

    return try step.command.render(
        allocator,
        stack_buffer,
        resolved_args,
        step.target.write_termination.constSlice(),
        float_precision,
    );
}

/// Parses and stores a response only when both the recipe assignment and
/// adapter response exist. The values are parsed in `scratch`.
pub fn storeInstrumentResponse(
    step: *const recipe_mod.Step.InstrumentCall,
    ctx: *session.Context,
    response_bytes: []const u8,
    scratch: std.mem.Allocator,
) !void {
    const save = step.save_result orelse return;
    const spec = step.command.response orelse return;
    try storeResponse(ctx, save.*, try response.parse(scratch, spec, response_bytes, step.target.bool_map));
}

/// Stores the values of a response in the variables that `save` names.
fn storeResponse(ctx: *session.Context, save: recipe_mod.Step.SaveResult, parsed: response.Parsed) !void {
    switch (save) {
        .scalar => |slot| switch (parsed) {
            .scalar => |value| try ctx.setSlot(slot, value),
            .list => |items| {
                // Fills the list in place, so that repeated list responses reuse its capacity.
                const stored = try ctx.prepareListSlot(slot, items.len);
                for (items, 0..) |item, idx| try ctx.setPreparedListItem(stored, idx, item);
            },
            .object => return error.ResponseSpecMismatch,
        },
        .object => |slots| switch (parsed) {
            .object => |fields| for (slots, fields) |slot, value| try ctx.setSlot(slot, value),
            else => return error.ResponseSpecMismatch,
        },
    }
}

/// Sends an instrument command and optionally saves the parsed response.
fn executeInstrumentCall(
    allocator: std.mem.Allocator,
    instrument: *session.InstrumentRuntime,
    step: *const recipe_mod.Step.InstrumentCall,
    ctx: *session.Context,
    dry_run: bool,
    events: *EventQueue,
    scratch: *StepScratch,
    float_precision: ?u8,
) !void {
    var render_stack_buf: [command_stack_bytes]u8 = undefined;
    var rendered = try renderInstrumentCall(allocator, step, ctx, scratch, render_stack_buf[0..], float_precision);
    defer rendered.deinit(allocator);

    if (dry_run) {
        events.push(.{ .dry_run = .{ .adapter = step.target.adapter_name, .command = rendered.bytes } });
        return;
    }

    const instr = &instrument.handle.?;
    if (step.command.response != null) {
        const response_bytes = try instr.queryToOwned(allocator, rendered.bytes);
        defer allocator.free(response_bytes);
        return try storeInstrumentResponse(step, ctx, response_bytes, scratch.tempAllocator());
    }

    try instr.write(rendered.bytes);
}

fn evalToValue(
    e: *const expr.Expression,
    resolver: anytype,
    allocator: std.mem.Allocator,
) !session.Value {
    const result = try e.eval(resolver, allocator);
    // Owned strings (if any) live in `allocator` — caller manages lifetime.
    return switch (result.value) {
        .int => |i| .{ .int = i },
        .float => |f| .{ .float = f },
        .bool => |b| .{ .bool = b },
        .string => |s| .{ .string = session.Value.String.borrow(s) },
    };
}

/// Evaluates an argument with the variables that `resolver` resolves, such
/// as a run's `Context.resolver()`.
pub fn resolveStepArg(
    resolver: anytype,
    value: recipe_mod.StepArg,
    allocator: std.mem.Allocator,
) !session.Value {
    return switch (value) {
        .scalar => |e| try evalToValue(&e, resolver, allocator),
        .list => |items| blk: {
            // The returned list borrows scratch-owned items for the duration of command rendering.
            const resolved = try allocator.alloc(session.Value, items.len);
            for (items, 0..) |*item, idx| {
                resolved[idx] = try evalToValue(item, resolver, allocator);
            }
            break :blk .{ .list = session.Value.List.borrow(resolved) };
        },
    };
}

test "a list response fills its variable's list in place" {
    var ctx: session.Context = try .init(std.testing.allocator, std.testing.io, &.{
        .{ .list = session.Value.List.borrow(&.{}) },
    }, &.{2});
    defer ctx.deinit();

    var items = [_]session.Value{ .{ .float = 1.25 }, .{ .float = 2.5 } };
    try storeResponse(&ctx, .{ .scalar = 0 }, .{ .list = &items });
    const stored = ctx.getSlot(0).list.items();
    try std.testing.expectEqual(@as(usize, 2), stored.len);
    try std.testing.expectApproxEqAbs(@as(f64, 2.5), stored[1].float, 1e-9);

    try std.testing.expectError(error.ResponseSpecMismatch, storeResponse(&ctx, .{ .object = &.{0} }, .{ .list = &items }));
}

test "an object response's fields go to their variables" {
    var ctx: session.Context = try .init(std.testing.allocator, std.testing.io, &.{
        .{ .int = 0 },
        .{ .string = session.Value.String.borrow("") },
    }, &.{});
    defer ctx.deinit();

    var fields = [_]session.Value{ .{ .int = -113 }, .{ .string = session.Value.String.borrow("Undefined header") } };
    try storeResponse(&ctx, .{ .object = &.{ 0, 1 } }, .{ .object = &fields });
    try std.testing.expectEqual(@as(i64, -113), ctx.getSlot(0).int);
    try std.testing.expectEqualStrings("Undefined header", ctx.getSlot(1).string.items());
}
