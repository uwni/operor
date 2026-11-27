//! Builds `protocol.outline.RecipeOutline` from a parsed `RecipeConfig` and its
//! loaded adapters, using the exact same rules as precompile (`rules.zig`,
//! `compiled.zig`, `expr.parseAst`). Works even when the recipe has fatal
//! diagnostics so the flowchart editor keeps its structure while editing.
const std = @import("std");
const protocol = @import("protocol");
const Adapter = @import("../../adapter/Adapter.zig");
const diagnostic = @import("../../diagnostic.zig");
const expr = @import("../../expr.zig");
const instrument_mod = @import("../../instrument.zig");
const config = @import("../config.zig");
const recipe_ir = @import("../compiled.zig");
const rules = @import("rules.zig");

const outline = protocol.outline;

/// Builds the outline of `recipe` in `arena`, using `scratch` for temporary
/// allocations that do not escape.
pub fn buildOutline(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    recipe: *const config.RecipeConfig,
    loaded_adapters: *const std.StringHashMap(Adapter),
) !outline.RecipeOutline {
    var used_names: std.StringHashMapUnmanaged(void) = .empty;
    defer used_names.deinit(scratch);
    try collectUsedNames(scratch, &used_names, recipe);

    const variables = try buildVariables(arena, recipe);
    const instruments = try buildInstruments(arena, recipe, loaded_adapters);
    const tasks = try buildTasks(arena, recipe);

    var steps: std.ArrayList(outline.StepOutline) = .empty;
    for (recipe.tasks, 0..) |*task_cfg, task_idx| {
        try appendSteps(arena, scratch, &steps, task_cfg.steps, .{ .task_idx = task_idx }, recipe, loaded_adapters, &used_names, false);
    }
    if (recipe.teardown) |teardown_steps| {
        try appendSteps(arena, scratch, &steps, teardown_steps, .{ .teardown = true }, recipe, loaded_adapters, &used_names, false);
    }

    return .{
        .default_iter = recipe_ir.Task.default_iter,
        .allows_nested_parallel = rules.allows_nested_parallel,
        .teardown_allows_parallel = true,
        .variables = variables,
        .instruments = instruments,
        .tasks = tasks,
        .steps = try steps.toOwnedSlice(arena),
    };
}

fn buildVariables(arena: std.mem.Allocator, recipe: *const config.RecipeConfig) ![]const []const u8 {
    const var_keys = if (recipe.vars) |v| v.keys() else &.{};
    const const_keys = if (recipe.consts) |c| c.keys() else &.{};
    const out = try arena.alloc([]const u8, var_keys.len + const_keys.len + expr.BuiltinVar.vars.len);
    var idx: usize = 0;
    for (var_keys) |name| {
        out[idx] = try rules.formatVarRef(arena, name);
        idx += 1;
    }
    for (const_keys) |name| {
        out[idx] = try rules.formatVarRef(arena, name);
        idx += 1;
    }
    inline for (expr.BuiltinVar.vars) |builtin| {
        out[idx] = try arena.dupe(u8, builtin.name());
        idx += 1;
    }
    return out;
}

fn buildInstruments(
    arena: std.mem.Allocator,
    recipe: *const config.RecipeConfig,
    loaded_adapters: *const std.StringHashMap(Adapter),
) ![]const outline.InstrumentOutline {
    const out = try arena.alloc(outline.InstrumentOutline, recipe.instruments.count());
    for (recipe.instruments.keys(), recipe.instruments.values(), out) |inst_name, inst_cfg, *entry| {
        const commands: []const outline.CommandCall = if (loaded_adapters.getPtr(inst_cfg.adapter)) |adapter| blk: {
            const cmds = try arena.alloc(outline.CommandCall, adapter.commands.count());
            for (adapter.commands.keys(), cmds) |cmd_name, *cmd| {
                cmd.* = .{
                    .name = try arena.dupe(u8, cmd_name),
                    .call = try rules.formatCall(arena, inst_name, cmd_name),
                };
            }
            break :blk cmds;
        } else &.{};
        entry.* = .{
            .name = try arena.dupe(u8, inst_name),
            .commands = commands,
        };
    }
    return out;
}

fn buildTasks(arena: std.mem.Allocator, recipe: *const config.RecipeConfig) ![]const outline.TaskOutline {
    const out = try arena.alloc(outline.TaskOutline, recipe.tasks.len);
    for (recipe.tasks, 0.., out) |*task_cfg, task_idx, *entry| {
        const cross_join: ?outline.CrossJoinOutline = if (task_cfg.cross_join) |cj| blk: {
            const axes = try arena.alloc(outline.CrossJoinAxisOutline, cj.count());
            var combinations: u64 = 1;
            for (cj.keys(), cj.values(), axes) |name, docs, *axis| {
                axis.* = .{
                    .name = try arena.dupe(u8, name),
                    .count = docs.len,
                    .reference = try rules.formatVarRef(arena, name),
                };
                combinations = recipe_ir.CrossJoinTask.combineCounts(combinations, docs.len);
            }
            break :blk .{ .axes = axes, .combinations = combinations };
        } else null;

        entry.* = .{
            .index = task_idx,
            .iter = task_cfg.iter orelse recipe_ir.Task.default_iter,
            .allows_parallel = true,
            .cross_join = cross_join,
        };
    }
    return out;
}

const StepOwner = struct {
    task_idx: ?usize = null,
    group_idx: ?usize = null,
    teardown: bool = false,
};

fn appendSteps(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    steps: *std.ArrayList(outline.StepOutline),
    step_cfgs: []const config.StepConfig,
    owner: StepOwner,
    recipe: *const config.RecipeConfig,
    loaded_adapters: *const std.StringHashMap(Adapter),
    used_names: *std.StringHashMapUnmanaged(void),
    in_parallel: bool,
) !void {
    for (step_cfgs, 0..) |*step_cfg, step_idx| {
        const path: outline.StepPath = .{
            .task_idx = owner.task_idx,
            .step_idx = step_idx,
            .group_idx = owner.group_idx,
            .teardown = owner.teardown,
        };
        switch (step_cfg.*) {
            .call => |*cfg| try steps.append(arena, try buildCallStep(arena, scratch, path, cfg, recipe, loaded_adapters, used_names)),
            .compute => |*cfg| try steps.append(arena, try buildComputeStep(arena, scratch, path, cfg, used_names)),
            .sleep_ms => |*cfg| try steps.append(arena, try buildSimpleStep(arena, scratch, path, .sleep, false, cfg.@"if")),
            .parallel => |*cfg| {
                try steps.append(arena, try buildSimpleStep(arena, scratch, path, .parallel, rules.allows_nested_parallel, cfg.@"if"));
                if (!in_parallel) {
                    var inner_owner = owner;
                    inner_owner.group_idx = step_idx;
                    try appendSteps(arena, scratch, steps, cfg.parallel, inner_owner, recipe, loaded_adapters, used_names, true);
                }
            },
        }
    }
}

fn buildCallStep(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    path: outline.StepPath,
    cfg: *const config.CallStepConfig,
    recipe: *const config.RecipeConfig,
    loaded_adapters: *const std.StringHashMap(Adapter),
    used_names: *std.StringHashMapUnmanaged(void),
) !outline.StepOutline {
    const target = rules.splitCall(cfg.call);
    const instrument = if (target) |t| try arena.dupe(u8, t.instrument) else null;
    const command = if (target) |t| try arena.dupe(u8, t.command) else null;
    const response = lookupResponse(target, recipe, loaded_adapters);

    const has_assign = if (cfg.assign) |a| a.len > 0 else false;
    var assigns: []const outline.StepOutput = &.{};
    var connect: ?outline.ConnectOutline = null;

    if (response != null and response.? == .object) {
        const object_spec = response.?.object;
        if (has_assign) {
            const label = try arena.dupe(u8, cfg.assign.?);
            const outputs = try buildObjectOutputs(arena, label, object_spec);
            assigns = outputs;
            connect = .{ .assign = label, .outputs = outputs };
        } else {
            const base = if (target) |t| t.command else "result";
            const label = try uniqueObjectAssignName(arena, scratch, used_names, base, object_spec);
            const outputs = try buildObjectOutputs(arena, label, object_spec);
            connect = .{ .assign = label, .outputs = outputs };
        }
    } else if (has_assign) {
        const label = try arena.dupe(u8, cfg.assign.?);
        const outputs = try singleOutput(arena, label);
        assigns = outputs;
        connect = .{ .assign = label, .outputs = outputs };
    } else if (response != null) {
        const base = if (target) |t| t.command else "result";
        const label = try uniqueAssignName(arena, scratch, used_names, base);
        const outputs = try singleOutput(arena, label);
        connect = .{ .assign = label, .outputs = outputs };
    }

    var reads: std.ArrayList(outline.VariableRead) = .empty;
    if (cfg.args) |args_map| {
        for (args_map.keys(), args_map.values()) |arg_name, doc_arg| {
            switch (doc_arg) {
                .scalar => |scalar| try appendArgScalarReads(arena, scratch, &reads, arg_name, scalar),
                .list => |items| for (items) |item| try appendArgScalarReads(arena, scratch, &reads, arg_name, item),
            }
        }
    }
    try appendBoolExprReads(arena, scratch, &reads, cfg.@"if");

    return .{
        .path = path,
        .kind = .call,
        .instrument = instrument,
        .command = command,
        .allows_parallel = false,
        .assigns = assigns,
        .connect = connect,
        .reads = try reads.toOwnedSlice(arena),
    };
}

fn buildComputeStep(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    path: outline.StepPath,
    cfg: *const config.ComputeStepConfig,
    used_names: *std.StringHashMapUnmanaged(void),
) !outline.StepOutline {
    var assigns: []const outline.StepOutput = &.{};
    var connect: ?outline.ConnectOutline = null;
    if (cfg.assign.len > 0) {
        const label = try arena.dupe(u8, cfg.assign);
        const outputs = try singleOutput(arena, label);
        assigns = outputs;
        connect = .{ .assign = label, .outputs = outputs };
    } else {
        const label = try uniqueAssignName(arena, scratch, used_names, "result");
        const outputs = try singleOutput(arena, label);
        connect = .{ .assign = label, .outputs = outputs };
    }

    var reads: std.ArrayList(outline.VariableRead) = .empty;
    try appendExprReads(arena, scratch, &reads, null, cfg.compute);
    try appendBoolExprReads(arena, scratch, &reads, cfg.@"if");

    return .{
        .path = path,
        .kind = .compute,
        .instrument = null,
        .command = null,
        .allows_parallel = false,
        .assigns = assigns,
        .connect = connect,
        .reads = try reads.toOwnedSlice(arena),
    };
}

fn buildSimpleStep(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    path: outline.StepPath,
    kind: outline.StepKind,
    allows_parallel: bool,
    guard: ?config.BooleanExpr,
) !outline.StepOutline {
    var reads: std.ArrayList(outline.VariableRead) = .empty;
    try appendBoolExprReads(arena, scratch, &reads, guard);
    return .{
        .path = path,
        .kind = kind,
        .instrument = null,
        .command = null,
        .allows_parallel = allows_parallel,
        .assigns = &.{},
        .connect = null,
        .reads = try reads.toOwnedSlice(arena),
    };
}

fn lookupResponse(
    target: ?rules.CallTarget,
    recipe: *const config.RecipeConfig,
    loaded_adapters: *const std.StringHashMap(Adapter),
) ?instrument_mod.ResponseSpec {
    const call = target orelse return null;
    const inst_cfg = recipe.instruments.get(call.instrument) orelse return null;
    const adapter = loaded_adapters.getPtr(inst_cfg.adapter) orelse return null;
    const command = adapter.commands.get(call.command) orelse return null;
    return command.response;
}

fn singleOutput(arena: std.mem.Allocator, variable: []const u8) ![]const outline.StepOutput {
    const out = try arena.alloc(outline.StepOutput, 1);
    out[0] = .{
        .field = null,
        .variable = variable,
        .reference = try rules.formatVarRef(arena, variable),
    };
    return out;
}

fn buildObjectOutputs(
    arena: std.mem.Allocator,
    label: []const u8,
    object_spec: instrument_mod.ObjectResponseSpec,
) ![]const outline.StepOutput {
    var field_count: usize = 0;
    for (object_spec.segments) |seg| if (seg == .field) {
        field_count += 1;
    };
    const out = try arena.alloc(outline.StepOutput, field_count);
    var idx: usize = 0;
    for (object_spec.segments) |seg| switch (seg) {
        .literal => {},
        .field => |f| {
            const variable = try rules.objectFieldVariable(arena, label, f.name);
            out[idx] = .{
                .field = try arena.dupe(u8, f.name),
                .variable = variable,
                .reference = try rules.formatVarRef(arena, variable),
            };
            idx += 1;
        },
    };
    return out;
}

fn collectUsedNames(
    scratch: std.mem.Allocator,
    used: *std.StringHashMapUnmanaged(void),
    recipe: *const config.RecipeConfig,
) !void {
    if (recipe.consts) |consts| for (consts.keys()) |name| try used.put(scratch, name, {});
    if (recipe.vars) |vars| for (vars.keys()) |name| try used.put(scratch, name, {});
    for (recipe.tasks) |*task| try collectStepAssigns(scratch, used, task.steps);
    if (recipe.teardown) |teardown| try collectStepAssigns(scratch, used, teardown);
}

fn collectStepAssigns(
    scratch: std.mem.Allocator,
    used: *std.StringHashMapUnmanaged(void),
    steps: []const config.StepConfig,
) !void {
    for (steps) |*step| switch (step.*) {
        .call => |*cfg| if (cfg.assign) |a| if (a.len > 0) try used.put(scratch, a, {}),
        .compute => |*cfg| if (cfg.assign.len > 0) try used.put(scratch, cfg.assign, {}),
        .parallel => |*cfg| try collectStepAssigns(scratch, used, cfg.parallel),
        .sleep_ms => {},
    };
}

fn nameIsFree(used: *const std.StringHashMapUnmanaged(void), name: []const u8) bool {
    return expr.resolveBuiltin(name) == null and !used.contains(name);
}

fn uniqueAssignName(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    used: *std.StringHashMapUnmanaged(void),
    base: []const u8,
) ![]const u8 {
    if (nameIsFree(used, base)) {
        const owned = try arena.dupe(u8, base);
        try used.put(scratch, owned, {});
        return owned;
    }
    var n: usize = 2;
    while (true) : (n += 1) {
        const candidate = try scratch.print("{s}_{d}", .{ base, n });
        if (nameIsFree(used, candidate)) {
            const owned = try arena.dupe(u8, candidate);
            try used.put(scratch, owned, {});
            return owned;
        }
    }
}

fn uniqueObjectAssignName(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    used: *std.StringHashMapUnmanaged(void),
    base: []const u8,
    object_spec: instrument_mod.ObjectResponseSpec,
) ![]const u8 {
    var n: usize = 1;
    while (true) : (n += 1) {
        const candidate = if (n == 1) base else try scratch.print("{s}_{d}", .{ base, n });
        if (!objectNameIsFree(scratch, used, candidate, object_spec)) continue;
        const owned = try arena.dupe(u8, candidate);
        try used.put(scratch, owned, {});
        for (object_spec.segments) |seg| switch (seg) {
            .literal => {},
            .field => |f| {
                const field_var = try rules.objectFieldVariable(scratch, owned, f.name);
                try used.put(scratch, field_var, {});
            },
        };
        return owned;
    }
}

fn objectNameIsFree(
    scratch: std.mem.Allocator,
    used: *const std.StringHashMapUnmanaged(void),
    candidate: []const u8,
    object_spec: instrument_mod.ObjectResponseSpec,
) bool {
    if (!nameIsFree(used, candidate)) return false;
    for (object_spec.segments) |seg| switch (seg) {
        .literal => {},
        .field => |f| {
            const field_var = rules.objectFieldVariable(scratch, candidate, f.name) catch return false;
            if (!nameIsFree(used, field_var)) return false;
        },
    };
    return true;
}

fn appendArgScalarReads(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    reads: *std.ArrayList(outline.VariableRead),
    arg_name: []const u8,
    scalar: config.ArgScalarDoc,
) !void {
    switch (scalar) {
        .string => |text| if (rules.isArgExpression(text)) {
            try appendExprReads(arena, scratch, reads, arg_name, text);
        },
        .int, .float, .bool => {},
    }
}

fn appendBoolExprReads(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    reads: *std.ArrayList(outline.VariableRead),
    guard: ?config.BooleanExpr,
) !void {
    const expr_val = guard orelse return;
    switch (expr_val) {
        .string => |src| try appendExprReads(arena, scratch, reads, null, src),
        .bool => {},
    }
}

fn appendExprReads(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    reads: *std.ArrayList(outline.VariableRead),
    arg: ?[]const u8,
    source: []const u8,
) !void {
    var expr_arena: std.heap.ArenaAllocator = .init(scratch);
    defer expr_arena.deinit();

    const ast = expr.parseAst(expr_arena.allocator(), source, diagnostic.Reporter.discard) catch |err| switch (err) {
        error.AnalysisFail => return,
        error.OutOfMemory => return error.OutOfMemory,
    };
    var names: std.ArrayList([]const u8) = .empty;
    try ast.collectVarRefs(expr_arena.allocator(), &names);

    for (names.items) |name| {
        if (expr.resolveBuiltin(name) != null) continue;
        if (hasRead(reads.items, arg, name)) continue;
        try reads.append(arena, .{
            .arg = if (arg) |a| try arena.dupe(u8, a) else null,
            .variable = try arena.dupe(u8, name),
        });
    }
}

fn hasRead(reads: []const outline.VariableRead, arg: ?[]const u8, variable: []const u8) bool {
    for (reads) |read| {
        const same_arg = if (read.arg) |a| (if (arg) |b| std.mem.eql(u8, a, b) else false) else arg == null;
        if (same_arg and std.mem.eql(u8, read.variable, variable)) return true;
    }
    return false;
}
