const std = @import("std");
const ordinal = @import("protocol").ordinal;
const diagnostic = @import("../diagnostic.zig");
const precompile_mod = @import("precompile/root.zig");
const recipe_ir = @import("compiled.zig");
const command_mod = @import("command.zig");

/// Borrowed-or-owned bytes produced by rendering a precompiled command.
pub const RenderedCommand = command_mod.RenderedCommand;
/// Parsed and validated recipe step ready for execution.
pub const Step = recipe_ir.Step;
/// Parsed representation of a step argument value.
pub const StepArg = command_mod.StepArg;
/// Optional adapter text mapping for boolean true/false values.
pub const BoolTextMap = command_mod.BoolTextMap;
pub const CrossJoinTask = recipe_ir.CrossJoinTask;
/// Fully validated recipe ready for preview or execution.
pub const PrecompiledRecipe = recipe_ir.PrecompiledRecipe;

/// Reports precompile diagnostics; see `diagnostic.Reporter`.
pub const Reporter = diagnostic.Reporter;
/// Result of `precompilePreview`: the compiled recipe when valid and its outline.
pub const PreviewResult = precompile_mod.PreviewResult;
/// The placeholders `pipeline.file_path` may contain.
pub const data_file = @import("data_file.zig");
/// `pipeline.database` configuration, SQL column types, and table naming.
pub const database = @import("database.zig");
pub const ColumnType = recipe_ir.ColumnType;

/// Opens an adapter directory, resolving relative paths against the current working directory.
pub fn openAdapterDir(io: std.Io, path: []const u8) !std.Io.Dir {
    return if (std.fs.path.isAbsolute(path))
        std.Io.Dir.openDirAbsolute(io, path, .{})
    else
        std.Io.Dir.cwd().openDir(io, path, .{});
}

/// Precompiles `recipe_path`, or `source` when given, against the adapters in
/// `adapter_dir` and hands diagnostics to `reporter`. Returns
/// `error.Diagnosed` when the recipe has a fatal diagnostic.
pub fn precompile(
    allocator: std.mem.Allocator,
    io: std.Io,
    adapter_dir: std.Io.Dir,
    recipe_path: []const u8,
    source: ?[]const u8,
    reporter: Reporter,
) !PrecompiledRecipe {
    return precompile_mod.precompileWithReporter(allocator, io, recipe_path, source, adapter_dir, reporter) catch |err| switch (err) {
        error.AnalysisFail => return error.Diagnosed,
        else => return err,
    };
}

/// Precompiles `recipe_path`, or `source` when given, and builds its
/// `RecipeOutline` in `outline_arena` whenever the document parses, even if
/// later checks report fatal diagnostics to `reporter`.
pub fn precompilePreview(
    allocator: std.mem.Allocator,
    outline_arena: std.mem.Allocator,
    io: std.Io,
    adapter_dir: std.Io.Dir,
    recipe_path: []const u8,
    source: ?[]const u8,
    reporter: Reporter,
) !PreviewResult {
    return precompile_mod.precompilePreview(allocator, outline_arena, io, recipe_path, source, adapter_dir, reporter);
}

/// Writes a human-readable description of a precompiled recipe. Tasks and
/// steps are numbered from 1, as diagnostics name them.
pub fn writePreview(compiled: *const PrecompiledRecipe, log: *std.Io.Writer) !void {
    try log.print("Instruments: {d}\n", .{compiled.instruments.count()});
    var instrument_it = compiled.instruments.iterator();
    while (instrument_it.next()) |entry| {
        try log.print("- {s} -> {s}\n", .{ entry.key_ptr.*, entry.value_ptr.resource });
    }
    if (compiled.stop_when != null) {
        try log.print("Stop: expression-based\n", .{});
    }
    if (compiled.pipeline.mode != null or
        compiled.pipeline.buffer_size != null or
        compiled.pipeline.warn_usage_percent != null or
        compiled.pipeline.file_path != null or
        compiled.pipeline.database != null or
        compiled.pipeline.api_port != null)
    {
        // What a run uses, so the preview shows the defaults and the rounding.
        const resolved = compiled.pipeline.resolve(.{});
        try log.print(
            "Pipeline: mode={s} buffer_size={d} warn_usage_percent={d}\n",
            .{ @tagName(resolved.mode), resolved.buffer_size, resolved.warn_usage_percent },
        );
        if (compiled.pipeline.file_path) |path| {
            try log.print("  file={s}\n", .{path});
        }
        if (compiled.pipeline.database) |db| if (db.isEnabled()) {
            try log.print("  database=enabled", .{});
            if (db.schema()) |s| try log.print(" schema={s}", .{s});
            if (db.prefix()) |p| try log.print(" prefix={s}", .{p});
            try log.print("\n", .{});
        };
        if (compiled.pipeline.api_port) |port| {
            try log.print("  api=:{d}\n", .{port});
        }
    }
    try log.print("Tasks: {d}\n", .{compiled.tasks.len});
    for (compiled.tasks, 0..) |*task, task_idx| {
        const task_kind: []const u8 = switch (task.kind) {
            .loop => "loop",
            .sequential => "sequential",
            .conditional => "conditional",
            .cross_join => "cross join",
        };
        const task_steps = task.steps();
        try log.print("  Task {d} '{s}': {s}, {d} steps\n", .{ ordinal(task_idx), task.name, task_kind, task_steps.len });
        if (task.kind == .cross_join) {
            const cross_join = task.kind.cross_join;
            try log.print("    cross join of", .{});
            for (cross_join.axes, 0..) |axis, i| try log.print("{s} {s} ({d})", .{ if (i > 0) "," else "", axis.name, axis.values.len });
            try log.print(": {d} combinations\n", .{cross_join.combinations()});
        }
        try writeSteps(log, task_steps);
    }
    if (compiled.teardown.len > 0) {
        try log.print("Teardown: {d} steps\n", .{compiled.teardown.len});
        try writeSteps(log, compiled.teardown);
    }
}

fn writeSteps(log: *std.Io.Writer, steps: []const recipe_ir.Step) !void {
    for (steps, 0..) |*step, step_idx| {
        const number = ordinal(step_idx);
        switch (step.action) {
            .instrument_call => |ic| {
                try log.print("    [{d}] call={s} instrument={s}", .{ number, ic.call, ic.instrument });
                if (ic.save_result) |save| switch (save) {
                    .scalar => |slot| try log.print(" slot={d}", .{slot}),
                    .object => |slots| {
                        try log.print(" object_slots=[", .{});
                        for (slots, 0..) |s, i| {
                            if (i > 0) try log.print(",", .{});
                            try log.print("{d}", .{s});
                        }
                        try log.print("]", .{});
                    },
                };
                try log.print("\n", .{});
            },
            .compute => |comp| {
                try log.print("    [{d}] compute -> slot={d}", .{ number, comp.save_slot });
                try log.print("\n", .{});
            },
            .sleep => |s| {
                try log.print("    [{d}] sleep {d}ms\n", .{ number, s.duration_ms });
            },
            .parallel => |par| {
                try log.print("    [{d}] parallel ({d} steps)\n", .{ number, par.steps.len });
            },
        }
        if (step.@"if" != null) {
            try log.print("         if: (guard expression)\n", .{});
        }
    }
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("config.zig");
    _ = @import("precompile/root.zig");
    _ = @import("precompile/root_test.zig");
    _ = @import("precompile/outline_test.zig");
    _ = @import("precompile/adapter_test.zig");
    _ = @import("precompile/args_test.zig");
    _ = @import("precompile/cross_join_test.zig");
    _ = @import("precompile/expr_compile_test.zig");
    _ = @import("precompile/pipeline_test.zig");
    _ = @import("precompile/slot_map_test.zig");
    _ = @import("precompile/steps_test.zig");
}
