const std = @import("std");
const doc_parse = @import("../../doc_parse.zig");
const Adapter = @import("../../adapter/Adapter.zig");
const testing = @import("../../testing.zig");
const config = @import("../config.zig");
const diagnostic = @import("../../diagnostic.zig");
const recipe_ir = @import("../compiled.zig");
const command_mod = @import("../command.zig");
const expr = @import("../../expr.zig");

const slot_map_mod = @import("slot_map.zig");
const adapter_mod = @import("adapter.zig");
const steps_mod = @import("steps.zig");
const pipeline_mod = @import("pipeline.zig");
const expr_compile = @import("expr_compile.zig");
const vendor_psu_adapter = @import("test_helpers.zig").vendor_psu_adapter;

// Re-export public symbols that callers may need.
pub const buildSlotMap = slot_map_mod.buildSlotMap;
pub const loadAdapters = adapter_mod.loadAdapters;

const max_recipe_size: usize = 512 * 1024;

/// Precompiles the recipe at `recipe_path` and writes diagnostics to `log`, if given.
pub fn precompilePath(
    gpa: std.mem.Allocator,
    io: std.Io,
    recipe_path: []const u8,
    adapter_dir: std.Io.Dir,
    log: ?*std.Io.Writer,
) !recipe_ir.PrecompiledRecipe {
    var diagnostics: diagnostic.Diagnostics = .init(log, recipe_path);
    return precompileWithReporter(gpa, io, recipe_path, null, adapter_dir, diagnostics.reporter());
}

/// Precompiles the recipe at `recipe_path`, or `source` when given, which is
/// then the recipe's content and `recipe_path` only gives its format, and
/// hands diagnostics to `reporter`. Returns `error.AnalysisFail` when a fatal
/// diagnostic was reported.
pub fn precompileWithReporter(
    gpa: std.mem.Allocator,
    io: std.Io,
    recipe_path: []const u8,
    source: ?[]const u8,
    adapter_dir: std.Io.Dir,
    reporter: diagnostic.Reporter,
) !recipe_ir.PrecompiledRecipe {
    var precompile_arena: std.heap.ArenaAllocator = .init(gpa);
    defer precompile_arena.deinit();
    const precompile_allocator = precompile_arena.allocator();

    var recipe_parse_arena: std.heap.ArenaAllocator = .init(precompile_allocator);

    const recipe_doc = parseRecipe(recipe_parse_arena.allocator(), io, recipe_path, source) catch |err| {
        try addDocumentError(reporter, err, .{});
        return error.AnalysisFail;
    };
    const recipe_cfg = recipe_doc.value;

    if (recipe_cfg.pipeline == null) {
        return @as(diagnostic.Error!recipe_ir.PrecompiledRecipe, reporter.fail(null, .{ .missing_pipeline = {} }));
    }

    var adapter_cache_arena: std.heap.ArenaAllocator = .init(precompile_allocator);

    var loaded_adapters = try loadAdapters(adapter_cache_arena.allocator(), io, &recipe_cfg, adapter_dir, reporter);

    return precompileInternal(gpa, precompile_allocator, &recipe_cfg, recipe_doc.source, &loaded_adapters, reporter);
}

fn parseRecipe(arena: std.mem.Allocator, io: std.Io, recipe_path: []const u8, source: ?[]const u8) !doc_parse.Document(config.RecipeConfig) {
    const text = source orelse return doc_parse.readFileInDir(config.RecipeConfig, arena, io, .cwd(), recipe_path, max_recipe_size);
    if (text.len > max_recipe_size) return error.StreamTooLong;
    const format = doc_parse.detectFormat(recipe_path) orelse return error.UnsupportedFormat;
    return .{ .source = text, .value = try doc_parse.parseByFormat(config.RecipeConfig, format, arena, text) };
}

/// Converts a parsed recipe document into the arena-owned runtime form used by preview and execution.
///
/// Precompiles a recipe whose adapters the caller has loaded, collecting the
/// recoverable diagnostics:
/// 1. Assign the recipe's variables to slots.
/// 2. Copy each instrument's settings from its adapter into a `PrecompiledInstrument`.
/// 3. Normalize the tasks and the teardown: resolve each step's instrument and
///    command, compile a command on first use, so that a run keeps only the
///    commands its recipe calls, and check the step's arguments against the
///    command's placeholders.
/// 4. Resolve the pipeline's record and echo columns.
/// 5. Parse `stop_when`.
///
/// Precompile only validates and reshapes recipe data; it does not perform VISA I/O or talk to hardware.
/// `gpa` is the parent allocator for the returned recipe arena.
/// `scratch_alloc` owns temporary compiler data; returned recipe data must not
/// reference allocations owned only by it. Data referenced by the returned
/// `PrecompiledRecipe` is allocated from the local result `arena`.
fn precompileInternal(
    gpa: std.mem.Allocator,
    scratch_alloc: std.mem.Allocator,
    recipe: *const config.RecipeConfig,
    recipe_source: []const u8,
    loaded_adapters: *const std.StringHashMap(Adapter),
    reporter: diagnostic.Reporter,
) !recipe_ir.PrecompiledRecipe {
    var result_arena: std.heap.ArenaAllocator = .init(gpa);
    errdefer result_arena.deinit();
    const arena = result_arena.allocator();

    // 1. Assign the variables to slots.
    var slot_map = try buildSlotMap(scratch_alloc, arena, recipe, reporter);
    defer slot_map.deinit();

    // 2. Compile instrument metadata from loaded adapters.
    var precompiled_instruments = try precompileInstruments(arena, recipe, loaded_adapters);

    // 3. Normalize tasks and steps, resolving commands and validating
    // arguments; the teardown's steps too, so that both are diagnosed.
    const tasks = steps_mod.precompileTasks(scratch_alloc, arena, recipe, &slot_map, loaded_adapters, &precompiled_instruments, reporter) catch |err| switch (err) {
        error.AnalysisFail => null,
        else => return err,
    };
    const teardown = steps_mod.precompileSteps(scratch_alloc, arena, recipe.teardown orelse &.{}, &slot_map, loaded_adapters, &precompiled_instruments, .{ .teardown = true }, reporter) catch |err| switch (err) {
        error.AnalysisFail => null,
        else => return err,
    };
    if (tasks == null or teardown == null) return error.AnalysisFail;

    // 4. Validate and resolve pipeline record and echo configuration.
    const record_resolution = try pipeline_mod.resolvePipelineConfig(scratch_alloc, arena, recipe, &slot_map, reporter);

    // 5. Parse optional stop_when expression.
    var stop_when: ?expr.Expression = null;
    var stop_when_failed = false;
    if (recipe.stop_when) |src|
        stop_when = expr_compile.compileExpr(&slot_map, arena, reporter, .{}, src.source(), .expression) catch |err| switch (err) {
            error.AnalysisFail => blk: {
                stop_when_failed = true;
                break :blk null;
            },
            else => return err,
        };

    if (stop_when_failed) return error.AnalysisFail;

    return .{
        .arena = result_arena,
        .source = try arena.dupe(u8, recipe_source),
        .instruments = precompiled_instruments,
        .adapter_sources = try adapterSources(arena, &precompiled_instruments, loaded_adapters),
        .tasks = tasks.?,
        .teardown = teardown.?,
        .pipeline = record_resolution.pipeline,
        .record_bindings = record_resolution.record_bindings,
        .echo_bindings = record_resolution.echo_bindings,
        .stop_when = stop_when,
        .expected_iterations = recipe.expected_iterations,
        .float_precision = recipe.float_precision,
        .initial_values = slot_map.varInitialValues(),
        .list_slot_capacities = slot_map.list_slot_capacities,
    };
}

/// The text of each adapter that `instruments` use, by adapter name, in the
/// order of the first instrument that uses it.
fn adapterSources(
    arena: std.mem.Allocator,
    instruments: *const std.StringArrayHashMapUnmanaged(recipe_ir.PrecompiledInstrument),
    loaded_adapters: *const std.StringHashMap(Adapter),
) !std.StringArrayHashMapUnmanaged([]const u8) {
    var sources: std.StringArrayHashMapUnmanaged([]const u8) = .empty;
    for (instruments.values()) |instrument| {
        const entry = try sources.getOrPut(arena, instrument.adapter_name);
        if (!entry.found_existing) entry.value_ptr.* = try arena.dupe(u8, loaded_adapters.getPtr(instrument.adapter_name).?.source);
    }
    return sources;
}

fn addDocumentError(diag: diagnostic.Reporter, err: anyerror, context: diagnostic.Context) !void {
    const message: diagnostic.Message = switch (err) {
        error.FileNotFound => .{ .file_not_found = {} },
        error.SyntaxError => .{ .syntax_error = {} },
        error.UnsupportedFormat => .{ .unsupported_format = {} },
        error.WrongType => .{ .wrong_type = {} },
        else => return err,
    };
    try diag.withContext(context).withSourceKind(.recipe_document).add(.fatal, null, message);
}

fn precompileInstruments(
    arena: std.mem.Allocator,
    recipe: *const config.RecipeConfig,
    loaded_adapters: *const std.StringHashMap(Adapter),
) !std.StringArrayHashMapUnmanaged(recipe_ir.PrecompiledInstrument) {
    var precompiled_instruments: std.StringArrayHashMapUnmanaged(recipe_ir.PrecompiledInstrument) = .empty;
    try precompiled_instruments.ensureTotalCapacity(arena, recipe.instruments.count());

    var instrument_it = recipe.instruments.iterator();
    while (instrument_it.next()) |entry| {
        const instrument_name = entry.key_ptr.*;
        const instrument_cfg = entry.value_ptr;
        const adapter = loaded_adapters.getPtr(instrument_cfg.adapter).?;

        const name_copy = try arena.dupe(u8, instrument_name);
        const precompiled_instrument = try precompileOwnedInstrument(arena, instrument_cfg, adapter);
        try precompiled_instruments.put(arena, name_copy, precompiled_instrument);
    }
    return precompiled_instruments;
}

fn precompileOwnedInstrument(arena: std.mem.Allocator, instrument_cfg: *const config.InstrumentConfig, adapter: *const Adapter) !recipe_ir.PrecompiledInstrument {
    const adapter_copy = try arena.dupe(u8, instrument_cfg.adapter);
    const resource_copy = try arena.dupe(u8, instrument_cfg.resource);
    const write_termination = try adapter_mod.cloneOptionalBytes(arena, adapter.write_termination);
    const bool_map = try adapter_mod.cloneBoolTextMap(arena, adapter.instrument.bool_format);
    return .{
        .adapter_name = adapter_copy,
        .resource = resource_copy,
        .commands = std.StringHashMap(*const command_mod.PrecompiledCommand).init(arena),
        .write_termination = write_termination,
        .bool_map = bool_map,
        .options = .{
            .timeout_ms = adapter.options.timeout_ms,
            .read_termination = adapter.options.read_termination,
            .query_delay_ms = adapter.options.query_delay_ms,
            .chunk_size = adapter.options.chunk_size,
        },
    };
}

test "load recipe and adapters" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/r1_set.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  voltage: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "5"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r1_set.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const instrument = compiled.instruments.getPtr("d1") orelse return error.TestUnexpectedResult;
    try std.testing.expect(std.mem.eql(u8, instrument.resource, "USB0::1::INSTR"));
    try std.testing.expect(std.mem.eql(u8, instrument.adapter_name, "psu.yaml"));
    try std.testing.expectEqual(@as(usize, 1), instrument.commands.count());

    const command = instrument.commands.get("set") orelse return error.TestUnexpectedResult;
    try std.testing.expect(command.response == null);
    try std.testing.expectEqual(@as(usize, 1), command.args.len);
    try std.testing.expect(std.mem.eql(u8, command.args[0].name, "voltage"));

    try std.testing.expectEqual(@as(usize, 1), compiled.tasks.len);
    const task0_steps = compiled.tasks[0].steps();
    try std.testing.expectEqual(@as(usize, 1), task0_steps.len);
    const step0 = task0_steps[0].action.instrument_call;
    try std.testing.expect(std.mem.eql(u8, step0.call, "set"));
    try std.testing.expect(step0.command == command);
    try std.testing.expect(step0.target == instrument);

    const voltage = step0.args[command.argIndex("voltage").?];
    switch (voltage) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_string => |s| try std.testing.expectEqualStrings("5", s),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile parses stop_when expression" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/r2_stop_when.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\stop_when: "$ELAPSED_MS >= 2000 || $ITER >= 3"
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "5"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r2_stop_when.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const step_args = compiled.tasks[0].steps()[0].action.instrument_call;
    const voltage = step_args.args[step_args.command.argIndex("voltage").?];
    switch (voltage) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_string => |s| try std.testing.expectEqualStrings("5", s),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }

    try std.testing.expect(compiled.stop_when != null);
}

test "precompile preserves explicit expected_iterations and leaves omitted value null" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: V
    );
    try workspace.writeFile("recipes/run_once.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: R
        \\pipeline:
        \\  record: all
        \\vars: {}
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args: {}
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args: {}
    );
    try workspace.writeFile("recipes/with_expected_iterations.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: R
        \\pipeline:
        \\  record: all
        \\expected_iterations: 12
        \\vars: {}
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args: {}
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/run_once.yaml");
    defer gpa.free(recipe_path);
    const explicit_recipe_path = try workspace.realpathAlloc("recipes/with_expected_iterations.yaml");
    defer gpa.free(explicit_recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expectEqual(@as(?u64, null), compiled.expected_iterations);

    var explicit_compiled = try precompilePath(gpa, std.testing.io, explicit_recipe_path, dir, null);
    defer explicit_compiled.deinit();

    try std.testing.expectEqual(@as(?u64, 12), explicit_compiled.expected_iterations);
}

test "precompile diagnoses the teardown's steps along with the tasks'" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/teardown.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.missing
        \\teardown:
        \\  - call: d1.set_voltage
        \\    args:
        \\      voltage: 0
        \\      channels: [1]
        \\  - call: d1.off
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/teardown.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    try std.testing.expectError(error.AnalysisFail, precompilePath(gpa, std.testing.io, recipe_path, dir, &out.writer));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "at task 0 step 0"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "at teardown step 1"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, "teardown step 0"));
}
