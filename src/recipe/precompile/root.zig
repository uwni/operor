const std = @import("std");
const protocol = @import("protocol");
const doc_parse = @import("../../doc_parse.zig");
const Adapter = @import("../../adapter/Adapter.zig");
const instrument_mod = @import("../../instrument.zig");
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
const outline_mod = @import("outline.zig");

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

pub const PreviewResult = struct {
    /// Set when precompile succeeded with no fatal diagnostics.
    compiled: ?recipe_ir.PrecompiledRecipe = null,
    /// Set whenever the recipe document parsed, even when later checks reported
    /// fatal diagnostics. Allocated in the caller's `outline_arena`.
    outline: ?protocol.outline.RecipeOutline = null,
};

/// Precompiles the recipe like `precompileWithReporter` and builds its
/// `RecipeOutline` in `outline_arena` whenever the recipe document parses.
/// Fatal diagnostics are reported to `reporter` and leave `compiled` null while
/// still returning the outline built from the valid parts.
pub fn precompilePreview(
    gpa: std.mem.Allocator,
    outline_arena: std.mem.Allocator,
    io: std.Io,
    recipe_path: []const u8,
    source: ?[]const u8,
    adapter_dir: std.Io.Dir,
    reporter: diagnostic.Reporter,
) !PreviewResult {
    var precompile_arena: std.heap.ArenaAllocator = .init(gpa);
    defer precompile_arena.deinit();
    const precompile_allocator = precompile_arena.allocator();

    var recipe_parse_arena: std.heap.ArenaAllocator = .init(precompile_allocator);

    const recipe_doc = parseRecipe(recipe_parse_arena.allocator(), io, recipe_path, source) catch |err| {
        try addDocumentError(reporter, err, .{});
        return .{};
    };
    const recipe_cfg = recipe_doc.value;

    var adapter_cache_arena: std.heap.ArenaAllocator = .init(precompile_allocator);

    if (recipe_cfg.pipeline == null) {
        try reporter.add(.fatal, null, .{ .missing_pipeline = {} });
        const best = try adapter_mod.loadAdaptersBestEffort(adapter_cache_arena.allocator(), io, &recipe_cfg, adapter_dir, diagnostic.Reporter.discard);
        return .{ .outline = try outline_mod.buildOutline(outline_arena, precompile_allocator, &recipe_cfg, &best.adapters) };
    }

    const best = try adapter_mod.loadAdaptersBestEffort(adapter_cache_arena.allocator(), io, &recipe_cfg, adapter_dir, reporter);
    const recipe_outline = try outline_mod.buildOutline(outline_arena, precompile_allocator, &recipe_cfg, &best.adapters);
    if (best.failed) return .{ .outline = recipe_outline };

    const compiled = precompileInternal(gpa, precompile_allocator, &recipe_cfg, recipe_doc.source, &best.adapters, reporter) catch |err| switch (err) {
        error.AnalysisFail => return .{ .outline = recipe_outline },
        else => return err,
    };
    return .{ .compiled = compiled, .outline = recipe_outline };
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

    var slot_map = try buildSlotMap(scratch_alloc, arena, recipe, reporter);
    defer slot_map.deinit();

    var precompiled_instruments = try precompileInstruments(arena, recipe, loaded_adapters, reporter);

    // The teardown's steps are checked even when the tasks' fail, so that both are diagnosed.
    const tasks = steps_mod.precompileTasks(scratch_alloc, arena, recipe, &slot_map, loaded_adapters, &precompiled_instruments, reporter) catch |err| switch (err) {
        error.AnalysisFail => null,
        else => return err,
    };
    const teardown = steps_mod.precompileSteps(scratch_alloc, arena, recipe.teardown orelse &.{}, &slot_map, loaded_adapters, &precompiled_instruments, .{ .teardown = true }, reporter) catch |err| switch (err) {
        error.AnalysisFail => null,
        else => return err,
    };
    if (tasks == null or teardown == null) return error.AnalysisFail;

    const record_resolution = try pipeline_mod.resolvePipelineConfig(scratch_alloc, arena, recipe, &slot_map, reporter);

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

    const source_copy = try arena.dupe(u8, recipe_source);
    const adapter_sources = try adapterSources(arena, &precompiled_instruments, loaded_adapters);

    return .{
        .arena = result_arena,
        .source = source_copy,
        .instruments = precompiled_instruments,
        .adapter_sources = adapter_sources,
        .tasks = tasks.?,
        .teardown = teardown.?,
        .pipeline = record_resolution.pipeline,
        .record_bindings = record_resolution.record_bindings,
        .record_types = record_resolution.record_types,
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
    reporter: diagnostic.Reporter,
) !std.StringArrayHashMapUnmanaged(recipe_ir.PrecompiledInstrument) {
    var precompiled_instruments: std.StringArrayHashMapUnmanaged(recipe_ir.PrecompiledInstrument) = .empty;
    try precompiled_instruments.ensureTotalCapacity(arena, recipe.instruments.count());

    var failed = false;
    var instrument_it = recipe.instruments.iterator();
    while (instrument_it.next()) |entry| {
        const instrument_name = entry.key_ptr.*;
        const instrument_cfg = entry.value_ptr;
        const adapter = loaded_adapters.getPtr(instrument_cfg.adapter).?;

        const override_serial = if (instrument_cfg.serial) |spec|
            spec.resolve(reporter.withSourceKind(.recipe_document).withContext(.{ .instrument_name = instrument_name })) catch |err| switch (err) {
                error.AnalysisFail => blk: {
                    failed = true;
                    break :blk instrument_mod.SerialOptions{};
                },
                else => |e| return e,
            }
        else
            instrument_mod.SerialOptions{};

        const name_copy = try arena.dupe(u8, instrument_name);
        const precompiled_instrument = try precompileOwnedInstrument(arena, instrument_cfg, adapter, override_serial);
        try precompiled_instruments.put(arena, name_copy, precompiled_instrument);
    }
    if (failed) return error.AnalysisFail;
    return precompiled_instruments;
}

fn precompileOwnedInstrument(
    arena: std.mem.Allocator,
    instrument_cfg: *const config.InstrumentConfig,
    adapter: *const Adapter,
    override_serial: instrument_mod.SerialOptions,
) !recipe_ir.PrecompiledInstrument {
    const adapter_copy = try arena.dupe(u8, instrument_cfg.adapter);
    const resource_copy = try arena.dupe(u8, instrument_cfg.resource);
    const bool_map = try adapter_mod.cloneBoolTextMap(arena, adapter.instrument.bool_format);
    return .{
        .adapter_name = adapter_copy,
        .resource = resource_copy,
        .commands = std.StringHashMap(*const command_mod.PrecompiledCommand).init(arena),
        .write_termination = adapter.write_termination,
        .bool_map = bool_map,
        .options = .{
            .timeout_ms = adapter.options.timeout_ms,
            .read_termination = adapter.options.read_termination,
            .query_delay_ms = adapter.options.query_delay_ms,
            .chunk_size = adapter.options.chunk_size,
            .serial = adapter.options.serial.merge(override_serial),
            .serial_required = !override_serial.isEmpty(),
        },
    };
}
