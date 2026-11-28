//! Tests of `precompilePreview` outline extraction (`outline.zig`), including
//! the shared fixture `outline_fixture.json` consumed by Vitest in
//! `web/src/lib/recipe/outline.test.ts`.
const std = @import("std");
const protocol = @import("protocol");
const serde = @import("serde");
const diagnostic = @import("../../diagnostic.zig");
const testing = @import("../../testing.zig");
const precompilePreview = @import("root.zig").precompilePreview;

const RecipeOutline = protocol.outline.RecipeOutline;

test "shared outline fixture matches precompilePreview exactly" {
    const gpa = std.testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const RecipeCase = struct {
        name: []const u8,
        valid: bool,
        recipe: []const u8,
        outline: RecipeOutline,
    };
    const Fixture = struct {
        adapters: std.array_hash_map.String([]const u8),
        recipes: []const RecipeCase,
    };

    const fixture = try serde.json.fromSlice(Fixture, arena, @embedFile("outline_fixture.json"));
    try std.testing.expect(fixture.recipes.len >= 2);

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    for (fixture.adapters.keys(), fixture.adapters.values()) |name, content| {
        const rel = try std.Io.Dir.path.join(arena, &.{ "adapters", name });
        try workspace.writeFile(rel, content);
    }

    const adapter_dir_path = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir_path);
    var adapter_dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir_path, .{});
    defer adapter_dir.close(std.testing.io);

    for (fixture.recipes) |case| {
        const recipe_rel = try arena.print("recipes/{s}.yaml", .{case.name});
        try workspace.writeFile(recipe_rel, case.recipe);
        const recipe_path = try workspace.realpathAlloc(recipe_rel);
        defer gpa.free(recipe_path);

        var diags: diagnostic.Diagnostics = .init(null, recipe_path);
        var result = try precompilePreview(gpa, arena, std.testing.io, recipe_path, null, adapter_dir, diags.reporter());
        defer if (result.compiled) |*c| c.deinit();

        try std.testing.expectEqual(case.valid, result.compiled != null);
        const actual = result.outline orelse return error.TestUnexpectedResult;
        try std.testing.expectEqualStrings(
            try serde.json.toSlice(arena, case.outline),
            try serde.json.toSlice(arena, actual),
        );
    }
}

test "cross_join_sweep.yaml outline reports iter defaults, combinations and teardown path" {
    const gpa = std.testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var adapter_dir = try std.Io.Dir.cwd().openDir(std.testing.io, "test-data/adapters", .{});
    defer adapter_dir.close(std.testing.io);

    var diags: diagnostic.Diagnostics = .init(null, "test-data/recipes/cross_join_sweep.yaml");
    var result = try precompilePreview(gpa, arena, std.testing.io, "test-data/recipes/cross_join_sweep.yaml", null, adapter_dir, diags.reporter());
    defer if (result.compiled) |*c| c.deinit();

    try std.testing.expect(result.compiled != null);
    const outline = result.outline orelse return error.TestUnexpectedResult;

    try std.testing.expect(outline.default_iter);
    try std.testing.expect(!outline.allows_nested_parallel);
    try std.testing.expectEqual(@as(usize, 2), outline.tasks.len);
    try std.testing.expect(!outline.tasks[0].iter);
    try std.testing.expectEqual(@as(?protocol.outline.CrossJoinOutline, null), outline.tasks[0].cross_join);
    try std.testing.expect(outline.tasks[1].iter);
    const cj = outline.tasks[1].cross_join orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 6), cj.combinations);
    try std.testing.expectEqual(result.compiled.?.tasks[1].kind.cross_join.combinations(), cj.combinations);
    try std.testing.expectEqual(@as(usize, 2), cj.axes.len);
    try std.testing.expectEqualStrings("voltage", cj.axes[0].name);
    try std.testing.expectEqual(@as(usize, 3), cj.axes[0].count);
    try std.testing.expectEqualStrings("${voltage}", cj.axes[0].reference);
    try std.testing.expectEqualStrings("current", cj.axes[1].name);
    try std.testing.expectEqual(@as(usize, 2), cj.axes[1].count);
    try std.testing.expectEqualStrings("${current}", cj.axes[1].reference);

    // Last step is teardown.0 calling psu.set_output.
    const teardown_step = outline.steps[outline.steps.len - 1];
    try std.testing.expect(teardown_step.path.teardown);
    try std.testing.expectEqual(@as(usize, 0), teardown_step.path.step_idx);
    try std.testing.expectEqualStrings("psu", teardown_step.instrument.?);
    try std.testing.expectEqualStrings("set_output", teardown_step.command.?);
}

test "partial outline survives missing pipeline, missing adapter, bad call format and duplicate unassigned steps" {
    const gpa = std.testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.writeFile("adapters/dmm.yaml",
        \\metadata: {}
        \\commands:
        \\  err.read:
        \\    write: "ERR?"
        \\    read: "{code:int},{msg:string}"
    );
    const adapter_dir_path = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir_path);
    var adapter_dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir_path, .{});
    defer adapter_dir.close(std.testing.io);

    // Missing pipeline + one missing adapter + two unassigned dotted object calls + bad call format.
    const source =
        \\instruments:
        \\  broken:
        \\    adapter: missing.yaml
        \\    resource: "USB0::1::INSTR"
        \\  dmm:
        \\    adapter: dmm.yaml
        \\    resource: "USB0::2::INSTR"
        \\tasks:
        \\  - name: T
        \\    steps:
        \\      - call: dmm.err.read
        \\      - call: dmm.err.read
        \\      - call: nodot
        \\      - sleep_ms: 10
        \\        if: "${a} + len(${xs}) + ${xs}[${i}] + join(${ys}, ${sep})"
    ;

    var diags: diagnostic.Diagnostics = .init(null, "draft.yaml");
    var result = try precompilePreview(gpa, arena, std.testing.io, "draft.yaml", source, adapter_dir, diags.reporter());
    defer if (result.compiled) |*c| c.deinit();

    try std.testing.expect(result.compiled == null);
    try std.testing.expect(diags.count > 0);
    const outline = result.outline orelse return error.TestUnexpectedResult;

    // Valid adapter `dmm` still has its command calls; missing adapter `broken` has none.
    try std.testing.expectEqual(@as(usize, 0), outline.instruments[0].commands.len);
    try std.testing.expectEqual(@as(usize, 1), outline.instruments[1].commands.len);
    try std.testing.expectEqualStrings("dmm.err.read", outline.instruments[1].commands[0].call);

    // Two unassigned calls to the same dotted object command get distinct default assigns.
    try std.testing.expectEqualStrings("err.read", outline.steps[0].connect.?.assign);
    try std.testing.expectEqualStrings("err.read.code", outline.steps[0].connect.?.outputs[0].variable);
    try std.testing.expectEqualStrings("err.read_2", outline.steps[1].connect.?.assign);
    try std.testing.expectEqualStrings("err.read_2.code", outline.steps[1].connect.?.outputs[0].variable);

    // Call without a dot leaves instrument and command null.
    try std.testing.expectEqual(@as(?[]const u8, null), outline.steps[2].instrument);
    try std.testing.expectEqual(@as(?[]const u8, null), outline.steps[2].command);

    // Guard expression extracts every variable form (var, len, index, join) deduplicated in order.
    const reads = outline.steps[3].reads;
    try std.testing.expectEqual(@as(usize, 5), reads.len);
    for ([_][]const u8{ "a", "xs", "i", "ys", "sep" }, reads) |expected, read| {
        try std.testing.expectEqual(@as(?[]const u8, null), read.arg);
        try std.testing.expectEqualStrings(expected, read.variable);
    }
}
