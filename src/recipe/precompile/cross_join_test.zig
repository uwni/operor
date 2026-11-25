//! Tests of how precompile checks a task's cross join (cross_join.zig).
const std = @import("std");
const testing = @import("../../testing.zig");
const precompilePath = @import("root.zig").precompilePath;
const expectPrecompileAnalysisFail = @import("test_helpers.zig").expectPrecompileAnalysisFail;

/// Writes an adapter and `recipe`, and returns their absolute paths.
fn writeRecipe(workspace: *testing.TestWorkspace, recipe: []const u8) !struct { adapter_dir: [:0]u8, recipe_path: [:0]u8 } {
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "SET {voltage:float},{channel:int}"
    );
    try workspace.writeFile("recipes/r.yaml", recipe);
    const adapter_dir = try workspace.realpathAlloc("adapters");
    errdefer workspace.allocator.free(adapter_dir);
    return .{ .adapter_dir = adapter_dir, .recipe_path = try workspace.realpathAlloc("recipes/r.yaml") };
}

test "a cross join sets declared variables to constants of their types, in the recipe's order" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeRecipe(&workspace,
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  voltage: 0.0
        \\  channel: 0
        \\  mode: "off"
        \\tasks:
        \\  - name: sweep
        \\    cross_join:
        \\      voltage: [1, 2.5]
        \\      channel: [1, 2, 3]
        \\      mode: [fast, slow]
        \\    if: "${channel} != 2"
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "${voltage}"
        \\          channel: "${channel}"
    );
    defer gpa.free(paths.adapter_dir);
    defer gpa.free(paths.recipe_path);
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, paths.adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, paths.recipe_path, dir, null);
    defer compiled.deinit();
    const cross_join = compiled.tasks[0].kind.cross_join;
    try std.testing.expectEqual(@as(usize, 3), cross_join.axes.len);
    try std.testing.expectEqualStrings("voltage", cross_join.axes[0].name);
    // An integer is a float when the variable holds floats.
    try std.testing.expectEqual(@as(f64, 1), cross_join.axes[0].values[0].float);
    try std.testing.expectEqual(@as(i64, 3), cross_join.axes[1].values[2].int);
    try std.testing.expectEqualStrings("slow", cross_join.axes[2].values[1].string.items());
    try std.testing.expectEqual(@as(u64, 12), cross_join.combinations());
    try std.testing.expect(cross_join.@"if" != null);
}

test "a cross join needs declared variables of single values and constants of their types, and no while" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    const paths = try writeRecipe(&workspace,
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\consts:
        \\  limit: 5
        \\vars:
        \\  channel: 0
        \\  samples: [0, 0]
        \\  voltage: 0.0
        \\tasks:
        \\  - name: wrong
        \\    cross_join:
        \\      missing: [1]
        \\      limit: [1]
        \\      channel: [1.5]
        \\      samples: [1]
        \\      voltage: ["${channel}"]
        \\    steps: []
        \\  - name: empty
        \\    cross_join:
        \\      channel: []
        \\    steps: []
        \\  - name: looping
        \\    while: true
        \\    cross_join:
        \\      channel: [1]
        \\    steps: []
    );
    defer gpa.free(paths.adapter_dir);
    defer gpa.free(paths.recipe_path);
    try expectPrecompileAnalysisFail(gpa, paths.adapter_dir, paths.recipe_path, &.{
        "variable '\x1b[4mmissing\x1b[0m' is not declared in recipe 'vars' section",
        "cannot assign to const variable '\x1b[4mlimit\x1b[0m'",
        "a cross_join value of variable '\x1b[4mchannel\x1b[0m' does not have the type of its value in 'vars'",
        "a cross_join value of variable '\x1b[4msamples\x1b[0m' does not have the type of its value in 'vars'",
        "cross_join values of variable '\x1b[4mvoltage\x1b[0m' are constants and cannot use '${...}'",
        "cross_join lists no values for variable '\x1b[4mchannel\x1b[0m'",
        "a task with 'cross_join' cannot also have 'while'",
    });
}
