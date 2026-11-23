//! Tests of how precompile declares a recipe's variables and constants and
//! checks how they are used (slot_map.zig).
const std = @import("std");
const testing = @import("../../testing.zig");
const precompilePath = @import("root.zig").precompilePath;
const expectPrecompileAnalysisFail = @import("test_helpers.zig").expectPrecompileAnalysisFail;

test "precompile preserves initial variables" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/initial_vars.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  v_set: 1.0
        \\  name: scan
        \\tasks: []
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/initial_vars.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expectEqual(@as(usize, 2), compiled.initial_values.len);
    var found_float = false;
    var found_string = false;
    for (compiled.initial_values) |val| {
        switch (val) {
            .float => |number| {
                try std.testing.expectEqual(@as(f64, 1.0), number);
                found_float = true;
            },
            .string => |text| {
                try std.testing.expectEqualStrings("scan", text.items());
                found_string = true;
            },
            else => return error.TestUnexpectedResult,
        }
    }
    try std.testing.expect(found_float);
    try std.testing.expect(found_string);
}

test "precompile recipe with list variable" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/list_vars.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  idx: 0
        \\  voltages:
        \\    - 1.5
        \\    - 3.0
        \\    - 4.5
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - compute: "${voltages}[${idx}]"
        \\        assign: idx
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/list_vars.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    // Verify the list variable was parsed as initial values.
    // Slot 0 = idx (scalar), Slot 1 = voltages (list).
    const initial = compiled.initial_values;
    try std.testing.expectEqual(@as(usize, 2), initial.len);

    // idx = 0 (int or float)
    const idx_val = initial[0];
    switch (idx_val) {
        .int => |v| try std.testing.expectEqual(@as(i64, 0), v),
        .float => |v| try std.testing.expectApproxEqAbs(@as(f64, 0.0), v, 1e-9),
        else => return error.TestUnexpectedResult,
    }

    // voltages = [1.5, 3.0, 4.5]
    const list_val = initial[1];
    switch (list_val) {
        .list => |items| {
            try std.testing.expectEqual(@as(usize, 3), items.len());
            switch (items.items()[0]) {
                .float => |v| try std.testing.expectApproxEqAbs(@as(f64, 1.5), v, 1e-9),
                else => return error.TestUnexpectedResult,
            }
            switch (items.items()[2]) {
                .float => |v| try std.testing.expectApproxEqAbs(@as(f64, 4.5), v, 1e-9),
                else => return error.TestUnexpectedResult,
            }
        },
        else => return error.TestUnexpectedResult,
    }

    try std.testing.expectEqual(@as(usize, 2), compiled.list_slot_capacities.len);
    try std.testing.expectEqual(@as(usize, 0), compiled.list_slot_capacities[0]);
    try std.testing.expectEqual(@as(usize, 3), compiled.list_slot_capacities[1]);
}

test "precompile rejects undeclared variable use" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "V {voltage:float}"
    );
    try workspace.writeFile("recipes/undeclared.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: R
        \\pipeline:
        \\  record: all
        \\vars:
        \\  voltage: 1
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "5"
        \\        assign: undeclared_var
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/undeclared.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "variable '\x1b[4mundeclared_var\x1b[0m' is not declared in recipe 'vars' section",
    });
}

test "precompile rejects variable shadowing builtin" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/shadow_builtin.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  $ITER: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - compute: "1 + 1"
        \\        assign: $ITER
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/shadow_builtin.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "variable name '\x1b[4m$ITER\x1b[0m' conflicts with a built-in variable",
    });
}

test "precompile rejects assign to const" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "V {voltage:float}"
        \\    response: float
    );
    try workspace.writeFile("recipes/assign_const.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\consts:
        \\  fixed: 5.0
        \\vars:
        \\  result: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "1.0"
        \\        assign: fixed
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/assign_const.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "cannot assign to const variable '\x1b[4mfixed\x1b[0m'",
    });
}

test "precompile rejects duplicate const and var names" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/dup.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\consts:
        \\  x: 1
        \\vars:
        \\  x: 0
        \\tasks: []
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/dup.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "const and var sections both define variable '\x1b[4mx\x1b[0m'",
    });
}
