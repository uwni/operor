//! Tests of how precompile compiles expressions: it binds their variables and
//! folds what is constant (expr_compile.zig).
const std = @import("std");
const testing = @import("../../testing.zig");
const precompilePath = @import("root.zig").precompilePath;
const expectPrecompileAnalysisFail = @import("test_helpers.zig").expectPrecompileAnalysisFail;

test "precompile rejects undeclared variable in expression" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/undeclared_expr.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  v: 1
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - compute: "${v} + ${x}"
        \\        assign: v
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/undeclared_expr.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "variable '\x1b[4mx\x1b[0m' is not declared in recipe 'vars' section",
    });
}

test "precompile const-folds join() in step args" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float},(@{channels:list})"
        \\    args:
        \\      channels:
        \\        separator: ","
    );
    try workspace.writeFile("recipes/const_join.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\consts:
        \\  channels:
        \\    - 1
        \\    - 2
        \\    - 3
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "5.0"
        \\          channels: 'join(${channels}, ",")'
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/const_join.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const step = compiled.tasks[0].steps()[0].action.instrument_call;
    const channels_arg = step.args[step.command.argIndex("channels").?];
    // The join expression should be const-folded to a literal string "1,2,3".
    switch (channels_arg) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_string => |s| try std.testing.expectEqualStrings("1,2,3", s),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile const scalar expression folding" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "V {voltage:float}"
    );
    try workspace.writeFile("recipes/const_arith.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\consts:
        \\  base_v: 3.0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "${base_v} * 2"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/const_arith.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const step = compiled.tasks[0].steps()[0].action.instrument_call;
    const voltage_arg = step.args[step.command.argIndex("voltage").?];
    switch (voltage_arg) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_float => |f| try std.testing.expectApproxEqAbs(@as(f64, 6.0), f, 1e-9),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile does not fold expressions referencing runtime vars" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "V {voltage:float}"
    );
    try workspace.writeFile("recipes/no_fold.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  v: 1.0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "${v} * 2"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/no_fold.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const step = compiled.tasks[0].steps()[0].action.instrument_call;
    const voltage_arg = step.args[step.command.argIndex("voltage").?];
    switch (voltage_arg) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 3), e.ops.len);
            switch (e.ops[0]) {
                .load_var => |binding| switch (binding) {
                    .slot => |slot| try std.testing.expectEqual(@as(usize, 0), slot),
                    .builtin => return error.TestUnexpectedResult,
                },
                else => return error.TestUnexpectedResult,
            }
            switch (e.ops[1]) {
                .push_int => |value| try std.testing.expectEqual(@as(i64, 2), value),
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expect(e.ops[2] == .mul);
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile partially folds const prefix with runtime var" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "V {voltage:float}"
    );
    try workspace.writeFile("recipes/partial_fold.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\consts:
        \\  base: 1
        \\vars:
        \\  v: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "${base} + 2 + ${v}"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/partial_fold.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const step = compiled.tasks[0].steps()[0].action.instrument_call;
    const voltage_arg = step.args[step.command.argIndex("voltage").?];
    switch (voltage_arg) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 3), e.ops.len);
            switch (e.ops[0]) {
                .push_int => |value| try std.testing.expectEqual(@as(i64, 3), value),
                else => return error.TestUnexpectedResult,
            }
            switch (e.ops[1]) {
                .load_var => |binding| switch (binding) {
                    .slot => |slot| try std.testing.expectEqual(@as(usize, 0), slot),
                    .builtin => return error.TestUnexpectedResult,
                },
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expect(e.ops[2] == .add);
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile reassociates builtin plus trailing constants" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/reassoc.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  out: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - compute: "$ITER + 1 + 2"
        \\        assign: out
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/reassoc.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    switch (compiled.tasks[0].steps()[0].action) {
        .compute => |comp| {
            try std.testing.expectEqual(@as(usize, 3), comp.expression.ops.len);
            switch (comp.expression.ops[0]) {
                .load_var => |binding| switch (binding) {
                    .builtin => |builtin| try std.testing.expect(builtin == .iter),
                    .slot => return error.TestUnexpectedResult,
                },
                else => return error.TestUnexpectedResult,
            }
            switch (comp.expression.ops[1]) {
                .push_int => |value| try std.testing.expectEqual(@as(i64, 3), value),
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expect(comp.expression.ops[2] == .add);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "precompile simplifies logical rhs constant" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/logical_simplify.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  a: 0
        \\stop_when: "${a} && (1 + 2)"
        \\tasks: []
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/logical_simplify.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const stop_when = compiled.stop_when orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), stop_when.ops.len);
    switch (stop_when.ops[0]) {
        .load_var => |binding| switch (binding) {
            .slot => |slot| try std.testing.expectEqual(@as(usize, 0), slot),
            .builtin => return error.TestUnexpectedResult,
        },
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expect(stop_when.ops[1] == .to_bool);
}
