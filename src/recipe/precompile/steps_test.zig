//! Tests of how precompile normalizes tasks and their steps (steps.zig).
const std = @import("std");
const testing = @import("../../testing.zig");
const expr = @import("../../expr.zig");
const precompilePath = @import("root.zig").precompilePath;
const test_helpers = @import("test_helpers.zig");

const vendor_psu_adapter = test_helpers.vendor_psu_adapter;
const expectPrecompileAnalysisFail = test_helpers.expectPrecompileAnalysisFail;

test "precompile rejects duplicate instrument in parallel block" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
        \\  output_on:
        \\    write: "OUTP ON"
    );
    try workspace.writeFile("recipes/duplicate_parallel_instrument.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars: {}
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - parallel:
        \\          - call: d1.set_voltage
        \\            args:
        \\              voltage: 5
        \\          - call: d1.output_on
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/duplicate_parallel_instrument.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    _ = precompilePath(gpa, std.testing.io, recipe_path, dir, &out.writer) catch |err| {
        try std.testing.expectEqual(error.AnalysisFail, err);
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "parallel steps cannot use instrument '\x1b[4md1\x1b[0m' more than once"));
        return;
    };

    return error.TestUnexpectedResult;
}

test "precompile rejects missing instrument references" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/missing_instrument.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars: {}
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: missing.set_voltage
        \\        args:
        \\          voltage: "1.0"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/missing_instrument.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "instrument '\x1b[4mmissing\x1b[0m' is not declared in recipe",
    });
}

test "precompile diagnostic includes step context" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/missing_command.yaml",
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
        \\        args:
        \\          voltage: "1.0"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/missing_command.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    _ = precompilePath(gpa, std.testing.io, recipe_path, dir, &out.writer) catch |err| {
        try std.testing.expectEqual(error.AnalysisFail, err);

        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "task 1 step 1"));
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "instrument=d1"));
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "adapter=psu0"));
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "command=missing"));
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "command not found"));
        return;
    };

    return error.TestUnexpectedResult;
}

test "precompile compute step" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/compute.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  v: 0
        \\  doubled: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "5"
        \\          channels: "1"
        \\        assign: v
        \\      - compute: "${v} * 2"
        \\        assign: doubled
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/compute.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expectEqual(@as(usize, 2), compiled.tasks[0].steps().len);

    // First step: instrument call
    switch (compiled.tasks[0].steps()[0].action) {
        .instrument_call => |ic| try std.testing.expectEqualStrings("set_voltage", ic.command.name),
        else => return error.TestUnexpectedResult,
    }

    // Second step: compute
    switch (compiled.tasks[0].steps()[1].action) {
        .compute => |comp| {
            try std.testing.expectEqual(@as(usize, 1), comp.save_slot);
        },
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 5), compiled.record_bindings.len);
    try std.testing.expectEqual(expr.VariableBinding{ .slot = 1 }, compiled.record_bindings[1]);
}

test "precompile compute step rejects missing assign" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/compute_no_save.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - compute: "1 + 2"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/compute_no_save.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "invalid configuration value type",
    });
}

test "precompile step with if guard" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/if_guard.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  power: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "5"
        \\          channels: "1"
        \\        if: "${power} > 100"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/if_guard.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expect(compiled.tasks[0].steps()[0].@"if" != null);
}

test "precompile rejects invalid step (neither call nor compute)" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/invalid_step.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - assign: orphan
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/invalid_step.yaml");
    defer gpa.free(recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "invalid configuration value type",
    });
}

test "precompile sequential task" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/sequential.yaml",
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
    const recipe_path = try workspace.realpathAlloc("recipes/sequential.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expectEqual(@as(usize, 1), compiled.tasks.len);
    try std.testing.expect(compiled.tasks[0].kind == .sequential);
    try std.testing.expectEqual(@as(usize, 1), compiled.tasks[0].steps().len);
}

test "precompile loop task with while" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/loop_task.yaml",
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
        \\    while: "$ITER < 10"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/loop_task.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expectEqual(@as(usize, 1), compiled.tasks.len);
    try std.testing.expect(compiled.tasks[0].kind == .loop);
    try std.testing.expectEqual(@as(usize, 1), compiled.tasks[0].steps().len);
}

test "precompile conditional task with if" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  set:
        \\    write: "VOLT {voltage:float}"
    );
    try workspace.writeFile("recipes/conditional_task.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  voltage: 5
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set
        \\        args:
        \\          voltage: "5"
        \\    if: "${voltage} > 0"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/conditional_task.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    try std.testing.expectEqual(@as(usize, 1), compiled.tasks.len);
    try std.testing.expect(compiled.tasks[0].kind == .conditional);
    try std.testing.expectEqual(@as(usize, 1), compiled.tasks[0].steps().len);
}

test "precompile sleep step" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/sleep_step.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  v: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - compute: "1 + 2"
        \\        assign: v
        \\      - sleep_ms: 100
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/sleep_step.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const task_steps = compiled.tasks[0].steps();
    try std.testing.expectEqual(@as(usize, 2), task_steps.len);
    switch (task_steps[1].action) {
        .sleep => |s| try std.testing.expectEqual(@as(u64, 100), s.duration_ms),
        else => return error.TestUnexpectedResult,
    }
}
