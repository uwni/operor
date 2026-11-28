//! Tests of how precompile checks a recipe's pipeline section and resolves
//! its record columns (pipeline.zig).
const std = @import("std");
const testing = @import("../../testing.zig");
const expr = @import("../../expr.zig");
const precompilePath = @import("root.zig").precompilePath;
const vendor_psu_adapter = @import("test_helpers.zig").vendor_psu_adapter;
const expectPrecompileAnalysisFail = @import("test_helpers.zig").expectPrecompileAnalysisFail;

test "precompile diagnostic for missing pipeline" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/no_pipeline.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 1.0
        \\          channels: [1]
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/no_pipeline.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    _ = precompilePath(gpa, std.testing.io, recipe_path, dir, &out.writer) catch |err| {
        try std.testing.expectEqual(error.AnalysisFail, err);

        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "missing required 'pipeline'"));
        return;
    };

    return error.TestUnexpectedResult;
}

test "precompile diagnostic for missing record" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/no_record.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline: {}
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 1.0
        \\          channels: [1]
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/no_record.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    _ = precompilePath(gpa, std.testing.io, recipe_path, dir, &out.writer) catch |err| {
        try std.testing.expectEqual(error.AnalysisFail, err);

        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "missing required 'record'"));
        return;
    };

    return error.TestUnexpectedResult;
}

test "precompile accepts record with declared unassigned variable" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/bad_record.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: [voltage, nonexistent]
        \\vars:
        \\  voltage: 0
        \\  nonexistent: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "1.0"
        \\          channels: [1, 2]
        \\        assign: voltage
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/bad_record.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    switch (compiled.pipeline.record.?) {
        .explicit => |columns| {
            try std.testing.expectEqual(@as(usize, 2), columns.len);
            try std.testing.expectEqualStrings("voltage", columns[0]);
            try std.testing.expectEqualStrings("nonexistent", columns[1]);
        },
        .all => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 2), compiled.record_bindings.len);
    try std.testing.expectEqual(expr.VariableBinding{ .slot = 0 }, compiled.record_bindings[0]);
    try std.testing.expectEqual(expr.VariableBinding{ .slot = 1 }, compiled.record_bindings[1]);
}

test "precompile rejects record column referencing const" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/record_const.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [limit]
        \\consts:
        \\  limit: 10
        \\tasks:
        \\  - name: task
        \\    steps: []
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/record_const.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    _ = precompilePath(gpa, std.testing.io, recipe_path, dir, &out.writer) catch |err| {
        try std.testing.expectEqual(error.AnalysisFail, err);
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "pipeline record references const '\x1b[4mlimit\x1b[0m'"));
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "consts are compile-time values and cannot be recorded"));
        try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "Declare it in 'vars'"));
        return;
    };

    return error.TestUnexpectedResult;
}

test "precompile accepts valid record subset" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/record_ok.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: [voltage]
        \\vars:
        \\  voltage: 0
        \\  doubled: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "1.0"
        \\          channels: [1, 2]
        \\        assign: voltage
        \\      - compute: "${voltage} * 2"
        \\        assign: doubled
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/record_ok.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    switch (compiled.pipeline.record.?) {
        .explicit => |columns| {
            try std.testing.expectEqual(@as(usize, 1), columns.len);
            try std.testing.expectEqualStrings("voltage", columns[0]);
        },
        .all => return error.TestUnexpectedResult,
    }
}

test "precompile expands record all into explicit assign list" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/record_all.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  voltage: 0
        \\  doubled: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 5
        \\          channels: [1]
        \\        assign: voltage
        \\      - compute: "${voltage} * 2"
        \\        assign: doubled
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/record_all.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const record = compiled.pipeline.record orelse return error.TestUnexpectedResult;
    switch (record) {
        .explicit => |columns| {
            try std.testing.expectEqual(@as(usize, 5), columns.len);
            try std.testing.expectEqualStrings("voltage", columns[0]);
            try std.testing.expectEqualStrings("doubled", columns[1]);
            try std.testing.expectEqualStrings("$ITER", columns[2]);
            try std.testing.expectEqualStrings("$TASK_IDX", columns[3]);
            try std.testing.expectEqualStrings("$ELAPSED_MS", columns[4]);
        },
        .all => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 5), compiled.record_bindings.len);
    try std.testing.expectEqual(expr.VariableBinding{ .slot = 0 }, compiled.record_bindings[0]);
    try std.testing.expectEqual(expr.VariableBinding{ .slot = 1 }, compiled.record_bindings[1]);
    try std.testing.expectEqual(expr.VariableBinding{ .builtin = .iter }, compiled.record_bindings[2]);
    try std.testing.expectEqual(expr.VariableBinding{ .builtin = .task_idx }, compiled.record_bindings[3]);
    try std.testing.expectEqual(expr.VariableBinding{ .builtin = .elapsed_ms }, compiled.record_bindings[4]);
}

test "precompile rejects file_path placeholders other than run and recipe" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/r.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\  file_path: "data/{recipe}/{run}-{date}.csv"
        \\tasks: []
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);
    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "pipeline file_path has unknown placeholder '\x1b[4m{date}\x1b[0m'; it can use {run} and {recipe}",
    });
}

test "precompile accepts pipeline.database boolean and object forms and infers column types" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/bool.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [v, count, ok, note, trace, $ITER]
        \\  database: true
        \\vars:
        \\  v: 0.0
        \\  count: 0
        \\  ok: false
        \\  note: ""
        \\  trace: [0.0, 1.0]
        \\tasks: []
    );
    try workspace.writeFile("recipes/opts.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [v]
        \\  database:
        \\    schema: optical
        \\    prefix: phase_power
        \\vars:
        \\  v: 0.0
        \\tasks: []
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    const bool_path = try workspace.realpathAlloc("recipes/bool.yaml");
    defer gpa.free(bool_path);
    var compiled_bool = try precompilePath(gpa, std.testing.io, bool_path, dir, null);
    defer compiled_bool.deinit();
    try std.testing.expect(compiled_bool.pipeline.database.?.isEnabled());
    try std.testing.expectEqual(@as(?[]const u8, null), compiled_bool.pipeline.database.?.schema());
    try std.testing.expectEqual(@as(?[]const u8, null), compiled_bool.pipeline.database.?.prefix());
    const ColumnType = @import("../compiled.zig").ColumnType;
    try std.testing.expectEqualSlices(ColumnType, &.{ .float, .int, .bool, .string, .float_list, .int }, compiled_bool.record_types);

    const opts_path = try workspace.realpathAlloc("recipes/opts.yaml");
    defer gpa.free(opts_path);
    var compiled_opts = try precompilePath(gpa, std.testing.io, opts_path, dir, null);
    defer compiled_opts.deinit();
    try std.testing.expect(compiled_opts.pipeline.database.?.isEnabled());
    try std.testing.expectEqualStrings("optical", compiled_opts.pipeline.database.?.schema().?);
    try std.testing.expectEqualStrings("phase_power", compiled_opts.pipeline.database.?.prefix().?);
}

test "precompile rejects reserved database columns and invalid database schema or prefix" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);

    try workspace.writeFile("recipes/reserved.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [seq, recorded_at]
        \\  database: true
        \\vars:
        \\  seq: 0
        \\  recorded_at: 0
        \\tasks: []
    );
    const reserved_path = try workspace.realpathAlloc("recipes/reserved.yaml");
    defer gpa.free(reserved_path);
    try expectPrecompileAnalysisFail(gpa, adapter_dir, reserved_path, &.{
        "recorded variable '\x1b[4mseq\x1b[0m' conflicts with a reserved database table column (seq, recorded_at)",
        "recorded variable '\x1b[4mrecorded_at\x1b[0m' conflicts with a reserved database table column (seq, recorded_at)",
    });

    try workspace.writeFile("recipes/bad_opts.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [v]
        \\  database:
        \\    schema: ""
        \\    prefix: "___"
        \\vars:
        \\  v: 0.0
        \\tasks: []
    );
    const bad_opts_path = try workspace.realpathAlloc("recipes/bad_opts.yaml");
    defer gpa.free(bad_opts_path);
    try expectPrecompileAnalysisFail(gpa, adapter_dir, bad_opts_path, &.{
        "pipeline database schema '\x1b[4m\x1b[0m' is not a valid PostgreSQL identifier",
        "pipeline database prefix '\x1b[4m___\x1b[0m' cannot be used in a PostgreSQL table name",
    });

    // Without pipeline.database enabled, variables named `seq` are still allowed.
    try workspace.writeFile("recipes/no_db.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: [seq]
        \\  database: false
        \\vars:
        \\  seq: 0
        \\tasks: []
    );
    const no_db_path = try workspace.realpathAlloc("recipes/no_db.yaml");
    defer gpa.free(no_db_path);
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);
    var ok = try precompilePath(gpa, std.testing.io, no_db_path, dir, null);
    ok.deinit();
}

test "precompile rejects buffer_size above the maximum limit" {
    const gpa = std.testing.allocator;
    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();
    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/huge_buf.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\  buffer_size: 2000000
        \\tasks: []
    );
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/huge_buf.yaml");
    defer gpa.free(recipe_path);
    try expectPrecompileAnalysisFail(gpa, adapter_dir, recipe_path, &.{
        "invalid pipeline configuration",
    });
}
