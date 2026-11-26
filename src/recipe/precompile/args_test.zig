//! Tests of how precompile checks a step's arguments against its command's
//! placeholders and compiles them (args.zig).
const std = @import("std");
const testing = @import("../../testing.zig");
const recipe_ir = @import("../compiled.zig");
const precompilePath = @import("root.zig").precompilePath;
const test_helpers = @import("test_helpers.zig");

const vendor_psu_adapter = test_helpers.vendor_psu_adapter;
const expectPrecompileAnalysisFail = test_helpers.expectPrecompileAnalysisFail;

test "precompile preserves typed literal step arguments" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/cfg.yaml",
        \\metadata: {}
        \\commands:
        \\  configure:
        \\    write: "CONF {count:int} {voltage:float} {enabled:bool} {channels:list} {mirror:string}"
        \\    args:
        \\      channels:
        \\        separator: ","
    );
    try workspace.writeFile("recipes/typed_args.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: cfg.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\vars:
        \\  target: mir
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.configure
        \\        args:
        \\          count: 5
        \\          voltage: 1.25
        \\          enabled: true
        \\          channels: [1, 2]
        \\          mirror: "${target}"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/typed_args.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const args = compiled.tasks[0].steps()[0].action.instrument_call.args;

    const command = compiled.tasks[0].steps()[0].action.instrument_call.command;

    const count = args[command.argIndex("count").?];
    switch (count) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_int => |n| try std.testing.expectEqual(@as(i64, 5), n),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }

    const voltage = args[command.argIndex("voltage").?];
    switch (voltage) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_float => |n| try std.testing.expectApproxEqAbs(@as(f64, 1.25), n, 1e-9),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }

    const enabled = args[command.argIndex("enabled").?];
    switch (enabled) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .push_bool => |b| try std.testing.expect(b),
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }

    const channels = args[command.argIndex("channels").?];
    switch (channels) {
        .scalar => return error.TestUnexpectedResult,
        .list => |items| {
            try std.testing.expectEqual(@as(usize, 2), items.len);
            try std.testing.expectEqual(@as(usize, 1), items[0].ops.len);
            switch (items[0].ops[0]) {
                .push_int => |n| try std.testing.expectEqual(@as(i64, 1), n),
                else => return error.TestUnexpectedResult,
            }
            try std.testing.expectEqual(@as(usize, 1), items[1].ops.len);
            switch (items[1].ops[0]) {
                .push_int => |n| try std.testing.expectEqual(@as(i64, 2), n),
                else => return error.TestUnexpectedResult,
            }
        },
    }

    const mirror = args[command.argIndex("mirror").?];
    switch (mirror) {
        .scalar => |e| {
            try std.testing.expectEqual(@as(usize, 1), e.ops.len);
            switch (e.ops[0]) {
                .load_var => |binding| switch (binding) {
                    .slot => |slot| try std.testing.expect(slot < compiled.initial_values.len),
                    .builtin => return error.TestUnexpectedResult,
                },
                else => return error.TestUnexpectedResult,
            }
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile validates command arguments" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/missing_argument.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
    );
    try workspace.writeFile("recipes/unexpected_argument.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "1.0"
        \\          channels: [1]
        \\          channel: 1
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const missing_argument_path = try workspace.realpathAlloc("recipes/missing_argument.yaml");
    defer gpa.free(missing_argument_path);
    const unexpected_argument_path = try workspace.realpathAlloc("recipes/unexpected_argument.yaml");
    defer gpa.free(unexpected_argument_path);

    var missing_dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer missing_dir.close(std.testing.io);
    try std.testing.expectError(error.AnalysisFail, precompilePath(gpa, std.testing.io, missing_argument_path, missing_dir, null));

    try expectPrecompileAnalysisFail(gpa, adapter_dir, unexpected_argument_path, &.{
        "unexpected command argument '\x1b[4mchannel\x1b[0m'",
    });
}

test "precompile allows omitted optional group arguments" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}[,(@{channels:list})]"
        \\    args:
        \\      channels:
        \\        separator: ","
    );
    try workspace.writeFile("recipes/r.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 1.0
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const call = compiled.tasks[0].steps()[0].action.instrument_call;
    const command = call.command;
    const channels_idx = command.argIndex("channels") orelse return error.TestUnexpectedResult;
    try std.testing.expect(command.args[channels_idx].is_optional);

    switch (call.args[channels_idx]) {
        .scalar => |e| switch (e.ops[0]) {
            .push_string => |s| try std.testing.expectEqualStrings("", s),
            else => return error.TestUnexpectedResult,
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "precompile uses adapter argument defaults for omitted arguments" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/switch.yaml",
        \\metadata: {}
        \\commands:
        \\  select_channel:
        \\    write: "INST {channel:string}"
        \\    args:
        \\      channel:
        \\        default: "1"
    );
    try workspace.writeFile("recipes/r.yaml",
        \\instruments:
        \\  sw:
        \\    adapter: switch.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: sw.select_channel
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const call = compiled.tasks[0].steps()[0].action.instrument_call;
    const channel_idx = call.command.argIndex("channel") orelse return error.TestUnexpectedResult;
    try std.testing.expect(!call.command.args[channel_idx].is_optional);

    switch (call.args[channel_idx]) {
        .scalar => |e| switch (e.ops[0]) {
            .push_string => |s| try std.testing.expectEqualStrings("1", s),
            else => return error.TestUnexpectedResult,
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "option args validate static values and dynamic renders" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/trigger.yaml",
        \\metadata: {}
        \\commands:
        \\  source:
        \\    write: "TRIG:SOUR {source:option}"
        \\    args:
        \\      source:
        \\        options:
        \\          IMM: IMM
        \\          BUS: BUS
    );
    try workspace.writeFile("recipes/invalid_option.yaml",
        \\instruments:
        \\  trig:
        \\    adapter: trigger.yaml
        \\    resource: R
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: trig.source
        \\        args:
        \\          source: EXT
    );
    try workspace.writeFile("recipes/dynamic_option.yaml",
        \\instruments:
        \\  trig:
        \\    adapter: trigger.yaml
        \\    resource: R
        \\pipeline:
        \\  record: all
        \\vars:
        \\  source: EXT
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: trig.source
        \\        args:
        \\          source: "${source}"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const invalid_recipe_path = try workspace.realpathAlloc("recipes/invalid_option.yaml");
    defer gpa.free(invalid_recipe_path);
    const dynamic_recipe_path = try workspace.realpathAlloc("recipes/dynamic_option.yaml");
    defer gpa.free(dynamic_recipe_path);

    try expectPrecompileAnalysisFail(gpa, adapter_dir, invalid_recipe_path, &.{
        "argument value is not one of the adapter option values",
    });

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, dynamic_recipe_path, dir, null);
    defer compiled.deinit();

    const call = compiled.tasks[0].steps()[0].action.instrument_call;
    var args = [_]recipe_ir.Value{
        .{ .string = recipe_ir.Value.String.borrow("IMM") },
    };

    var stack_buf: [64]u8 = undefined;
    var rendered = try call.command.render(gpa, stack_buf[0..], args[0..], call.target.write_termination.constSlice(), null);
    defer rendered.deinit(gpa);
    try std.testing.expectEqualStrings("TRIG:SOUR IMM", rendered.bytes);

    args[0] = .{ .string = recipe_ir.Value.String.borrow("EXT") };
    try std.testing.expectError(error.InvalidOptionValue, call.command.render(gpa, stack_buf[0..], args[0..], call.target.write_termination.constSlice(), null));
}
