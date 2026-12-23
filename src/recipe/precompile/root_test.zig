//! End-to-end tests of recipe precompilation (`root.zig`).
const std = @import("std");
const testing = @import("../../testing.zig");
const precompilePath = @import("root.zig").precompilePath;
const vendor_psu_adapter = @import("test_helpers.zig").vendor_psu_adapter;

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
    try std.testing.expect(std.mem.eql(u8, step0.command.name, "set"));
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
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "at task 1 step 1"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "in teardown step 2"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, "teardown step 1"));
}

test "precompile merges adapter and recipe serial settings and validates them" {
    const gpa = std.testing.allocator;
    const instrument_mod = @import("../../instrument.zig");

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/serial_psu.yaml",
        \\instrument:
        \\  serial:
        \\    baud_rate: 9600
        \\    data_bits: 8
        \\    parity: none
        \\    stop_bits: 1
        \\    flow_control: none
        \\commands:
        \\  idn:
        \\    write: "*IDN?"
        \\    read: string
    );
    try workspace.writeFile("recipes/serial_override.yaml",
        \\instruments:
        \\  default_dev:
        \\    adapter: serial_psu.yaml
        \\    resource: "TCPIP0::1.2.3.4::INSTR"
        \\  fast_dev:
        \\    adapter: serial_psu.yaml
        \\    resource: "ASRL1::INSTR"
        \\    serial:
        \\      baud_rate: 115200
        \\      parity: even
        \\      stop_bits: 1.5
        \\pipeline:
        \\  record: all
        \\vars:
        \\  id: ""
        \\tasks:
        \\  - name: query
        \\    steps:
        \\      - call: fast_dev.idn
        \\        assign: id
    );
    try workspace.writeFile("recipes/serial_bad.yaml",
        \\instruments:
        \\  bad_dev:
        \\    adapter: serial_psu.yaml
        \\    resource: "ASRL1::INSTR"
        \\    serial:
        \\      baud_rate: 0
        \\      data_bits: 9
        \\      parity: bogus
        \\pipeline:
        \\  record: all
        \\vars:
        \\  id: ""
        \\tasks:
        \\  - name: query
        \\    steps:
        \\      - call: bad_dev.idn
        \\        assign: id
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    const ok_path = try workspace.realpathAlloc("recipes/serial_override.yaml");
    defer gpa.free(ok_path);
    var compiled = try precompilePath(gpa, std.testing.io, ok_path, dir, null);
    defer compiled.deinit();

    const default_dev = compiled.instruments.getPtr("default_dev").?;
    try std.testing.expectEqual(@as(?u32, 9600), default_dev.options.serial.baud_rate);
    try std.testing.expect(!default_dev.options.serial_required);

    const fast_dev = compiled.instruments.getPtr("fast_dev").?;
    try std.testing.expectEqual(@as(?u32, 115200), fast_dev.options.serial.baud_rate);
    try std.testing.expectEqual(@as(?u8, 8), fast_dev.options.serial.data_bits);
    try std.testing.expectEqual(@as(?instrument_mod.SerialParity, .even), fast_dev.options.serial.parity);
    try std.testing.expectEqual(@as(?instrument_mod.SerialStopBits, .@"1.5"), fast_dev.options.serial.stop_bits);
    try std.testing.expectEqual(@as(?instrument_mod.SerialFlowControl, .none), fast_dev.options.serial.flow_control);
    try std.testing.expect(fast_dev.options.serial_required);

    const bad_path = try workspace.realpathAlloc("recipes/serial_bad.yaml");
    defer gpa.free(bad_path);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try std.testing.expectError(error.AnalysisFail, precompilePath(gpa, std.testing.io, bad_path, dir, &out.writer));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "instrument=bad_dev"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "baud_rate"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "data_bits"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "parity"));
}
