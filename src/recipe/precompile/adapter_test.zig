//! Tests of how precompile compiles the adapter commands a recipe calls and
//! how the compiled commands render (adapter.zig).
const std = @import("std");
const Adapter = @import("../../adapter/Adapter.zig");
const testing = @import("../../testing.zig");
const diagnostic = @import("../../diagnostic.zig");
const recipe_ir = @import("../compiled.zig");
const command_mod = @import("../command.zig");
const compileCommand = @import("adapter.zig").compileCommand;
const precompilePath = @import("root.zig").precompilePath;

test "precompile stores only referenced commands" {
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
    try workspace.writeFile("recipes/r1_set_voltage.yaml",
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
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: "1.0"
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r1_set_voltage.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const instrument = compiled.instruments.get("d1") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 1), instrument.commands.count());
    try std.testing.expect(instrument.commands.contains("set_voltage"));
    try std.testing.expect(!instrument.commands.contains("output_on"));
}

test "precompiled command renders via helper" {
    const gpa = std.testing.allocator;
    var cmd_arena: std.heap.ArenaAllocator = .init(gpa);
    defer cmd_arena.deinit();
    const alloc = cmd_arena.allocator();
    var diags: diagnostic.Diagnostics = .init(null, "<test>");

    const source = try Adapter.Command.parse(alloc, "VOLT {voltage:float}", null, null, diags.reporter());

    var instrument = recipe_ir.PrecompiledInstrument{
        .adapter_name = "psu",
        .resource = "USB0::1::INSTR",
        .commands = std.StringHashMap(*const command_mod.PrecompiledCommand).init(alloc),
        .write_termination = "\n",
        .options = .{},
    };
    defer instrument.commands.deinit();

    var compiled = try compileCommand(gpa, gpa, source, &instrument, null, null, diags.reporter(), .{});
    defer compiled.deinit(gpa);

    try std.testing.expect(compiled.instrument == &instrument);
    try std.testing.expectEqual(@as(usize, 1), compiled.args.len);
    try std.testing.expectEqualStrings("voltage", compiled.args[0].name);

    const args = [_]recipe_ir.Value{
        .{ .float = 3.3 },
    };

    var stack_buf: [32]u8 = undefined;
    var rendered = try compiled.render(gpa, stack_buf[0..], args[0..], instrument.write_termination, null);
    defer rendered.deinit(gpa);

    try std.testing.expectEqualStrings("VOLT 3.3\n", rendered.bytes);
    try std.testing.expect(rendered.owned == null);
}

test "precompiled command render falls back to heap when suffix leaves too little stack space" {
    const gpa = std.testing.allocator;
    var cmd_arena: std.heap.ArenaAllocator = .init(gpa);
    defer cmd_arena.deinit();
    const alloc = cmd_arena.allocator();
    var diags: diagnostic.Diagnostics = .init(null, "<test>");

    const source = try Adapter.Command.parse(alloc, "VOLT {voltage:float}", null, null, diags.reporter());

    var instrument = recipe_ir.PrecompiledInstrument{
        .adapter_name = "psu",
        .resource = "USB0::1::INSTR",
        .commands = std.StringHashMap(*const command_mod.PrecompiledCommand).init(alloc),
        .write_termination = "\r\n",
        .options = .{},
    };
    defer instrument.commands.deinit();

    var compiled = try compileCommand(gpa, gpa, source, &instrument, null, null, diags.reporter(), .{});
    defer compiled.deinit(gpa);

    const args = [_]recipe_ir.Value{
        .{ .string = recipe_ir.Value.String.borrow("1234567890") },
    };

    var stack_buf: [8]u8 = undefined;
    var rendered = try compiled.render(gpa, stack_buf[0..], args[0..], instrument.write_termination, null);
    defer rendered.deinit(gpa);

    try std.testing.expect(rendered.owned != null);
    try std.testing.expectEqualStrings("VOLT 1234567890\r\n", rendered.bytes);
}

test "float_precision controls decimal places in rendered command" {
    const gpa = std.testing.allocator;
    var cmd_arena: std.heap.ArenaAllocator = .init(gpa);
    defer cmd_arena.deinit();
    const alloc = cmd_arena.allocator();
    var diags: diagnostic.Diagnostics = .init(null, "<test>");

    const source = try Adapter.Command.parse(alloc, "VOLT {voltage:float}", null, null, diags.reporter());

    var instrument = recipe_ir.PrecompiledInstrument{
        .adapter_name = "psu",
        .resource = "USB0::1::INSTR",
        .commands = std.StringHashMap(*const command_mod.PrecompiledCommand).init(alloc),
        .write_termination = "\n",
        .options = .{},
    };
    defer instrument.commands.deinit();

    var compiled = try compileCommand(gpa, gpa, source, &instrument, null, null, diags.reporter(), .{});
    defer compiled.deinit(gpa);

    const args = [_]recipe_ir.Value{
        .{ .float = 3.14159265 },
    };

    var stack_buf: [64]u8 = undefined;

    var r2 = try compiled.render(gpa, stack_buf[0..], args[0..], instrument.write_termination, 2);
    defer r2.deinit(gpa);
    try std.testing.expectEqualStrings("VOLT 3.14\n", r2.bytes);

    var r0 = try compiled.render(gpa, stack_buf[0..], args[0..], instrument.write_termination, 0);
    defer r0.deinit(gpa);
    try std.testing.expectEqualStrings("VOLT 3\n", r0.bytes);

    // Without precision (null): shortest representation
    var rn = try compiled.render(gpa, stack_buf[0..], args[0..], instrument.write_termination, null);
    defer rn.deinit(gpa);
    try std.testing.expectEqualStrings("VOLT 3.14159265\n", rn.bytes);
}

test "adapter arg precision overrides recipe global float precision" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/laser.yaml",
        \\metadata: {}
        \\commands:
        \\  tune:
        \\    write: "WA{wavelength:float};CU{current:float}"
        \\    args:
        \\      wavelength:
        \\        precision: 2
    );
    try workspace.writeFile("recipes/precision.yaml",
        \\instruments:
        \\  laser:
        \\    adapter: laser.yaml
        \\    resource: R
        \\pipeline:
        \\  record: all
        \\float_precision: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: laser.tune
        \\        args:
        \\          wavelength: 1550.126
        \\          current: 12.7
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/precision.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const call = compiled.tasks[0].steps()[0].action.instrument_call;
    var args: [2]recipe_ir.Value = undefined;
    args[call.command.argIndex("wavelength").?] = .{ .float = 1550.126 };
    args[call.command.argIndex("current").?] = .{ .float = 12.7 };

    var stack_buf: [64]u8 = undefined;
    var rendered = try call.command.render(gpa, stack_buf[0..], args[0..], call.command.instrument.write_termination, compiled.float_precision);
    defer rendered.deinit(gpa);

    try std.testing.expectEqualStrings("WA1550.13;CU13", rendered.bytes);
}

test "precompiled command applies bool format from adapter defaults" {
    const gpa = std.testing.allocator;
    var cmd_arena: std.heap.ArenaAllocator = .init(gpa);
    defer cmd_arena.deinit();
    const alloc = cmd_arena.allocator();
    var diags: diagnostic.Diagnostics = .init(null, "<test>");

    const source = try Adapter.Command.parse(alloc, "OUTP {state:bool}", null, null, diags.reporter());

    var instrument = recipe_ir.PrecompiledInstrument{
        .adapter_name = "psu",
        .resource = "USB0::1::INSTR",
        .commands = std.StringHashMap(*const command_mod.PrecompiledCommand).init(alloc),
        .write_termination = "\n",
        .options = .{},
    };
    defer instrument.commands.deinit();

    var compiled = try compileCommand(gpa, gpa, source, &instrument, .{ .true_text = "ON", .false_text = "OFF" }, null, diags.reporter(), .{});
    defer compiled.deinit(gpa);

    const args = [_]recipe_ir.Value{
        .{ .bool = true },
    };

    var stack_buf: [32]u8 = undefined;
    var rendered = try compiled.render(gpa, stack_buf[0..], args[0..], instrument.write_termination, null);
    defer rendered.deinit(gpa);

    try std.testing.expectEqualStrings("OUTP ON\n", rendered.bytes);
}

test "precompiled command applies list separators and element formats" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\commands:
        \\  configure:
        \\    write: "OUTP {states:list};VOLT {voltages:list}"
        \\    args:
        \\      states:
        \\        true: "ON"
        \\        false: "OFF"
        \\        separator: "|"
        \\      voltages:
        \\        separator: ";"
    );
    try workspace.writeFile("recipes/list_format.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.configure
        \\        args:
        \\          states: [true, false]
        \\          voltages: [1.0, 2.5]
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/list_format.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var compiled = try precompilePath(gpa, std.testing.io, recipe_path, dir, null);
    defer compiled.deinit();

    const call = compiled.tasks[0].steps()[0].action.instrument_call;
    const state_items = [_]recipe_ir.Value{ .{ .bool = true }, .{ .bool = false } };
    const voltage_items = [_]recipe_ir.Value{ .{ .float = 1.0 }, .{ .float = 2.5 } };
    var args: [2]recipe_ir.Value = undefined;
    args[call.command.argIndex("states").?] = .{ .list = recipe_ir.Value.List.borrow(state_items[0..]) };
    args[call.command.argIndex("voltages").?] = .{ .list = recipe_ir.Value.List.borrow(voltage_items[0..]) };

    var stack_buf: [64]u8 = undefined;
    var rendered = try call.command.render(gpa, stack_buf[0..], args[0..], call.command.instrument.write_termination, 1);
    defer rendered.deinit(gpa);

    try std.testing.expectEqualStrings("OUTP ON|OFF;VOLT 1.0;2.5", rendered.bytes);
}

test "precompile rejects partial bool arg map" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml",
        \\instrument: {}
        \\commands:
        \\  output:
        \\    write: "OUTP {state:bool}"
        \\    args:
        \\      state:
        \\        true: "ON"
    );

    try workspace.writeFile("recipes/r.yaml",
        \\instruments:
        \\  psu:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: psu.output
        \\        args:
        \\          state: true
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r.yaml");
    defer gpa.free(recipe_path);

    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    try std.testing.expectError(error.AnalysisFail, precompilePath(gpa, std.testing.io, recipe_path, dir, null));
}
