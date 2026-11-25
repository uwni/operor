const std = @import("std");
const tty = @import("../tty.zig");
const testing = @import("../testing.zig");
const session = @import("session.zig");
const Env = @import("Env.zig");
const Run = @import("Run.zig");
const TextRenderer = @import("TextRenderer.zig");

/// Runs a recipe to completion and writes its output to `opts.log`.
pub fn execute(allocator: std.mem.Allocator, opts: session.ExecOptions) !void {
    var env: Env = .init(allocator, opts.io, .{ .library = opts.visa_lib });
    defer env.deinit();
    var renderer: TextRenderer = .init(allocator, opts.log, tty.isatty(opts.io));
    defer renderer.deinit();

    const run = try Run.init(allocator, &env, opts.spec(), renderer.sink());
    defer run.deinit();
    try run.start();
    try run.wait();
}

const vendor_psu_adapter =
    \\metadata: {}
    \\commands:
    \\  set_voltage:
    \\    write: "VOLT {voltage:float},(@{channels:list})"
    \\    args:
    \\      channels:
    \\        separator: ","
;

test "executor execute dry run" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/r1_set_voltage.yaml",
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
        \\          voltage: 5
        \\          channels: [1, 2]
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/r1_set_voltage.yaml");
    defer gpa.free(recipe_path);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    const opts = session.ExecOptions{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .io = std.testing.io,
        .dry_run = true,
        .log = &out.writer,
    };

    try execute(gpa, opts);
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "dry-run"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "[SUMMARY]"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "frame buffer overflows: 0"));
}

test "executor pipeline creates csv frame sink during dry run" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml", vendor_psu_adapter);
    try workspace.writeFile("recipes/pipeline.yaml",
        \\instruments:
        \\  d1:
        \\    adapter: psu0.yaml
        \\    resource: "USB0::1::INSTR"
        \\pipeline:
        \\  buffer_size: 64
        \\  warn_usage_percent: 80
        \\  mode: safe
        \\  file_path: samples.csv
        \\  record: all
        \\stop_when: "$ITER >= 2"
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - call: d1.set_voltage
        \\        args:
        \\          voltage: 5
        \\          channels: [1, 2]
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/pipeline.yaml");
    defer gpa.free(recipe_path);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    try execute(gpa, .{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .dry_run = true,
        .io = std.testing.io,
        .log = &out.writer,
    });

    const file_data = try workspace.readFileAlloc(gpa, "recipes/samples.csv", 8 * 1024);
    defer gpa.free(file_data);

    // $ELAPSED_MS depends on how busy the machine is.
    const header = "\"$ITER\",\"$TASK_IDX\",\"$ELAPSED_MS\"\n";
    try std.testing.expect(std.mem.startsWith(u8, file_data, header ++ "\"0\",\"0\",\""));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, file_data, "\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "[SUMMARY]"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "buffer capacity: 64"));
}

test "executor propagates conditional task expression failures" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/conditional_fail.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: task
        \\    if: "1 / 0"
        \\    steps: []
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/conditional_fail.yaml");
    defer gpa.free(recipe_path);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    try std.testing.expectError(error.Diagnosed, execute(gpa, .{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .dry_run = true,
        .io = std.testing.io,
        .log = &out.writer,
    }));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "division by zero"));
}

test "executor propagates parallel step failures" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    try workspace.writeFile("recipes/parallel_fail.yaml",
        \\instruments: {}
        \\pipeline:
        \\  record: all
        \\vars:
        \\  out: 0
        \\tasks:
        \\  - name: task
        \\    steps:
        \\      - parallel:
        \\          - compute: "1 / 0"
        \\            assign: out
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    const recipe_path = try workspace.realpathAlloc("recipes/parallel_fail.yaml");
    defer gpa.free(recipe_path);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();

    try std.testing.expectError(error.Diagnosed, execute(gpa, .{
        .adapter_dir = adapter_dir,
        .recipe_path = recipe_path,
        .dry_run = true,
        .io = std.testing.io,
        .log = &out.writer,
    }));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "division by zero"));
}
