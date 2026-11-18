const std = @import("std");
pub const tty = @import("tty.zig");

/// Document parsing helpers for adapter and recipe files.
pub const doc_parse = @import("doc_parse.zig");
/// Expression parser and evaluator for compute steps and `if` guards.
pub const expr = @import("expr.zig");
/// Adapter parsing APIs.
pub const Adapter = @import("adapter/Adapter.zig");
/// Recipe execution engine.
pub const executor = @import("executor/root.zig");
/// Recipe parsing and precompilation APIs.
pub const recipe = @import("recipe/root.zig");
/// Low-level VISA integration layer.
pub const visa = @import("visa/root.zig");
/// Ctrl-C handling for the executables.
pub const interrupt = @import("interrupt.zig");
/// How the executables set up their allocator and Io.
pub const process_init = @import("process_init.zig");
/// operord's server, which runs recipes for its clients.
pub const daemon = @import("daemon/root.zig");
const repl_mod = @import("repl.zig");

/// Execution options re-exported from the executor module.
pub const ExecOptions = executor.ExecOptions;
/// A single recipe execution; see `executor.Run`.
pub const Run = executor.Run;
/// Process-wide resources shared by runs.
pub const Env = executor.Env;
/// What a `Run` executes and how.
pub const RunSpec = executor.RunSpec;
/// Renders run events as CLI text.
pub const TextRenderer = executor.TextRenderer;
/// Resource listing result re-exported from the VISA layer.
pub const ResourceList = visa.ResourceList;

/// Recommended stdin buffer size for the interactive REPL.
pub const repl_stdin_buffer_bytes = repl_mod.stdin_buffer_bytes;

/// Executes a recipe against its referenced instruments.
pub fn execute(allocator: std.mem.Allocator, opts: ExecOptions) !void {
    try executor.execute(allocator, opts);
}

/// Enumerates VISA resources visible to the default resource manager.
/// `visa_lib` optionally overrides the VISA shared library path.
pub fn listResources(allocator: std.mem.Allocator, visa_lib: ?[]const u8) !ResourceList {
    const vtable = try visa.loader.load(visa_lib, null);
    var rm = try visa.ResourceManager.init(&vtable);
    defer rm.deinit();

    return try rm.listResources(allocator);
}

/// Opens the interactive VISA REPL against a single resource address.
/// `visa_lib` optionally overrides the VISA shared library path.
pub fn repl(
    allocator: std.mem.Allocator,
    io: std.Io,
    resource_addr: ?[]const u8,
    visa_lib: ?[]const u8,
    reader: *std.Io.Reader,
    out: *std.Io.Writer,
) !void {
    try repl_mod.run(allocator, io, resource_addr, visa_lib, reader, out);
}

/// Precompiles a recipe and writes the preview `operor run --preview` prints,
/// without opening VISA sessions. Problems are reported to `sink`, followed
/// by `error.Diagnosed`.
pub fn preview(
    allocator: std.mem.Allocator,
    io: std.Io,
    adapter_dir: []const u8,
    recipe_path: []const u8,
    sink: executor.event.EventSink,
    out: *std.Io.Writer,
) !void {
    var compiled = try Run.precompile(allocator, io, adapter_dir, recipe_path, sink);
    defer compiled.deinit();
    try recipe.writePreview(&compiled, out);
}

test "preview output" {
    const gpa = std.testing.allocator;
    const testing = @import("testing.zig");

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu0.yaml",
        \\metadata: {}
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float},(@{channels:list})"
        \\    args:
        \\      channels:
        \\        separator: ","
    );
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

    try preview(gpa, std.testing.io, adapter_dir, recipe_path, .discard, &out.writer);
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "Instruments: 1"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "Tasks: 1"));
    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "call=set_voltage"));
}

test {
    std.testing.refAllDecls(@This());
}
