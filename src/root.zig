const std = @import("std");
pub const tty = @import("tty.zig");

/// Recipe execution engine.
pub const executor = @import("executor/root.zig");
/// Abstract optional run-storage boundary (`RunStore`).
pub const SQLiteStore = @import("store/sqlite/Store.zig");
pub const RunStore = @import("store/RunStore.zig");
/// Recipe parsing and precompilation APIs.
pub const recipe = @import("recipe/root.zig");
/// Ctrl-C handling for the executables.
pub const interrupt = @import("interrupt.zig");
/// How the executables set up their allocator and Io.
pub const process_init = @import("process_init.zig");
/// operord's server, which runs recipes for its clients.
pub const daemon = @import("daemon/root.zig");
/// The interactive prompt of `operor repl`.
pub const repl = @import("repl.zig");
/// The gateway of `operor web`, between the browser and operord.
pub const web = @import("web/root.zig");

/// A single recipe execution; see `executor.Run`.
pub const Run = executor.Run;
/// Process-wide resources shared by runs.
pub const Env = executor.Env;
/// Renders run events as CLI text.
pub const TextRenderer = executor.TextRenderer;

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
    var compiled = try Run.precompile(allocator, io, adapter_dir, recipe_path, null, sink);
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
    _ = @import("adapter/Adapter.zig");
    _ = @import("diagnostic.zig");
    _ = @import("doc_parse.zig");
    _ = @import("expr.zig");
    _ = @import("instrument.zig");
    _ = @import("visa/root.zig");
}
