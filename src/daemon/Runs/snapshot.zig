//! The files kept with a run in its directory: the recipe and the adapters
//! as they were compiled for the run, so that what it did can still be seen
//! after they change. `run.get` lists them and `run.file` reads them.
const std = @import("std");
const protocol = @import("protocol");
const recipe = @import("../../recipe/root.zig");

/// Writes the recipe at `recipe_path` as `recipe/<its file name>` and each
/// adapter as `adapters/<its file name>` into `run_dir`, the text `compiled`
/// was compiled from, and returns their names, allocated in `arena`. Of
/// adapters with the same file name, the first is kept.
pub fn write(
    arena: std.mem.Allocator,
    io: std.Io,
    run_dir: std.Io.Dir,
    recipe_path: []const u8,
    compiled: *const recipe.PrecompiledRecipe,
) ![]const []const u8 {
    var names: std.ArrayList([]const u8) = .empty;
    try keep(arena, io, run_dir, &names, "recipe", recipe_path, compiled.source);
    for (compiled.adapter_sources.keys(), compiled.adapter_sources.values()) |adapter, source| {
        try keep(arena, io, run_dir, &names, "adapters", adapter, source);
    }
    return names.items;
}

/// Writes `source` as `<folder>/<file name of path>`, unless a file of that
/// name is kept already.
fn keep(
    arena: std.mem.Allocator,
    io: std.Io,
    run_dir: std.Io.Dir,
    names: *std.ArrayList([]const u8),
    folder: []const u8,
    path: []const u8,
    source: []const u8,
) !void {
    const name = try std.mem.concat(arena, u8, &.{ folder, "/", std.Io.Dir.path.basename(path) });
    for (names.items) |kept| {
        if (std.mem.eql(u8, kept, name)) return;
    }
    try run_dir.createDirPath(io, folder);
    try run_dir.writeFile(io, .{ .sub_path = name, .data = source });
    try names.append(arena, name);
}

/// Reads `name` from `run_dir` into `arena` when `files`, the names `write`
/// returned, lists it; any other name is `error.FileNotFound`.
pub fn read(arena: std.mem.Allocator, io: std.Io, run_dir: std.Io.Dir, files: []const []const u8, name: []const u8) ![]u8 {
    for (files) |kept| {
        if (std.mem.eql(u8, kept, name)) break;
    } else return error.FileNotFound;
    // A larger file could not be sent.
    return run_dir.readFileAlloc(io, name, arena, .limited(protocol.rpc.max_message_len));
}
