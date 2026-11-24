//! The files the page works with (docs/daemon/web-ui.md, 8.3.4): a browser
//! can neither see a file's path nor write a file back, and `run.start`
//! takes the recipe's path, so the gateway lists directories and reads and
//! writes recipes and panel files for the page. Only those two kinds of
//! files can be read or written, so that a leaked token does not expose the
//! user's other files.
const std = @import("std");

/// The largest file the page reads or writes.
pub const max_file_len = 1024 * 1024;

/// Whether the page may read and write the file at `path`: a recipe, which
/// operor reads as YAML, or a panel file.
pub fn isEditable(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".yaml") or std.mem.endsWith(u8, path, ".panel.json");
}

/// The subdirectories and editable files of `dir_path`, an absolute path, as
/// JSON: `{"dir": "/a/b", "parent": "/a", "entries": [{"name": "c",
/// "directory": true}, ...]}`, directories first, each sorted by name.
/// Hidden entries are left out; `parent` is null at the root.
pub fn listJson(gpa: std.mem.Allocator, io: std.Io, dir_path: []const u8) ![]u8 {
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const resolved = try std.fs.path.resolve(arena, &.{dir_path});
    var dir = try std.Io.Dir.openDirAbsolute(io, resolved, .{ .iterate = true });
    defer dir.close(io);

    var entries: std.ArrayList(Entry) = .empty;
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (std.mem.startsWith(u8, entry.name, ".")) continue;
        const kind = if (entry.kind == .sym_link)
            (dir.statFile(io, entry.name, .{}) catch continue).kind
        else
            entry.kind;
        const directory = kind == .directory;
        if (!directory and (kind != .file or !isEditable(entry.name))) continue;
        try entries.append(arena, .{ .name = try arena.dupe(u8, entry.name), .directory = directory });
    }
    std.mem.sort(Entry, entries.items, {}, Entry.lessThan);

    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    var json: std.json.Stringify = .{ .writer = &out.writer };
    try json.write(.{ .dir = resolved, .parent = std.fs.path.dirname(resolved), .entries = entries.items });
    return out.toOwnedSlice();
}

const Entry = struct {
    name: []const u8,
    directory: bool,

    fn lessThan(_: void, lhs: Entry, rhs: Entry) bool {
        if (lhs.directory != rhs.directory) return lhs.directory;
        return std.mem.lessThan(u8, lhs.name, rhs.name);
    }
};

/// Reads the editable file at `path`, an absolute path, of at most
/// `max_file_len` bytes. The caller owns the result.
pub fn read(gpa: std.mem.Allocator, io: std.Io, path: []const u8) ![]u8 {
    if (!isEditable(path)) return error.NotEditable;
    return std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(max_file_len + 1));
}

/// Replaces the editable file at `path`, an absolute path, with `data`, or
/// creates it: `data` goes to a temporary file that then takes the file's
/// place, so that readers never see half of it. A replaced file keeps its
/// permissions.
pub fn write(io: std.Io, path: []const u8, data: []const u8) !void {
    if (!isEditable(path)) return error.NotEditable;
    const dir_path = std.fs.path.dirname(path) orelse return error.IsDir;
    const name = std.fs.path.basename(path);
    var dir = try std.Io.Dir.openDirAbsolute(io, dir_path, .{});
    defer dir.close(io);

    const permissions: std.Io.File.Permissions = if (dir.statFile(io, name, .{})) |stat| stat.permissions else |_| .default_file;
    var atomic = try dir.createFileAtomic(io, name, .{ .permissions = permissions, .replace = true });
    defer atomic.deinit(io);
    var writer = atomic.file.writer(io, &.{});
    writer.interface.writeAll(data) catch return writer.err.?;
    try atomic.replace(io);
}

test "only recipes and panel files are editable" {
    try std.testing.expect(isEditable("/r/sweep.yaml"));
    try std.testing.expect(isEditable("/a/psu.panel.json"));
    try std.testing.expect(!isEditable("/home/u/.ssh/id_ed25519"));
    try std.testing.expect(!isEditable("/r/sweep.toml"));
    try std.testing.expect(!isEditable("/r/data.json"));
}
