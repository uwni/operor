//! The files the page works with (docs/daemon/web-ui.md, 8.3.4): a browser
//! can neither see a file's path nor write a file back, and `run.start`
//! takes the recipe's path, so the gateway lists directories and reads and
//! writes recipes and panel files for the page. Only those two kinds of
//! files can be read or written, so that a leaked token does not expose the
//! user's other files.
const std = @import("std");
const doc_parse = @import("../../doc_parse.zig");

/// The largest file the page reads or writes.
pub const max_file_len = 1024 * 1024;

/// What ends the name of a panel file, which keeps the layout of the panels
/// of an adapter: `psu.panel.json` for `psu.yaml`. `/api/info` gives it to
/// the page, which names the files with it.
pub const panel_suffix = ".panel.json";

/// What a file is to the page.
pub const Kind = enum {
    /// A recipe in YAML, by the test `operor run` uses
    /// (`doc_parse.detectFormat`). The editor writes YAML, so recipes in
    /// TOML, which `operor run` also reads, stay out of the page.
    recipe,
    /// A panel file.
    panel,
    /// Any other file, which the page can neither read nor write.
    other,
};

/// What the file named `name` is to the page. The listing, reading and
/// writing all go by it.
pub fn kind(name: []const u8) Kind {
    if (doc_parse.detectFormat(name) == .yaml) return .recipe;
    if (std.mem.endsWith(u8, name, panel_suffix)) return .panel;
    return .other;
}

/// Why a file of kind `other` cannot be read or written.
pub const not_editable_text = "only recipes in YAML and " ++ panel_suffix ++ " files can be read and written";

/// The subdirectories and the recipes and panel files of `dir_path`, an
/// absolute path, as JSON: `{"dir": "/a/b", "parent": "/a", "entries":
/// [{"name": "c", "directory": true, "kind": null}, {"name": "d.yaml",
/// "directory": false, "kind": "recipe"}, ...]}`, directories first, each
/// sorted by name. Hidden entries are left out; `parent` is null at the
/// root.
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
        const entry_kind = if (entry.kind == .sym_link)
            (dir.statFile(io, entry.name, .{}) catch continue).kind
        else
            entry.kind;
        const file_kind: ?Kind = switch (entry_kind) {
            .directory => null,
            .file => switch (kind(entry.name)) {
                .other => continue,
                else => |known| known,
            },
            else => continue,
        };
        try entries.append(arena, .{ .name = try arena.dupe(u8, entry.name), .directory = file_kind == null, .kind = file_kind });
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
    /// Null for directories.
    kind: ?Kind,

    fn lessThan(_: void, lhs: Entry, rhs: Entry) bool {
        if (lhs.directory != rhs.directory) return lhs.directory;
        return std.mem.lessThan(u8, lhs.name, rhs.name);
    }
};

/// Reads the recipe or panel file at `path`, an absolute path, of at most
/// `max_file_len` bytes. The caller owns the result.
pub fn read(gpa: std.mem.Allocator, io: std.Io, path: []const u8) ![]u8 {
    if (kind(std.fs.path.basename(path)) == .other) return error.NotEditable;
    return std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(max_file_len + 1));
}

/// Replaces the recipe or panel file at `path`, an absolute path, with
/// `data`, or creates it: `data` goes to a temporary file that then takes
/// the file's place, so that readers never see half of it. A replaced file
/// keeps its permissions.
pub fn write(io: std.Io, path: []const u8, data: []const u8) !void {
    if (kind(std.fs.path.basename(path)) == .other) return error.NotEditable;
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

test "recipes are YAML files as operor run reads them, and panel files end with their suffix" {
    try std.testing.expectEqual(Kind.recipe, kind("sweep.yaml"));
    try std.testing.expectEqual(Kind.recipe, kind("sweep.YAML"));
    try std.testing.expectEqual(Kind.panel, kind("psu" ++ panel_suffix));
    try std.testing.expectEqual(Kind.other, kind("id_ed25519"));
    // operor runs TOML recipes, but the editor writes YAML.
    try std.testing.expectEqual(doc_parse.DocFormat.toml, doc_parse.detectFormat("sweep.toml"));
    try std.testing.expectEqual(Kind.other, kind("sweep.toml"));
    try std.testing.expectEqual(Kind.other, kind("data.json"));
}
