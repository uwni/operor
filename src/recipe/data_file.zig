//! The placeholders a recipe's `pipeline.file_path` may contain, so that
//! each run writes a file of its own: a run puts its ID in place of `{run}`
//! and the recipe's file name without its extension in place of `{recipe}`.
//! Precompile rejects any other name in braces.
const std = @import("std");

/// What a run puts in place of the placeholders, one field for each.
pub const Values = struct {
    run: []const u8,
    recipe: []const u8,
};

const Name = std.meta.FieldEnum(Values);

/// A name in braces at `start..end` of a path.
const Placeholder = struct {
    start: usize,
    end: usize,

    fn name(p: Placeholder, path: []const u8) []const u8 {
        return path[p.start + 1 .. p.end - 1];
    }
};

/// The next placeholder in `path` from `from` on: a '{' and the first '}'
/// after it, with no other '{' between them.
fn next(path: []const u8, from: usize) ?Placeholder {
    var start = std.mem.findScalarPos(u8, path, from, '{') orelse return null;
    while (true) {
        const brace = std.mem.findAnyPos(u8, path, start + 1, "{}") orelse return null;
        if (path[brace] == '}') return .{ .start = start, .end = brace + 1 };
        start = brace;
    }
}

/// The first placeholder in `path` other than `{run}` and `{recipe}`, with
/// its braces, or null when there is none.
pub fn unknownPlaceholder(path: []const u8) ?[]const u8 {
    var pos: usize = 0;
    while (next(path, pos)) |p| {
        if (std.meta.stringToEnum(Name, p.name(path)) == null) return path[p.start..p.end];
        pos = p.end;
    }
    return null;
}

/// Returns `path` with `values` in place of its placeholders. Unknown ones,
/// which precompile rejects, are left as they are.
pub fn expand(allocator: std.mem.Allocator, path: []const u8, values: Values) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    var pos: usize = 0;
    while (next(path, pos)) |p| {
        try out.appendSlice(allocator, path[pos..p.start]);
        try out.appendSlice(allocator, if (std.meta.stringToEnum(Name, p.name(path))) |name| switch (name) {
            inline else => |field| @field(values, @tagName(field)),
        } else path[p.start..p.end]);
        pos = p.end;
    }
    try out.appendSlice(allocator, path[pos..]);
    return out.toOwnedSlice(allocator);
}

/// Expands placeholders in `configured` using `run_id` and `recipe_path`'s
/// stem, and resolves relative paths against `recipe_path`'s directory.
pub fn resolvePath(allocator: std.mem.Allocator, run_id: []const u8, recipe_path: []const u8, configured: []const u8) ![]u8 {
    const expanded = try expand(allocator, configured, .{
        .run = run_id,
        .recipe = std.Io.Dir.path.stem(recipe_path),
    });
    defer allocator.free(expanded);
    if (std.Io.Dir.path.isAbsolute(expanded)) return allocator.dupe(u8, expanded);
    const recipe_dir = std.Io.Dir.path.dirname(recipe_path) orelse ".";
    return std.Io.Dir.path.join(allocator, &.{ recipe_dir, expanded });
}

test "a run's ID and the recipe's name replace their placeholders" {
    const gpa = std.testing.allocator;
    const path = try expand(gpa, "data/{recipe}/{run}-{recipe}.csv", .{ .run = "20261125-093000-3", .recipe = "sweep" });
    defer gpa.free(path);
    try std.testing.expectEqualStrings("data/sweep/20261125-093000-3-sweep.csv", path);

    const plain = try expand(gpa, "samples.csv", .{ .run = "1", .recipe = "r" });
    defer gpa.free(plain);
    try std.testing.expectEqualStrings("samples.csv", plain);
}

test "other names in braces are unknown placeholders" {
    try std.testing.expect(unknownPlaceholder("data/{recipe}-{run}.csv") == null);
    try std.testing.expectEqualStrings("{date}", unknownPlaceholder("{run}-{date}-{time}.csv").?);
    try std.testing.expectEqualStrings("{}", unknownPlaceholder("a{}.csv").?);
    try std.testing.expectEqualStrings("{b}", unknownPlaceholder("a{{b}.csv").?);
    // A brace that no other one closes is text.
    try std.testing.expect(unknownPlaceholder("a{b.csv") == null);
    try std.testing.expect(unknownPlaceholder("a}b.csv") == null);
}
