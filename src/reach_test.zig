//! Checks that the root files of build.zig's test steps, which build.zig
//! hands over in the `test_roots` module, reach every file under src/ that
//! has tests.
//!
//! Zig runs the tests of a file when it analyzes the file. Code that uses the
//! file has it analyzed too, but only while the code uses it, and not when
//! `-Dtest-filter` leaves out the tests that use the code. Two references
//! reach a file whatever the code does, both in a `test { ... }` block without
//! a name, which `-Dtest-filter` never leaves out:
//!
//! - `_ = @import("x.zig");` in such a block of a reached file reaches x.zig;
//! - `std.testing.refAllDecls(@This());` in such a block reaches the files
//!   that the same file's `pub const X = @import("x.zig");` name, one level
//!   deep.
const std = @import("std");
const Ast = std.zig.Ast;
const test_roots = @import("test_roots");

test "every file under src/ with tests is reached from a test root" {
    const io = std.testing.io;
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // The Zig files under src/, by their paths relative to it, with `/`.
    var files: std.StringArrayHashMapUnmanaged(File) = .empty;
    var src = try std.Io.Dir.cwd().openDir(io, test_roots.src_dir, .{ .iterate = true });
    defer src.close(io);
    var walker = try src.walk(arena);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        if (entry.kind != .file or !std.mem.endsWith(u8, entry.basename, ".zig")) continue;
        const path = try arena.dupe(u8, entry.path);
        std.mem.replaceScalar(u8, path, std.fs.path.sep, '/');
        const source = try entry.dir.readFileAllocOptions(io, entry.basename, arena, .unlimited, .of(u8), 0);
        try files.put(arena, path, try scan(arena, path, source));
    }

    // `reached` grows while the loop goes through it.
    var reached: std.StringArrayHashMapUnmanaged(void) = .empty;
    for (test_roots.paths) |root| try reached.put(arena, root, {});
    var index: usize = 0;
    while (index < reached.count()) : (index += 1) {
        const file = files.get(reached.keys()[index]) orelse continue;
        for (file.reaches) |path| try reached.put(arena, path, {});
    }

    var unreached: std.ArrayList([]const u8) = .empty;
    for (files.keys(), files.values()) |path, file| {
        if (!test_roots.enable_pg and std.mem.startsWith(u8, path, "store/postgres/")) continue;
        if (file.has_tests and !reached.contains(path)) try unreached.append(arena, path);
    }
    if (unreached.items.len != 0) {
        std.mem.sort([]const u8, unreached.items, {}, lessThan);
        std.debug.print("No test root reaches these files under {s}; their tests run only while code happens to use them:\n", .{test_roots.src_dir});
        for (unreached.items) |path| std.debug.print("  {s}\n", .{path});
        std.debug.print("Add `_ = @import(\"...\");` to a `test {{ ... }}` block next to the code that owns each.\n", .{});
        return error.TestsNotReached;
    }
    // This file is reached like the others.
    try std.testing.expect(reached.contains(@src().file));
}

/// A Zig file under src/, as far as reaching tests goes.
const File = struct {
    has_tests: bool,
    /// The files that it reaches when a test root reaches it, relative to src/.
    reaches: []const []const u8,
};

/// Reads `source`, the file at `path` relative to src/.
fn scan(arena: std.mem.Allocator, path: []const u8, source: [:0]const u8) !File {
    const tree = try Ast.parse(arena, source, .{});
    if (tree.errors.len != 0) {
        std.debug.print("cannot parse {s}\n", .{path});
        return error.ParseError;
    }
    var reaches: std.ArrayList([]const u8) = .empty;
    var pub_imports: std.ArrayList([]const u8) = .empty;
    var refs_all_decls = false;
    for (tree.rootDecls()) |decl| {
        if (tree.fullVarDecl(decl)) |var_decl| {
            const init = var_decl.ast.init_node.unwrap() orelse continue;
            if (var_decl.visib_token == null) continue;
            if (try fileImport(arena, &tree, init)) |import| try pub_imports.append(arena, import);
        } else if (tree.nodeTag(decl) == .test_decl) {
            const name, const body = tree.nodeData(decl).opt_token_and_node;
            // `-Dtest-filter` leaves out a named test, and what it imports.
            if (name.unwrap() != null) continue;
            var buffer: [2]Ast.Node.Index = undefined;
            for (tree.blockStatements(&buffer, body).?) |statement| {
                if (try discardedImport(arena, &tree, statement)) |import| try reaches.append(arena, import);
                if (std.mem.eql(u8, tree.getNodeSource(statement), "std.testing.refAllDecls(@This())")) refs_all_decls = true;
            }
        }
    }
    if (refs_all_decls) try reaches.appendSlice(arena, pub_imports.items);
    // Imports are relative to the file's directory.
    const dir = std.fs.path.dirnamePosix(path) orelse ".";
    for (reaches.items) |*reached| reached.* = try std.fs.path.resolveAllocPosix(arena, &.{ dir, reached.* });
    return .{
        .has_tests = std.mem.indexOfScalar(Ast.Node.Tag, tree.nodes.items(.tag), .test_decl) != null,
        .reaches = reaches.items,
    };
}

/// The path that `statement` imports, if it is `_ = @import("x.zig")`.
fn discardedImport(arena: std.mem.Allocator, tree: *const Ast, statement: Ast.Node.Index) !?[]const u8 {
    if (tree.nodeTag(statement) != .assign) return null;
    const target, const value = tree.nodeData(statement).node_and_node;
    if (!std.mem.eql(u8, tree.getNodeSource(target), "_")) return null;
    return fileImport(arena, tree, value);
}

/// The path that `node` imports, if it is `@import` of a Zig file. Modules,
/// such as `@import("std")`, are not files.
fn fileImport(arena: std.mem.Allocator, tree: *const Ast, node: Ast.Node.Index) !?[]const u8 {
    var buffer: [2]Ast.Node.Index = undefined;
    const params = tree.builtinCallParams(&buffer, node) orelse return null;
    if (!std.mem.eql(u8, tree.tokenSlice(tree.nodeMainToken(node)), "@import")) return null;
    if (params.len != 1 or tree.nodeTag(params[0]) != .string_literal) return null;
    const path = try std.zig.string_literal.parseAlloc(arena, tree.tokenSlice(tree.nodeMainToken(params[0])));
    return if (std.mem.endsWith(u8, path, ".zig")) path else null;
}

fn lessThan(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}
