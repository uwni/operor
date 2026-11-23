//! What the expression tests share: compiling a source, with or without
//! binding its variables, evaluating it, and checking the result.
const std = @import("std");
const diagnostic_mod = @import("../diagnostic.zig");
const expr = @import("../expr.zig");

const Value = expr.Value;
const Expression = expr.Expression;
const VariableBinding = expr.VariableBinding;
const ResolvedValue = expr.ResolvedValue;
const Ast = expr.Ast;
const parseAst = expr.parseAst;

/// Compiles `source` without binding its variables.
pub fn lowerTestExpr(allocator: std.mem.Allocator, source: []const u8) !Expression {
    var temp_arena = std.heap.ArenaAllocator.init(allocator);
    defer temp_arena.deinit();

    var common_diagnostics = diagnostic_mod.Diagnostics.init(null, "<expr-test>");
    defer common_diagnostics.deinit();
    const diagnostics = common_diagnostics.reporter().withSource(.expression, source);

    var ast = try parseAst(temp_arena.allocator(), source, diagnostics);
    return try ast.lower(allocator, diagnostics);
}

/// Compiles `source`, binding its variables to the slots in `slots`.
pub fn lowerBoundTestExpr(allocator: std.mem.Allocator, source: []const u8, slots: anytype) !Expression {
    var temp_arena = std.heap.ArenaAllocator.init(allocator);
    defer temp_arena.deinit();

    var common_diagnostics = diagnostic_mod.Diagnostics.init(null, "<expr-test>");
    defer common_diagnostics.deinit();
    const diagnostics = common_diagnostics.reporter().withSource(.expression, source);

    var ast = try parseAst(temp_arena.allocator(), source, diagnostics);
    try ast.bindVariables(slots, diagnostics);
    return try ast.lower(allocator, diagnostics);
}

/// Test helper: parse + eval in one shot (no variable binding).
pub fn testEval(allocator: std.mem.Allocator, source: []const u8, resolver: anytype) !Value {
    var expr_obj = try lowerTestExpr(allocator, source);
    defer expr_obj.deinit(allocator);
    const result = try expr_obj.eval(resolver, allocator);
    std.debug.assert(result.owned == null);
    return result.value;
}

/// Test helper: resolves slots back to string values via a name-indexed HashMap.
pub const TestContext = struct {
    vars: *const std.StringHashMap([]const u8),
    slot_names: [32][]const u8 = undefined,
    count: usize = 0,

    pub fn addVar(self: *TestContext, name: []const u8) usize {
        for (self.slot_names[0..self.count], 0..) |n, i| {
            if (std.mem.eql(u8, n, name)) return i;
        }
        const idx = self.count;
        self.slot_names[self.count] = std.testing.allocator.dupe(u8, name) catch unreachable;
        self.count += 1;
        return idx;
    }

    pub fn deinit(self: *TestContext) void {
        for (self.slot_names[0..self.count]) |name| {
            std.testing.allocator.free(name);
        }
        self.* = undefined;
    }

    pub fn resolve(self: *const TestContext, binding: VariableBinding) ?ResolvedValue {
        return switch (binding) {
            .slot => |slot| {
                if (slot >= self.count) return null;
                const s = self.vars.get(self.slot_names[slot]) orelse return null;
                if (std.fmt.parseInt(i64, s, 10)) |i| return .{ .int = i } else |_| {}
                if (std.fmt.parseFloat(f64, s)) |f| return .{ .float = f } else |_| {}
                return .{ .string = s };
            },
            .builtin => null,
        };
    }
};

/// Evaluates `source` with its variables bound to the values in `vars`.
pub fn testBoundEval(source: []const u8, vars: *const std.StringHashMap([]const u8)) !Value {
    var tc = TestContext{ .vars = vars };
    defer tc.deinit();
    var slots: std.StringArrayHashMapUnmanaged(void) = .empty;
    defer slots.deinit(std.testing.allocator);
    var temp_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer temp_arena.deinit();
    var common_diagnostics = diagnostic_mod.Diagnostics.init(null, "<expr-test>");
    defer common_diagnostics.deinit();
    const diagnostics = common_diagnostics.reporter().withSource(.expression, source);
    const ast = try parseAst(temp_arena.allocator(), source, diagnostics);
    try collectAstNames(ast.root, &tc, &slots);
    var expr_obj = try lowerBoundTestExpr(std.testing.allocator, source, &slots);
    defer expr_obj.deinit(std.testing.allocator);
    var result = try expr_obj.eval(&tc, std.testing.allocator);
    defer result.deinit();
    return result.value;
}

fn collectAstNames(
    node: *const Ast.Node,
    tc: *TestContext,
    slots: *std.StringArrayHashMapUnmanaged(void),
) !void {
    switch (node.data) {
        .load_var => |ref| switch (ref) {
            .name => |name| try addAstName(tc, slots, name),
            .binding => {},
        },
        .load_list_len => |ref| switch (ref) {
            .name => |name| try addAstName(tc, slots, name),
            .binding => {},
        },
        .load_list_elem => |data| {
            switch (data.ref) {
                .name => |name| try addAstName(tc, slots, name),
                .binding => {},
            }
            try collectAstNames(data.index, tc, slots);
        },
        .call_join => |data| {
            switch (data.ref) {
                .name => |name| try addAstName(tc, slots, name),
                .binding => {},
            }
            try collectAstNames(data.delim, tc, slots);
        },
        .unary => |data| try collectAstNames(data.child, tc, slots),
        .binary => |data| {
            try collectAstNames(data.lhs, tc, slots);
            try collectAstNames(data.rhs, tc, slots);
        },
        .logical_and => |data| {
            try collectAstNames(data.lhs, tc, slots);
            try collectAstNames(data.rhs, tc, slots);
        },
        .logical_or => |data| {
            try collectAstNames(data.lhs, tc, slots);
            try collectAstNames(data.rhs, tc, slots);
        },
        else => {},
    }
}

fn addAstName(
    tc: *TestContext,
    slots: *std.StringArrayHashMapUnmanaged(void),
    name: []const u8,
) !void {
    if (slots.getIndex(name) != null) return;
    _ = tc.addVar(name);
    try slots.put(std.testing.allocator, name, {});
}

/// Expects `actual` to be the integer `expected`.
pub fn expectInt(expected: i64, actual: Value) !void {
    switch (actual) {
        .int => |i| try std.testing.expectEqual(expected, i),
        .float, .bool, .string => return error.TestUnexpectedResult,
    }
}

/// Expects `actual` to be a float within 1e-9 of `expected`.
pub fn expectFloat(expected: f64, actual: Value) !void {
    switch (actual) {
        .float => |f| try std.testing.expectApproxEqAbs(expected, f, 1e-9),
        .int, .bool, .string => return error.TestUnexpectedResult,
    }
}

/// Expects `actual` to be the string `expected`.
pub fn expectString(expected: []const u8, actual: Value) !void {
    switch (actual) {
        .string => |s| try std.testing.expectEqualStrings(expected, s),
        .int, .float, .bool => return error.TestUnexpectedResult,
    }
}

/// Expects `actual` to be the boolean `expected`.
pub fn expectBool(expected: bool, actual: Value) !void {
    switch (actual) {
        .bool => |b| try std.testing.expectEqual(expected, b),
        .int, .float, .string => return error.TestUnexpectedResult,
    }
}
