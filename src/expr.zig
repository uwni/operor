//! Lightweight expression evaluator for compute steps and `if` guards.
//!
//! Supports:
//!   - Arithmetic: `+`, `-`, `*`, `/`
//!   - Comparison: `>`, `<`, `>=`, `<=`, `==`, `!=`
//!   - Logical:    `&&`, `||`, `!`
//!   - Parentheses for grouping
//!   - Number literals: integer (`42`) and float (`3.14`, `1e3`)
//!   - String literals: `"hello"`
//!   - Variable references: `${name}`
//!
//! Type rules:
//!   - Integer literals produce `int`; literals with `.` or exponent produce `float`.
//!   - `int` is implicitly promoted to `float` when the other operand is `float`.
//!   - `float` can **never** be demoted to `int`; float subscripts are rejected.
//!   - Division (`/`) always produces `float`.
//!   - Comparison and logical operators always produce `bool`.
//!   - `len()` returns `int`; `min()`/`max()` follow promotion rules.
const std = @import("std");

const types = @import("expr/types.zig");
const ast_mod = @import("expr/ast.zig");
const bytecode = @import("expr/bytecode.zig");
const parse_ast_mod = @import("expr/parse_ast.zig");

pub const Value = types.Value;
pub const EvalError = types.EvalError;
pub const CompileError = types.CompileError;
pub const Span = types.Span;
pub const BuiltinVar = types.BuiltinVar;
pub const VariableBinding = types.VariableBinding;
pub const VariableRef = types.VariableRef;
pub const ResolvedValue = types.ResolvedValue;
pub const NullResolver = types.NullResolver;
pub const resolveBuiltin = types.resolveBuiltin;
pub const promoteArith = types.promoteArith;
pub const divValues = types.divValues;
pub const cmpValues = types.cmpValues;
pub const promoteMinMax = types.promoteMinMax;
pub const appendResolvedValueText = types.appendResolvedValueText;

pub const Ast = ast_mod.Ast;
pub const Op = bytecode.Op;
pub const Expression = bytecode.Expression;

pub const parseAst = parse_ast_mod.parseAst;

// ── Tests ───────────────────────────────────────────────────────────────

const test_helpers = @import("expr/test_helpers.zig");
const lowerTestExpr = test_helpers.lowerTestExpr;
const lowerBoundTestExpr = test_helpers.lowerBoundTestExpr;
const testEval = test_helpers.testEval;
const TestContext = test_helpers.TestContext;
const testBoundEval = test_helpers.testBoundEval;
const expectInt = test_helpers.expectInt;
const expectFloat = test_helpers.expectFloat;
const expectString = test_helpers.expectString;
const expectBool = test_helpers.expectBool;

test {
    _ = @import("expr/list_test.zig");
}

test "expr arithmetic" {
    const r = NullResolver{};

    try expectInt(7, try testEval(std.testing.allocator, "3 + 4", r));
    try expectInt(6, try testEval(std.testing.allocator, "2 * 3", r));
    try expectFloat(2.5, try testEval(std.testing.allocator, "5 / 2", r));
    try expectFloat(0.0, try testEval(std.testing.allocator, "0 + 0.0", r));
    try expectInt(0, try testEval(std.testing.allocator, "0 + 0", r));

    try expectInt(14, try testEval(std.testing.allocator, "2 + 3 * 4", r));
    try expectInt(20, try testEval(std.testing.allocator, "(2 + 3) * 4", r));
}

test "expr comparison" {
    const r = NullResolver{};

    try expectBool(true, try testEval(std.testing.allocator, "5 > 3", r));
    try expectBool(false, try testEval(std.testing.allocator, "2 > 3", r));
    try expectBool(true, try testEval(std.testing.allocator, "3 >= 3", r));
    try expectBool(true, try testEval(std.testing.allocator, "3 == 3", r));
    try expectBool(true, try testEval(std.testing.allocator, "3 != 4", r));
}

test "expr logical" {
    const r = NullResolver{};

    try expectBool(true, try testEval(std.testing.allocator, "1 && 1", r));
    try expectBool(false, try testEval(std.testing.allocator, "1 && 0", r));
    try expectBool(true, try testEval(std.testing.allocator, "0 || 1", r));
    try expectBool(true, try testEval(std.testing.allocator, "!0", r));
    try expectBool(false, try testEval(std.testing.allocator, "!1", r));
}

test "expr variables" {
    var vars: std.StringHashMap([]const u8) = .init(std.testing.allocator);
    defer vars.deinit();
    try vars.put("voltage", "4.5");
    try vars.put("current", "2.0");

    try expectFloat(9.0, try testBoundEval("${voltage} * ${current}", &vars));
    try expectBool(true, try testBoundEval("${voltage} > 3", &vars));
}

test "expr built-in variables" {
    const BuiltinResolver = struct {
        pub fn resolve(_: @This(), binding: VariableBinding) ?ResolvedValue {
            return switch (binding) {
                .builtin => |b| switch (b) {
                    .iter => .{ .int = 42 },
                    .task_idx => null,
                    .elapsed_ms => null,
                },
                .slot => null,
            };
        }
    };
    const resolver_v: BuiltinResolver = .{};

    var empty_slots: std.StringArrayHashMapUnmanaged(void) = .empty;
    defer empty_slots.deinit(std.testing.allocator);

    var e1 = try lowerBoundTestExpr(std.testing.allocator, "$ITER", &empty_slots);
    defer e1.deinit(std.testing.allocator);
    try expectInt(42, (try e1.eval(resolver_v, std.testing.allocator)).value);

    var e2 = try lowerBoundTestExpr(std.testing.allocator, "$ITER + 1", &empty_slots);
    defer e2.deinit(std.testing.allocator);
    try expectInt(43, (try e2.eval(resolver_v, std.testing.allocator)).value);
}

test "expr functions" {
    const r = NullResolver{};

    try expectInt(3, try testEval(std.testing.allocator, "min(3, 5)", r));
    try expectInt(5, try testEval(std.testing.allocator, "max(3, 5)", r));
    try expectInt(7, try testEval(std.testing.allocator, "max(min(10, 2), 7)", r));
}

test "expr complex power check" {
    var vars: std.StringHashMap([]const u8) = .init(std.testing.allocator);
    defer vars.deinit();
    try vars.put("voltage", "12.0");
    try vars.put("current", "9.0");

    try expectBool(true, try testBoundEval("${voltage} * ${current} > 100", &vars));
}

test "expr division by zero" {
    try std.testing.expectError(error.DivisionByZero, testEval(std.testing.allocator, "1 / 0", NullResolver{}));
}

test "expr missing variable" {
    var vars: std.StringHashMap([]const u8) = .init(std.testing.allocator);
    defer vars.deinit();

    try std.testing.expectError(error.VariableNotFound, testBoundEval("${missing}", &vars));
}

test "expr unmatched paren" {
    try std.testing.expectError(error.AnalysisFail, testEval(std.testing.allocator, "(1 + 2", NullResolver{}));
}

test "expr negative literal" {
    const r = NullResolver{};

    try expectInt(-3, try testEval(std.testing.allocator, "-3", r));
    try expectInt(-1, try testEval(std.testing.allocator, "2 + -3", r));
}

test "expr unary negation of variable" {
    var vars: std.StringHashMap([]const u8) = .init(std.testing.allocator);
    defer vars.deinit();
    try vars.put("x", "5");

    try expectInt(-5, try testBoundEval("-${x}", &vars));
}

test "expr parse reuse" {
    var vars: std.StringHashMap([]const u8) = .init(std.testing.allocator);
    defer vars.deinit();

    var tc = TestContext{ .vars = &vars };
    defer tc.deinit();
    var slots: std.StringArrayHashMapUnmanaged(void) = .empty;
    defer slots.deinit(std.testing.allocator);
    _ = tc.addVar("x");
    try slots.put(std.testing.allocator, "x", {});

    var expr_obj = try lowerBoundTestExpr(std.testing.allocator, "${x} * 2 + 1", &slots);
    defer expr_obj.deinit(std.testing.allocator);

    try vars.put("x", "3");
    try expectInt(7, (try expr_obj.eval(&tc, std.testing.allocator)).value);

    try vars.put("x", "10");
    try expectInt(21, (try expr_obj.eval(&tc, std.testing.allocator)).value);
}

test "every built-in variable resolves by its name, and nothing else does" {
    for (BuiltinVar.vars) |builtin| {
        const binding = resolveBuiltin(builtin.name()) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(VariableBinding{ .builtin = builtin }, binding);
    }
    try std.testing.expectEqual(VariableBinding{ .builtin = .elapsed_ms }, resolveBuiltin("$ELAPSED_MS").?);
    try std.testing.expectEqual(@as(?VariableBinding, null), resolveBuiltin("$iter"));
    try std.testing.expectEqual(@as(?VariableBinding, null), resolveBuiltin("ITER"));
}

test "expr stack overflow records diagnostic" {
    var buf: [1024]u8 = undefined;
    var pos: usize = 0;
    for (0..Expression.max_stack + 1) |_| {
        @memcpy(buf[pos..][0..3], "1+(");
        pos += 3;
    }
    buf[pos] = '1';
    pos += 1;
    for (0..Expression.max_stack + 1) |_| {
        buf[pos] = ')';
        pos += 1;
    }
    const src = buf[0..pos];
    try std.testing.expectError(error.AnalysisFail, lowerTestExpr(std.testing.allocator, src));
}

test "expr string literal" {
    const r = NullResolver{};

    var hello = try lowerTestExpr(std.testing.allocator, "\"hello\"");
    defer hello.deinit(std.testing.allocator);
    var hello_result = try hello.eval(r, std.testing.allocator);
    defer hello_result.deinit();
    try expectString("hello", hello_result.value);

    var empty = try lowerTestExpr(std.testing.allocator, "\"\"");
    defer empty.deinit(std.testing.allocator);
    var empty_result = try empty.eval(r, std.testing.allocator);
    defer empty_result.deinit();
    try expectString("", empty_result.value);
}

test "expr string comparison" {
    const r = NullResolver{};

    try expectBool(true, try testEval(std.testing.allocator, "\"abc\" == \"abc\"", r));
    try expectBool(false, try testEval(std.testing.allocator, "\"abc\" == \"def\"", r));
    try expectBool(true, try testEval(std.testing.allocator, "\"abc\" != \"def\"", r));
    try expectBool(true, try testEval(std.testing.allocator, "\"abc\" < \"def\"", r));
    try expectBool(false, try testEval(std.testing.allocator, "\"def\" < \"abc\"", r));
    try expectBool(true, try testEval(std.testing.allocator, "\"z\" >= \"a\"", r));
}

test "expr string variable comparison" {
    var vars: std.StringHashMap([]const u8) = .init(std.testing.allocator);
    defer vars.deinit();
    try vars.put("status", "ready");

    try expectBool(true, try testBoundEval("${status} == \"ready\"", &vars));
    try expectBool(false, try testBoundEval("${status} == \"stopped\"", &vars));
    try expectBool(true, try testBoundEval("${status} != \"stopped\"", &vars));
}

test "expr string truthiness" {
    const r = NullResolver{};

    try expectBool(true, try testEval(std.testing.allocator, "\"hello\" && 1", r));
    try expectBool(false, try testEval(std.testing.allocator, "\"\" && 1", r));
    try expectBool(false, try testEval(std.testing.allocator, "!\"hello\"", r));
    try expectBool(true, try testEval(std.testing.allocator, "!\"\"", r));
}

test "expr string arithmetic is error" {
    const r = NullResolver{};

    try std.testing.expectError(error.InvalidExpression, testEval(std.testing.allocator, "\"a\" + 1", r));
    try std.testing.expectError(error.InvalidExpression, testEval(std.testing.allocator, "\"a\" * 2", r));
    try std.testing.expectError(error.InvalidExpression, testEval(std.testing.allocator, "\"a\" / 1", r));
    try std.testing.expectError(error.InvalidExpression, testEval(std.testing.allocator, "-\"a\"", r));
}

test "expr mixed string-number comparison is error" {
    const r = NullResolver{};

    try std.testing.expectError(error.InvalidExpression, testEval(std.testing.allocator, "\"a\" > 1", r));
    try std.testing.expectError(error.InvalidExpression, testEval(std.testing.allocator, "1 == \"a\"", r));
}

// ── Pratt precedence and associativity ─────────────────────────────────────

test "expr precedence: * before +" {
    const r = NullResolver{};
    // 2 + 3 * 4 = 2 + 12 = 14,  not (2+3)*4 = 20
    try expectInt(14, try testEval(std.testing.allocator, "2 + 3 * 4", r));
    // 10 - 2 * 3 = 10 - 6 = 4
    try expectInt(4, try testEval(std.testing.allocator, "10 - 2 * 3", r));
}

test "expr precedence: comparison before logical" {
    const r = NullResolver{};
    // 1 < 2 && 3 < 4  →  true && true  →  true
    try expectBool(true, try testEval(std.testing.allocator, "1 < 2 && 3 < 4", r));
    // 1 > 2 || 3 < 4  →  false || true  →  true
    try expectBool(true, try testEval(std.testing.allocator, "1 > 2 || 3 < 4", r));
    // 1 > 2 || 3 > 4  →  false || false  →  false
    try expectBool(false, try testEval(std.testing.allocator, "1 > 2 || 3 > 4", r));
}

test "expr precedence: && before ||" {
    const r = NullResolver{};
    // 0 || 1 && 0  →  0 || (1 && 0)  →  0 || 0  →  false
    try expectBool(false, try testEval(std.testing.allocator, "0 || 1 && 0", r));
    // 1 || 0 && 0  →  1 || (0 && 0)  →  1 || 0  →  true
    try expectBool(true, try testEval(std.testing.allocator, "1 || 0 && 0", r));
}

test "expr left-associativity of -" {
    const r = NullResolver{};
    // 10 - 3 - 2 = (10-3) - 2 = 5,  not 10 - (3-2) = 9
    try expectInt(5, try testEval(std.testing.allocator, "10 - 3 - 2", r));
}

test "expr left-associativity of /" {
    const r = NullResolver{};
    // 24 / 4 / 2 = (24/4) / 2 = 3.0,  not 24 / (4/2) = 12.0
    try expectFloat(3.0, try testEval(std.testing.allocator, "24 / 4 / 2", r));
}

test "expr unary prefix binds tighter than infix" {
    const r = NullResolver{};
    // -3 * 2 = (-3) * 2 = -6,  not -(3*2) = -6 (same value; check sign matters)
    try expectInt(-6, try testEval(std.testing.allocator, "-3 * 2", r));
    // -2 + 5 = (-2) + 5 = 3
    try expectInt(3, try testEval(std.testing.allocator, "-2 + 5", r));
    // !0 && 1  →  (!0) && 1  →  true && 1  →  true
    try expectBool(true, try testEval(std.testing.allocator, "!0 && 1", r));
}

test "expr double negation" {
    const r = NullResolver{};
    // !!1  →  !(!1)  →  !(false)  →  true
    try expectBool(true, try testEval(std.testing.allocator, "!!1", r));
    // !!0  →  false
    try expectBool(false, try testEval(std.testing.allocator, "!!0", r));
}

test "expr float notation" {
    const r = NullResolver{};
    try expectFloat(0.5, try testEval(std.testing.allocator, ".5", r));
    try expectFloat(1.0, try testEval(std.testing.allocator, ".5 + .5", r));
    try expectFloat(1000.0, try testEval(std.testing.allocator, "1e3", r));
    try expectFloat(0.01, try testEval(std.testing.allocator, "1e-2", r));
}
