const std = @import("std");
const diagnostic = @import("../diagnostic.zig");
const types = @import("types.zig");

const Value = types.Value;
const EvalError = types.EvalError;
const CompileError = types.CompileError;
const Span = types.Span;
const VariableBinding = types.VariableBinding;
const ResolvedValue = types.ResolvedValue;
const ResolvedList = types.ResolvedList;

pub const Op = union(enum) {
    push_int: i64,
    push_float: f64,
    push_string: []const u8,
    push_bool: bool,
    /// Push the scalar value of a bound variable.
    load_var: VariableBinding,
    /// Push the length (as int) of a list variable.
    load_list_len: VariableBinding,
    /// Pop an integer index, push the element from a list variable.
    load_list_elem: VariableBinding,
    add,
    sub,
    mul,
    div,
    cmp: types.CmpOp,
    negate,
    not,
    call_min,
    call_max,
    /// Pop delimiter string, resolve list variable, join elements, push result string.
    call_join: VariableBinding,
    /// Skip `offset` following ops when the top of stack is falsy.
    jump_if_false: u16,
    /// Skip `offset` following ops when the top of stack is truthy.
    jump_if_true: u16,
    /// Discard the top of stack.
    pop,
    /// Replace top of stack with a bool.
    to_bool,

    /// Authoritative net stack-depth change for this opcode.
    /// +1 = push one value, -1 = pop one value, 0 = no net change.
    /// Used by `validateStackShape` — keep in sync with `eval`.
    pub fn stackDelta(self: Op) i8 {
        return switch (self) {
            .push_int, .push_float, .push_string, .push_bool, .load_var, .load_list_len => 1,
            // pop index, push element — net 0
            .load_list_elem => 0,
            // pop delimiter, resolve list, push joined string — net 0
            .call_join => 0,
            // pop two operands, push result — net -1
            .add, .sub, .mul, .div, .cmp, .call_min, .call_max => -1,
            // replace the top of the stack — net 0
            .negate, .not, .to_bool => 0,
            // look at the top of the stack and leave it — net 0
            .jump_if_false, .jump_if_true => 0,
            .pop => -1,
        };
    }
};

pub const Expression = struct {
    ops: []Op,

    pub fn deinit(self: *Expression, allocator: std.mem.Allocator) void {
        freeOwnedOps(allocator, self.ops);
        allocator.free(self.ops);
        self.* = undefined;
    }

    pub const max_stack = 64;

    pub const EvalResult = struct {
        value: Value,
        owned: ?[]u8 = null,
        allocator: std.mem.Allocator,

        pub fn deinit(self: *EvalResult) void {
            if (self.owned) |buf| self.allocator.free(buf);
            self.* = undefined;
        }
    };

    pub fn eval(self: *const Expression, resolver: anytype, allocator: std.mem.Allocator) EvalError!EvalResult {
        if (self.ops.len == 1) switch (self.ops[0]) {
            .push_int => |i| return .{ .value = .{ .int = i }, .allocator = undefined },
            .push_float => |f| return .{ .value = .{ .float = f }, .allocator = undefined },
            .push_bool => |b| return .{ .value = .{ .bool = b }, .allocator = undefined },
            .push_string => |s| {
                const owned = try allocator.dupe(u8, s);
                return .{
                    .value = .{ .string = owned },
                    .owned = owned,
                    .allocator = allocator,
                };
            },
            else => {},
        };

        var stack: [max_stack]Value = @splat(.{ .int = 0 });
        var sp: usize = 0;
        var ip: usize = 0;
        var owned_strings: std.ArrayList([]u8) = .empty;
        defer owned_strings.deinit(allocator);
        errdefer for (owned_strings.items) |s| {
            allocator.free(s);
        };

        while (ip < self.ops.len) : (ip += 1) {
            switch (self.ops[ip]) {
                .push_int => |n| {
                    stack[sp] = .{ .int = n };
                    sp += 1;
                },
                .push_float => |n| {
                    stack[sp] = .{ .float = n };
                    sp += 1;
                },
                .push_string => |s| {
                    stack[sp] = .{ .string = s };
                    sp += 1;
                },
                .push_bool => |b| {
                    stack[sp] = .{ .bool = b };
                    sp += 1;
                },
                .load_var => |binding| {
                    const resolved = resolver.resolve(binding) orelse return error.VariableNotFound;
                    stack[sp] = try resolveScalar(resolved);
                    sp += 1;
                },
                .load_list_len => |binding| {
                    const resolved = resolver.resolve(binding) orelse return error.VariableNotFound;
                    stack[sp] = switch (resolved) {
                        .list => |l| .{ .int = @intCast(l.len) },
                        else => return error.InvalidExpression,
                    };
                    sp += 1;
                },
                .load_list_elem => |binding| {
                    sp -= 1;
                    const idx_val = stack[sp];
                    const iv = switch (idx_val) {
                        .int => |v| v,
                        .float, .string, .bool => return error.InvalidExpression,
                    };
                    if (iv < 0) return error.InvalidExpression;
                    const i: usize = @intCast(iv);
                    const resolved = resolver.resolve(binding) orelse return error.VariableNotFound;
                    const list = switch (resolved) {
                        .list => |l| l,
                        else => return error.InvalidExpression,
                    };
                    if (i >= list.len) return error.InvalidExpression;
                    const elem = list.at(i) orelse return error.VariableNotFound;
                    stack[sp] = try resolveScalar(elem);
                    sp += 1;
                },
                .add => {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = try types.promoteArith(a, b, .add);
                },
                .sub => {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = try types.promoteArith(a, b, .sub);
                },
                .mul => {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = try types.promoteArith(a, b, .mul);
                },
                .div => {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = try types.divValues(a, b);
                },
                .cmp => |op| {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = .{ .bool = try types.cmpValues(a, b, op) };
                },
                .negate => {
                    const v = stack[sp - 1];
                    stack[sp - 1] = switch (v) {
                        .int => |i| .{ .int = -i },
                        .float => |f| .{ .float = -f },
                        .string, .bool => return error.InvalidExpression,
                    };
                },
                .not => {
                    const v = stack[sp - 1];
                    stack[sp - 1] = .{ .bool = !v.isTruthy() };
                },
                .call_min => {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = try types.promoteMinMax(a, b, true);
                },
                .call_max => {
                    const b = stack[sp - 1];
                    const a = stack[sp - 2];
                    sp -= 1;
                    stack[sp - 1] = try types.promoteMinMax(a, b, false);
                },
                .jump_if_false => |skip| {
                    const v = stack[sp - 1];
                    if (!v.isTruthy()) ip += skip;
                },
                .jump_if_true => |skip| {
                    const v = stack[sp - 1];
                    if (v.isTruthy()) ip += skip;
                },
                .pop => sp -= 1,
                .to_bool => {
                    const v = stack[sp - 1];
                    stack[sp - 1] = .{ .bool = v.isTruthy() };
                },
                .call_join => |binding| {
                    sp -= 1;
                    const delim = switch (stack[sp]) {
                        .string => |s| s,
                        else => return error.InvalidExpression,
                    };
                    const resolved = resolver.resolve(binding) orelse return error.VariableNotFound;
                    const list = switch (resolved) {
                        .list => |l| l,
                        else => return error.InvalidExpression,
                    };
                    const joined = try joinList(allocator, list, delim);
                    owned_strings.append(allocator, joined) catch |err| {
                        allocator.free(joined);
                        return err;
                    };
                    stack[sp] = .{ .string = joined };
                    sp += 1;
                },
            }
        }

        const result = stack[0];
        var result_owned: ?[]u8 = null;
        for (owned_strings.items) |s| {
            if (result == .string and result.string.ptr == s.ptr) {
                result_owned = s;
            } else {
                allocator.free(s);
            }
        }
        return .{ .value = result, .owned = result_owned, .allocator = allocator };
    }

    pub fn isTruthy(self: *const Expression, resolver: anytype, allocator: std.mem.Allocator) EvalError!bool {
        var result = try self.eval(resolver, allocator);
        defer result.deinit();
        return result.value.isTruthy();
    }
};

pub fn freeOwnedOps(allocator: std.mem.Allocator, ops: []const Op) void {
    for (ops) |op| switch (op) {
        .push_string => |s| allocator.free(s),
        else => {},
    };
}

pub fn validateStackShape(ops: []const Op, span: Span, diagnostics: diagnostic.Reporter) CompileError!void {
    var depth: i64 = 0;
    var max_depth: i64 = 0;
    for (ops) |op| {
        const delta = op.stackDelta();
        if (delta < 0 and depth < -delta) return diagnostics.fail(span, .invalid_stack_shape);
        depth += delta;
        if (depth > max_depth) max_depth = depth;
    }
    if (depth != 1) return diagnostics.fail(span, .invalid_stack_shape);
    if (max_depth > Expression.max_stack) return diagnostics.fail(span, .stack_too_deep);
}

fn resolveScalar(val: ResolvedValue) EvalError!Value {
    return switch (val) {
        .int => |i| .{ .int = i },
        .float => |f| .{ .float = f },
        .bool => |b| .{ .bool = b },
        .string => |s| .{ .string = s },
        .list => error.InvalidExpression,
    };
}

fn joinList(allocator: std.mem.Allocator, list: ResolvedList, delimiter: []const u8) EvalError![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);

    for (0..list.len) |i| {
        if (i > 0) out.appendSlice(allocator, delimiter) catch return error.OutOfMemory;
        const elem = list.at(i) orelse return error.VariableNotFound;
        try types.appendResolvedValueText(&out, allocator, elem);
    }

    return out.toOwnedSlice(allocator) catch error.OutOfMemory;
}
