//! Tests of list variables in expressions: len(), indexing and join().
const std = @import("std");
const expr = @import("../expr.zig");
const test_helpers = @import("test_helpers.zig");

const VariableBinding = expr.VariableBinding;
const ResolvedValue = expr.ResolvedValue;
const lowerBoundTestExpr = test_helpers.lowerBoundTestExpr;
const expectInt = test_helpers.expectInt;
const expectFloat = test_helpers.expectFloat;
const expectString = test_helpers.expectString;
const expectBool = test_helpers.expectBool;

const ListTestContext = struct {
    slot_values: [32]SlotValue = undefined,
    slot_names: [32][]const u8 = undefined,
    count: usize = 0,

    const SlotValue = union(enum) {
        scalar: []const u8,
        list: []const f64,
    };

    fn addScalar(self: *ListTestContext, name: []const u8, value: []const u8) void {
        self.slot_names[self.count] = name;
        self.slot_values[self.count] = .{ .scalar = value };
        self.count += 1;
    }

    fn addList(self: *ListTestContext, name: []const u8, items: []const f64) void {
        self.slot_names[self.count] = name;
        self.slot_values[self.count] = .{ .list = items };
        self.count += 1;
    }

    pub fn resolve(self: *const ListTestContext, binding: VariableBinding) ?ResolvedValue {
        return switch (binding) {
            .slot => |slot| {
                if (slot >= self.count) return null;
                return switch (self.slot_values[slot]) {
                    .scalar => |s| {
                        if (std.fmt.parseInt(i64, s, 10)) |i| return .{ .int = i } else |_| {}
                        if (std.fmt.parseFloat(f64, s)) |f| return .{ .float = f } else |_| {}
                        return .{ .string = s };
                    },
                    .list => |items| .{ .list = .{
                        .len = items.len,
                        .ctx = @ptrCast(items.ptr),
                        .at_fn = listAtFn,
                    } },
                };
            },
            .builtin => null,
        };
    }

    fn listAtFn(ctx: *const anyopaque, index: usize) ?ResolvedValue {
        const ptr: [*]const f64 = @ptrCast(@alignCast(ctx));
        return .{ .float = ptr[index] };
    }

    fn slots(self: *const ListTestContext) std.StringArrayHashMapUnmanaged(void) {
        var map: std.StringArrayHashMapUnmanaged(void) = .empty;
        for (self.slot_names[0..self.count]) |name| {
            map.put(std.testing.allocator, name, {}) catch unreachable;
        }
        return map;
    }
};

test "expr len() on list variable" {
    var tc: ListTestContext = .{};
    tc.addList("voltages", &.{ 1.0, 2.0, 3.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "len(${voltages})", &slot_map);
    defer e.deinit(std.testing.allocator);
    try expectInt(3, (try e.eval(&tc, std.testing.allocator)).value);
}

test "expr list indexing" {
    var tc: ListTestContext = .{};
    tc.addList("arr", &.{ 10.0, 20.0, 30.0 });
    tc.addScalar("idx", "1");

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "${arr}[${idx}]", &slot_map);
    defer e.deinit(std.testing.allocator);
    try expectFloat(20.0, (try e.eval(&tc, std.testing.allocator)).value);
}

test "expr list index with literal" {
    var tc: ListTestContext = .{};
    tc.addList("arr", &.{ 10.0, 20.0, 30.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "${arr}[2]", &slot_map);
    defer e.deinit(std.testing.allocator);
    try expectFloat(30.0, (try e.eval(&tc, std.testing.allocator)).value);
}

test "expr list index out of bounds" {
    var tc: ListTestContext = .{};
    tc.addList("arr", &.{ 10.0, 20.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "${arr}[5]", &slot_map);
    defer e.deinit(std.testing.allocator);
    try std.testing.expectError(error.InvalidExpression, e.eval(&tc, std.testing.allocator));
}

test "expr list in arithmetic" {
    var tc: ListTestContext = .{};
    tc.addList("arr", &.{ 10.0, 20.0, 30.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "${arr}[0] + ${arr}[2]", &slot_map);
    defer e.deinit(std.testing.allocator);
    try expectFloat(40.0, (try e.eval(&tc, std.testing.allocator)).value);
}

test "expr bare list variable is error" {
    var tc: ListTestContext = .{};
    tc.addList("arr", &.{1.0});

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "${arr} + 1", &slot_map);
    defer e.deinit(std.testing.allocator);
    try std.testing.expectError(error.InvalidExpression, e.eval(&tc, std.testing.allocator));
}

test "expr len() in arithmetic" {
    var tc: ListTestContext = .{};
    tc.addList("items", &.{ 5.0, 10.0, 15.0, 20.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "len(${items}) - 1", &slot_map);
    defer e.deinit(std.testing.allocator);
    try expectInt(3, (try e.eval(&tc, std.testing.allocator)).value);
}

test "expr join() on list variable" {
    var tc: ListTestContext = .{};
    tc.addList("channels", &.{ 1.0, 2.0, 3.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "join(${channels}, \",\")", &slot_map);
    defer e.deinit(std.testing.allocator);
    var result = try e.eval(&tc, std.testing.allocator);
    defer result.deinit();
    try expectString("1,2,3", result.value);
}

test "expr join() with custom delimiter" {
    var tc: ListTestContext = .{};
    tc.addList("items", &.{ 10.0, 20.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "join(${items}, \" | \")", &slot_map);
    defer e.deinit(std.testing.allocator);
    var result = try e.eval(&tc, std.testing.allocator);
    defer result.deinit();
    try expectString("10 | 20", result.value);
}

test "expr join() on empty list" {
    var tc: ListTestContext = .{};
    tc.addList("empty", &.{});

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "join(${empty}, \",\")", &slot_map);
    defer e.deinit(std.testing.allocator);
    var result = try e.eval(&tc, std.testing.allocator);
    defer result.deinit();
    try expectString("", result.value);
}

test "expr join() on non-list is error" {
    var tc: ListTestContext = .{};
    tc.addScalar("x", "42");

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    var e = try lowerBoundTestExpr(std.testing.allocator, "join(${x}, \",\")", &slot_map);
    defer e.deinit(std.testing.allocator);
    try std.testing.expectError(error.InvalidExpression, e.eval(&tc, std.testing.allocator));
}

test "expr join() tracks more than four temporary strings" {
    var tc: ListTestContext = .{};
    tc.addList("items", &.{ 1.0, 2.0 });

    var slot_map = tc.slots();
    defer slot_map.deinit(std.testing.allocator);

    const source =
        \\join(${items}, ",") && join(${items}, ",") && join(${items}, ",") && join(${items}, ",") && join(${items}, ",")
    ;
    var e = try lowerBoundTestExpr(std.testing.allocator, source, &slot_map);
    defer e.deinit(std.testing.allocator);

    var result = try e.eval(&tc, std.testing.allocator);
    defer result.deinit();
    try expectBool(true, result.value);
}
