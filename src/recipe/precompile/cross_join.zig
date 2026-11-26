//! A task's `cross_join`: the variables it sets and the values they take,
//! each combination once (docs/recipes.md, "Cartesian products").
const std = @import("std");
const config = @import("../config.zig");
const diagnostic = @import("../../diagnostic.zig");
const recipe_ir = @import("../compiled.zig");
const slot_map_mod = @import("slot_map.zig");
const rules = @import("rules.zig");

const SlotMap = slot_map_mod.SlotMap;
const DiagnosticContext = slot_map_mod.DiagnosticContext;
const Value = recipe_ir.Value;
const Axis = recipe_ir.CrossJoinTask.Axis;

/// The axes of a cross join, in the recipe's order. Each variable must be
/// declared in `vars` and hold single values, and each of its values must be
/// a constant of the type of its value in `vars`; an integer is a float too.
/// Problems are reported to `diag`, followed by `error.AnalysisFail`.
pub fn precompileCrossJoin(
    arena: std.mem.Allocator,
    cross_join: std.array_hash_map.String([]const config.ArgScalarDoc),
    slot_map: *const SlotMap,
    diag: diagnostic.Reporter,
    context: DiagnosticContext,
) ![]const Axis {
    const axes = try arena.alloc(Axis, cross_join.count());
    var has_error = false;
    for (cross_join.keys(), cross_join.values(), axes) |name, docs, *axis| {
        const slot = slot_map.varSlotIndex(diag, context, name) catch |err| switch (err) {
            error.AnalysisFail => {
                has_error = true;
                continue;
            },
            else => |e| return e,
        };
        var variable_context = context;
        variable_context.variable_name = name;
        const reporter = diag.withContext(variable_context);
        if (docs.len == 0) {
            try reporter.add(.fatal, null, .{ .empty_cross_join = .{ .variable = name } });
            has_error = true;
            continue;
        }
        const declared = slot_map.varInitialValues()[slot];
        const values = try arena.alloc(Value, docs.len);
        for (docs, values) |doc, *value| {
            value.* = constant(arena, doc, declared) catch |err| {
                try reporter.add(.fatal, null, switch (err) {
                    error.OutOfMemory => |e| return e,
                    error.NotConstant => .{ .cross_join_expression = .{ .variable = name } },
                    error.WrongType => .{ .cross_join_value_type = .{ .variable = name } },
                });
                has_error = true;
                break;
            };
        }
        axis.* = .{ .name = try arena.dupe(u8, name), .slot = slot, .values = values };
    }
    if (has_error) return error.AnalysisFail;
    return axes;
}

/// `doc` as a value of the type of `declared`, the variable's value in `vars`.
fn constant(arena: std.mem.Allocator, doc: config.ArgScalarDoc, declared: Value) error{ OutOfMemory, NotConstant, WrongType }!Value {
    if (doc == .string and rules.isArgExpression(doc.string)) return error.NotConstant;
    return switch (declared) {
        .float => switch (doc) {
            .float => |float| .{ .float = float },
            .int => |int| .{ .float = @floatFromInt(int) },
            else => error.WrongType,
        },
        .int => if (doc == .int) .{ .int = doc.int } else error.WrongType,
        .bool => if (doc == .bool) .{ .bool = doc.bool } else error.WrongType,
        .string => if (doc == .string) .{ .string = .borrow(try arena.dupe(u8, doc.string)) } else error.WrongType,
        // A combination sets one value.
        .list => error.WrongType,
    };
}
