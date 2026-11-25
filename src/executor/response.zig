//! An instrument's response, parsed as the adapter's `read` describes it.
//! Runs store the values in their variables (step.zig); interactive
//! sessions hand them to their client (`InstrumentSession.call`).
const std = @import("std");
const instrument_types = @import("../instrument.zig");
const recipe_mod = @import("../recipe/root.zig");

const Value = @import("Context.zig").Value;
const BoolTextMap = recipe_mod.BoolTextMap;

/// The values of a response. Strings borrow the response.
pub const Parsed = union(enum) {
    /// A `read` of one value.
    scalar: Value,
    /// The items of a list or a spread.
    list: []Value,
    /// The fields of an object, in the order its `read` names them.
    object: []Value,
};

/// Parses `response` as `spec` says, allocating the lists in `allocator`.
/// `bool_map` holds the adapter's texts for true and false, if it has them.
pub fn parse(allocator: std.mem.Allocator, spec: instrument_types.ResponseSpec, response: []const u8, bool_map: ?BoolTextMap) !Parsed {
    return switch (spec) {
        .scalar => |encoding| .{ .scalar = try parseScalar(encoding, response, bool_map) },
        .list => |list| .{ .list = try parseList(allocator, list, response, bool_map) },
        .spread => |spread| .{ .list = try parseSpread(allocator, spread, response, bool_map) },
        .object => |object| .{ .object = try parseObject(allocator, object, response, bool_map) },
    };
}

fn parseScalar(encoding: instrument_types.Encoding, response: []const u8, bool_map: ?BoolTextMap) !Value {
    const trimmed = std.mem.trim(u8, response, &std.ascii.whitespace);
    return switch (encoding) {
        // Raw responses intentionally preserve leading/trailing bytes exactly as received.
        .raw => .{ .string = Value.String.borrow(response) },
        .float => .{ .float = try std.fmt.parseFloat(f64, trimmed) },
        .int => .{ .int = try std.fmt.parseInt(i64, trimmed, 10) },
        .string => .{ .string = Value.String.borrow(unwrapQuotedString(trimmed)) },
        .bool => .{ .bool = try parseBool(trimmed, bool_map) },
    };
}

fn parseList(allocator: std.mem.Allocator, spec: instrument_types.ListResponseSpec, response: []const u8, bool_map: ?BoolTextMap) ![]Value {
    const items = try allocator.alloc(Value, spec.items.len);
    var remaining = std.mem.trim(u8, response, &std.ascii.whitespace);
    for (spec.items, items, 0..) |encoding, *item, idx| {
        const field = if (idx + 1 == spec.items.len) last: {
            // Extra separators after the final expected field indicate a response shape mismatch.
            if (findSeparatorOutsideQuotes(remaining, spec.separator) != null) return error.ResponseFieldCountMismatch;
            break :last remaining;
        } else next: {
            const sep_idx = findSeparatorOutsideQuotes(remaining, spec.separator) orelse return error.ResponseFieldCountMismatch;
            const field = remaining[0..sep_idx];
            remaining = remaining[sep_idx + spec.separator.len ..];
            break :next field;
        };
        item.* = try parseScalar(encoding, std.mem.trim(u8, field, &std.ascii.whitespace), bool_map);
    }
    return items;
}

fn parseSpread(allocator: std.mem.Allocator, spec: instrument_types.SpreadResponseSpec, response: []const u8, bool_map: ?BoolTextMap) ![]Value {
    var remaining = std.mem.trim(u8, response, &std.ascii.whitespace);
    if (remaining.len == 0) return &.{};

    var count: usize = 1;
    var scan = remaining;
    while (findSeparatorOutsideQuotes(scan, spec.separator)) |idx| {
        count += 1;
        scan = scan[idx + spec.separator.len ..];
    }

    const items = try allocator.alloc(Value, count);
    for (items, 0..) |*item, idx| {
        const field = if (idx + 1 < count) next: {
            const sep_idx = findSeparatorOutsideQuotes(remaining, spec.separator).?;
            const field = remaining[0..sep_idx];
            remaining = remaining[sep_idx + spec.separator.len ..];
            break :next field;
        } else remaining;
        item.* = try parseScalar(spec.type, std.mem.trim(u8, field, &std.ascii.whitespace), bool_map);
    }
    return items;
}

fn parseObject(allocator: std.mem.Allocator, spec: instrument_types.ObjectResponseSpec, response: []const u8, bool_map: ?BoolTextMap) ![]Value {
    var count: usize = 0;
    for (spec.segments) |segment| {
        if (segment == .field) count += 1;
    }
    const fields = try allocator.alloc(Value, count);

    var remaining = std.mem.trim(u8, response, &std.ascii.whitespace);
    var field_idx: usize = 0;
    // A field waits for the literal after it, which ends it.
    var pending: ?instrument_types.ObjectField = null;
    for (spec.segments) |segment| switch (segment) {
        .literal => |literal| {
            if (pending) |field| {
                const sep_idx = findSeparatorOutsideQuotes(remaining, literal) orelse return error.ObjectResponseMismatch;
                fields[field_idx] = try parseScalar(field.encoding, std.mem.trim(u8, remaining[0..sep_idx], &std.ascii.whitespace), bool_map);
                field_idx += 1;
                remaining = remaining[sep_idx + literal.len ..];
                pending = null;
            } else {
                // A literal before the first field, or between two literals.
                if (!std.mem.startsWith(u8, remaining, literal)) return error.ObjectResponseMismatch;
                remaining = remaining[literal.len..];
            }
        },
        .field => |field| pending = field,
    };
    // The last field, without a literal after it, takes the rest.
    if (pending) |field| {
        fields[field_idx] = try parseScalar(field.encoding, std.mem.trim(u8, remaining, &std.ascii.whitespace), bool_map);
    }
    return fields;
}

/// Finds a response separator while ignoring separators inside double-quoted fields.
/// Doubled quotes inside quoted strings are treated as escaped quotes.
fn findSeparatorOutsideQuotes(source: []const u8, separator: []const u8) ?usize {
    if (separator.len == 0) return null;

    var in_quotes = false;
    var idx: usize = 0;
    while (idx < source.len) {
        if (source[idx] == '"') {
            if (in_quotes and idx + 1 < source.len and source[idx + 1] == '"') {
                idx += 2;
                continue;
            }
            in_quotes = !in_quotes;
            idx += 1;
            continue;
        }
        if (!in_quotes and std.mem.startsWith(u8, source[idx..], separator)) return idx;
        idx += 1;
    }
    return null;
}

/// Removes one surrounding double-quote pair; escaping is handled only for separator scanning.
fn unwrapQuotedString(value: []const u8) []const u8 {
    if (value.len >= 2 and value[0] == '"' and value[value.len - 1] == '"') {
        return value[1 .. value.len - 1];
    }
    return value;
}

/// Parses adapter-specific boolean text when configured, otherwise accepts legacy `1` truthiness.
fn parseBool(trimmed: []const u8, bool_map: ?BoolTextMap) !bool {
    if (bool_map) |map| {
        if (std.ascii.eqlIgnoreCase(trimmed, map.true_text)) return true;
        if (std.ascii.eqlIgnoreCase(trimmed, map.false_text)) return false;
        return error.InvalidBoolResponse;
    }

    // No mapping configured: preserve legacy behavior.
    return trimmed.len > 0 and trimmed[0] == '1';
}

test "scalar responses" {
    const arena = std.testing.allocator;
    try std.testing.expectApproxEqAbs(@as(f64, 2.5), (try parse(arena, .{ .scalar = .float }, "  2.5 \n", null)).scalar.float, 1e-9);
    try std.testing.expectEqual(@as(i64, 7), (try parse(arena, .{ .scalar = .int }, "7", null)).scalar.int);
    try std.testing.expectEqualStrings("ready", (try parse(arena, .{ .scalar = .string }, "  \"ready\" \n", null)).scalar.string.items());
    try std.testing.expectEqualStrings("  raw \n", (try parse(arena, .{ .scalar = .raw }, "  raw \n", null)).scalar.string.items());
    try std.testing.expectError(error.InvalidCharacter, parse(arena, .{ .scalar = .float }, "abc", null));
}

test "bool responses, with the adapter's texts or without" {
    const arena = std.testing.allocator;
    try std.testing.expect((try parse(arena, .{ .scalar = .bool }, "1", null)).scalar.bool);
    try std.testing.expect(!(try parse(arena, .{ .scalar = .bool }, "ON", null)).scalar.bool);

    const map: BoolTextMap = .{ .true_text = "ENABLE", .false_text = "DISABLE" };
    try std.testing.expect((try parse(arena, .{ .scalar = .bool }, "ENABLE", map)).scalar.bool);
    try std.testing.expect(!(try parse(arena, .{ .scalar = .bool }, "disable", map)).scalar.bool);
    try std.testing.expectError(error.InvalidBoolResponse, parse(arena, .{ .scalar = .bool }, "ON", map));
}

test "list responses keep separators inside quotes and have as many fields as read says" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const floats = (try parse(arena, .{ .list = .{ .separator = ",", .items = &.{ .float, .float } } }, " 1.25, 2.5\n", null)).list;
    try std.testing.expectEqual(@as(usize, 2), floats.len);
    try std.testing.expectApproxEqAbs(@as(f64, 2.5), floats[1].float, 1e-9);

    const error_spec: instrument_types.ResponseSpec = .{ .list = .{ .separator = ",", .items = &.{ .int, .string } } };
    const quoted = (try parse(arena, error_spec, "-221,\"Settings conflict, channel 1\"", null)).list;
    try std.testing.expectEqual(@as(i64, -221), quoted[0].int);
    try std.testing.expectEqualStrings("Settings conflict, channel 1", quoted[1].string.items());

    try std.testing.expectError(error.ResponseFieldCountMismatch, parse(arena, error_spec, "1,a,b", null));
    try std.testing.expectError(error.ResponseFieldCountMismatch, parse(arena, error_spec, "1", null));
}

test "spread responses have any number of items" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const spec: instrument_types.ResponseSpec = .{ .spread = .{ .separator = ",", .type = .int } };

    const items = (try parse(arena, spec, "3, 1,4\n", null)).list;
    try std.testing.expectEqual(@as(usize, 3), items.len);
    try std.testing.expectEqual(@as(i64, 4), items[2].int);
    try std.testing.expectEqual(@as(usize, 0), (try parse(arena, spec, " \n", null)).list.len);
}

test "object responses give their fields in order" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const spec: instrument_types.ResponseSpec = .{ .object = .{ .segments = &.{
        .{ .field = .{ .name = "code", .encoding = .int } },
        .{ .literal = "," },
        .{ .field = .{ .name = "message", .encoding = .string } },
    } } };

    const fields = (try parse(arena, spec, "-113,\"Undefined header, here\"\n", null)).object;
    try std.testing.expectEqual(@as(usize, 2), fields.len);
    try std.testing.expectEqual(@as(i64, -113), fields[0].int);
    try std.testing.expectEqualStrings("Undefined header, here", fields[1].string.items());
    try std.testing.expectError(error.ObjectResponseMismatch, parse(arena, spec, "-113", null));
}
