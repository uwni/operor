//! Comptime reflection that writes Zig types (matching `serde`'s JSON shapes)
//! as TypeScript declarations. Shared by `protocol_ts.zig` (for
//! `web/src/lib/protocol.gen.ts`) and `gateway_ts.zig` (for
//! `web/src/lib/gateway.gen.ts`).
//!
//! Structs are objects with all their fields; a sender may leave out a field
//! that has a default value. Structs that declare `pub const ts_record = .{
//! .Key = K, .Value = V }` emit `Record<K, V>`. Optional values are null when
//! absent. Enums are their names, or numbers with `enum_repr = .integer`.
//! Unions are tagged as their `serde` decl says: externally by default
//! (`{"name": payload}`), internally (`{"kind": "name", ...payload}`) or
//! adjacently (`{"type": "name", "data": payload}`).
const std = @import("std");

/// Builds a TypeScript emitter configured with explicit `renames` (a tuple of
/// `.{ Type, "TsName" }` pairs for types whose Zig names would be unclear,
/// generic, or collide).
pub fn Emitter(comptime renames: anytype) type {
    return struct {
        /// Adds the named types that `T` consists of, `T` first, to `seen`.
        pub fn collect(comptime seen: []const type, comptime T: type) []const type {
            if (isRecord(T)) {
                var result = collect(seen, T.ts_record.Key);
                result = collect(result, T.ts_record.Value);
                return result;
            }
            switch (@typeInfo(T)) {
                .optional => |optional| return collect(seen, optional.child),
                .pointer => |pointer| return if (pointer.child == u8) seen else collect(seen, pointer.child),
                .@"struct", .@"union", .@"enum" => {},
                else => return seen,
            }
            for (seen) |S| if (S == T) return seen;
            var result = seen;
            if (isNamed(T)) result = result ++ &[_]type{T};
            switch (@typeInfo(T)) {
                .@"struct" => |info| for (info.field_types) |F| {
                    result = collect(result, F);
                },
                .@"union" => |info| for (info.field_types) |F| {
                    result = collect(result, F);
                },
                else => {},
            }
            return result;
        }

        /// Fails compilation if two distinct collected types share a TS name.
        pub fn checkNames(comptime types: []const type) void {
            for (types, 0..) |A, i| for (types[i + 1 ..]) |B| {
                if (std.mem.eql(u8, tsName(A), tsName(B))) @compileError("both " ++ @typeName(A) ++ " and " ++ @typeName(B) ++
                    " would be called " ++ tsName(A) ++ " in TypeScript; give one of them a name in `renames`");
            };
        }

        /// How a value of type `T` is written where it is used.
        pub fn expr(comptime T: type) []const u8 {
            if (isRecord(T)) return "Record<" ++ expr(T.ts_record.Key) ++ ", " ++ expr(T.ts_record.Value) ++ ">";
            if (isNamed(T)) return tsName(T);
            return switch (@typeInfo(T)) {
                .bool => "boolean",
                .int, .float => "number",
                .optional => |optional| expr(optional.child) ++ " | null",
                .pointer => |pointer| if (pointer.size != .slice)
                    @compileError("no JSON for " ++ @typeName(T))
                else if (pointer.child == u8)
                    "string"
                else
                    arrayOf(expr(pointer.child)),
                .@"struct" => objectOf(T),
                .@"union" => variants(T, " | "),
                .@"enum" => enumNames(T),
                else => @compileError("no JSON for " ++ @typeName(T)),
            };
        }

        /// Top-level TypeScript declaration for a named type `T`.
        pub fn declaration(comptime T: type) []const u8 {
            const name = tsName(T);
            return switch (@typeInfo(T)) {
                .@"struct" => |info| if (info.field_names.len == 0)
                    "export type " ++ name ++ " = Record<string, never>;\n"
                else
                    "export interface " ++ name ++ " {\n" ++ fields(T, "  ", ";\n") ++ "}\n",
                .@"enum" => if (isIntegerEnum(T)) integerEnum(T) else "export type " ++ name ++ " = " ++ enumNames(T) ++ ";\n",
                .@"union" => "export type " ++ name ++ " =\n  | " ++ variants(T, "\n  | ") ++ ";\n",
                else => unreachable,
            };
        }

        fn isRecord(comptime T: type) bool {
            return @typeInfo(T) == .@"struct" and @hasDecl(T, "ts_record");
        }

        /// Anonymous types, such as the params of a notification, and generic ones
        /// are written out where they are used.
        fn isNamed(comptime T: type) bool {
            if (isRecord(T)) return false;
            inline for (renames) |rename| if (rename[0] == T) return true;
            switch (@typeInfo(T)) {
                .@"struct", .@"union", .@"enum" => {},
                else => return false,
            }
            const name = @typeName(T);
            return std.mem.find(u8, name, "__") == null and std.mem.findScalar(u8, name, '(') == null;
        }

        /// The name of a named type: its Zig name without the file, the parts in
        /// PascalCase, e.g. "api.hello.Params" -> "HelloParams".
        fn tsName(comptime T: type) []const u8 {
            inline for (renames) |rename| if (rename[0] == T) return rename[1];
            var parts = std.mem.splitScalar(u8, @typeName(T), '.');
            _ = parts.next();
            var name: []const u8 = "";
            while (parts.next()) |part| name = name ++ pascalCase(part);
            return name;
        }

        /// The fields of struct `T`, each as `<prefix>name: type<suffix>`.
        fn fields(comptime T: type, comptime prefix: []const u8, comptime suffix: []const u8) []const u8 {
            const info = @typeInfo(T).@"struct";
            var out: []const u8 = "";
            for (info.field_names, info.field_types, info.field_attrs) |name, F, attrs| {
                const optional = if (attrs.default_value_ptr != null) "?" else "";
                out = out ++ prefix ++ name ++ optional ++ ": " ++ expr(F) ++ suffix;
            }
            return out;
        }

        fn objectOf(comptime T: type) []const u8 {
            if (@typeInfo(T).@"struct".field_names.len == 0) return "Record<string, never>";
            const body = fields(T, "", "; ");
            return "{ " ++ body[0 .. body.len - 2] ++ " }";
        }

        /// An enum that travels as numbers: an object to name them and a type for
        /// the numbers.
        fn integerEnum(comptime T: type) []const u8 {
            const name = tsName(T);
            const info = @typeInfo(T).@"enum";
            var out: []const u8 = "export const " ++ name ++ " = {\n";
            for (info.field_names, info.field_values) |field, value| {
                out = out ++ std.fmt.comptimePrint("  {s}: {d},\n", .{ field, value });
            }
            return out ++ "} as const;\nexport type " ++ name ++ " = (typeof " ++ name ++ ")[keyof typeof " ++ name ++ "];\n";
        }

        /// The variants of union `T`, separated by `separator`.
        fn variants(comptime T: type, comptime separator: []const u8) []const u8 {
            const info = @typeInfo(T).@"union";
            const config = if (@hasDecl(T, "serde")) T.serde else .{};
            const tag = if (@hasField(@TypeOf(config), "tag")) config.tag else .external;
            var out: []const u8 = "";
            for (info.field_names, info.field_types, 0..) |name, P, i| {
                if (i > 0) out = out ++ separator;
                const quoted = "\"" ++ name ++ "\"";
                out = out ++ switch (tag) {
                    .external => if (P == void)
                        @compileError("no JSON shape for the void variant " ++ name ++ " of " ++ @typeName(T))
                    else
                        "{ " ++ quoted ++ ": " ++ expr(P) ++ " }",
                    .internal => internal: {
                        const kind = "{ " ++ config.tag_field ++ ": " ++ quoted;
                        if (P == void) break :internal kind ++ " }";
                        if (@typeInfo(P) != .@"struct") @compileError("the payload of " ++ name ++ " in " ++ @typeName(T) ++ " must be a struct");
                        if (isNamed(P)) break :internal kind ++ " } & " ++ tsName(P);
                        if (@typeInfo(P).@"struct".field_names.len == 0) break :internal kind ++ " }";
                        const body = fields(P, "", "; ");
                        break :internal kind ++ "; " ++ body[0 .. body.len - 2] ++ " }";
                    },
                    .adjacent => if (P == void)
                        "{ " ++ config.tag_field ++ ": " ++ quoted ++ " }"
                    else
                        "{ " ++ config.tag_field ++ ": " ++ quoted ++ "; " ++ config.content_field ++ ": " ++ expr(P) ++ " }",
                    else => @compileError("no TypeScript for the union tagging of " ++ @typeName(T)),
                };
            }
            return out;
        }
    };
}

/// Formats `value` as a double-quoted TypeScript string literal.
pub fn stringLiteral(comptime value: []const u8) []const u8 {
    comptime {
        var out: []const u8 = "\"";
        for (value) |c| {
            out = out ++ switch (c) {
                '"' => "\\\"",
                '\\' => "\\\\",
                '\n' => "\\n",
                '\r' => "\\r",
                '\t' => "\\t",
                else => [_]u8{c},
            };
        }
        return out ++ "\"";
    }
}

fn pascalCase(comptime snake: []const u8) []const u8 {
    var out: []const u8 = "";
    var words = std.mem.splitScalar(u8, snake, '_');
    while (words.next()) |word| {
        if (word.len == 0) continue;
        out = out ++ [_]u8{std.ascii.toUpper(word[0])} ++ word[1..];
    }
    return out;
}

fn arrayOf(comptime element: []const u8) []const u8 {
    if (std.mem.findAny(u8, element, " |&") != null) return "(" ++ element ++ ")[]";
    return element ++ "[]";
}

fn enumNames(comptime T: type) []const u8 {
    var out: []const u8 = "";
    for (@typeInfo(T).@"enum".field_names, 0..) |name, i| {
        out = out ++ (if (i > 0) " | " else "") ++ "\"" ++ name ++ "\"";
    }
    return out;
}

fn isIntegerEnum(comptime T: type) bool {
    if (!@hasDecl(T, "serde")) return false;
    const config = T.serde;
    return @hasField(@TypeOf(config), "enum_repr") and config.enum_repr == .integer;
}

test "Emitter emits Record<Key, Value> and escapes string literals" {
    const Key = enum { alpha, beta };
    const Map = struct {
        pub const ts_record = .{ .Key = Key, .Value = []const u8 };
    };
    const Box = struct { items: Map };
    const E = Emitter(.{ .{ Key, "MyKey" }, .{ Box, "Box" } });

    const types = comptime E.collect(&.{}, Box);
    try std.testing.expectEqual(@as(usize, 2), types.len);
    try std.testing.expectEqualStrings("export interface Box {\n  items: Record<MyKey, string>;\n}\n", comptime E.declaration(Box));
    try std.testing.expectEqualStrings("export type MyKey = \"alpha\" | \"beta\";\n", comptime E.declaration(Key));
    try std.testing.expectEqualStrings("\"a\\\"b\\\\c\\n\"", comptime stringLiteral("a\"b\\c\n"));
}
