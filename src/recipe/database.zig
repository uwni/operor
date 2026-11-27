//! Recipe `pipeline.database` configuration, PostgreSQL column types, and
//! unquoted table-name formatting (docs/recipes.md).
//!
//! No PostgreSQL client library is imported here; this file contains only
//! pure recipe configuration and naming rules shared by precompile, tests,
//! and the optional PostgreSQL store backend.
const std = @import("std");
const serde_lib = @import("serde");
const protocol = @import("protocol");
const compiled = @import("compiled.zig");

/// Maximum length of a PostgreSQL identifier (`NAMEDATALEN - 1`).
pub const max_name_len: usize = protocol.Config.max_pg_identifier_len;

/// A column that operor puts before the recorded variables in every per-run
/// data table.
pub const Fixed = struct {
    name: []const u8,
    /// As PostgreSQL's `format_type` writes it.
    sql_type: []const u8,
};

/// Every per-run measurement table begins with `seq` (1-based primary key)
/// and `recorded_at` (UTC timestamp with time zone), followed by the recipe's
/// recorded variables. No `run_id` column is needed because each run gets its
/// own table.
pub const fixed_columns = [_]Fixed{
    .{ .name = "seq", .sql_type = "bigint" },
    .{ .name = "recorded_at", .sql_type = "timestamp with time zone" },
};

/// Optional table placement overrides under `pipeline.database`.
pub const Options = struct {
    /// Overrides `[database].data_schema` for this recipe.
    schema: ?[]const u8 = null,
    /// Optional table-name prefix (sanitized into `<prefix>_<run_id>`).
    prefix: ?[]const u8 = null,
};

/// `pipeline.database`: either a boolean (`true` / `false`) or a mapping of
/// `{ schema, prefix }` (which implicitly enables database writing).
pub const DatabaseConfig = union(enum) {
    enabled: bool,
    options: Options,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };

    pub fn isEnabled(self: DatabaseConfig) bool {
        return switch (self) {
            .enabled => |b| b,
            .options => true,
        };
    }

    pub fn schema(self: DatabaseConfig) ?[]const u8 {
        return switch (self) {
            .enabled => null,
            .options => |opts| opts.schema,
        };
    }

    pub fn prefix(self: DatabaseConfig) ?[]const u8 {
        return switch (self) {
            .enabled => null,
            .options => |opts| opts.prefix,
        };
    }

    pub fn clone(self: DatabaseConfig, allocator: std.mem.Allocator) !DatabaseConfig {
        return switch (self) {
            .enabled => |b| .{ .enabled = b },
            .options => |opts| .{
                .options = .{
                    .schema = if (opts.schema) |s| try allocator.dupe(u8, s) else null,
                    .prefix = if (opts.prefix) |p| try allocator.dupe(u8, p) else null,
                },
            },
        };
    }
};

/// True when `name` collides with one of `fixed_columns` (`seq`, `recorded_at`).
pub fn isFixedColumn(name: []const u8) bool {
    for (fixed_columns) |column| {
        if (std.mem.eql(u8, column.name, name)) return true;
    }
    return false;
}

/// True when `schema_name` is a valid PostgreSQL identifier.
pub fn isValidSchema(schema_name: []const u8) bool {
    return protocol.Config.isValidPgIdentifier(schema_name);
}

/// True when `raw` contains at least one ASCII letter or digit (and no NUL
/// bytes) so that sanitizing it produces a non-empty table prefix.
pub fn isValidPrefix(raw: []const u8) bool {
    if (std.mem.indexOfScalar(u8, raw, 0) != null) return false;
    for (raw) |c| {
        if (std.ascii.isAlphanumeric(c)) return true;
    }
    return false;
}

/// Formats an unquoted PostgreSQL-safe table name (`^[a-z_][a-z0-9_]*$`,
/// at most `max_name_len` bytes) from an optional prefix and `run_id`:
/// - Without prefix: `r_<sanitized_run_id>` (e.g. `r_20261127_032055_123_a4f9`)
/// - With prefix: `<clean_prefix>_<sanitized_run_id>` (prefixing `r_` if the
///   cleaned prefix begins with a digit, and truncating the prefix so the
///   entire name fits within 63 bytes).
pub fn formatTableName(allocator: std.mem.Allocator, prefix: ?[]const u8, run_id: []const u8) ![]u8 {
    var clean_id_buf: [max_name_len]u8 = undefined;
    const clean_id = sanitizeInto(&clean_id_buf, run_id);
    if (clean_id.len == 0 or clean_id.len + 2 > max_name_len) return error.InvalidTableName;

    if (prefix) |raw_prefix| {
        var clean_prefix_buf: [max_name_len]u8 = undefined;
        var clean_prefix = sanitizeInto(&clean_prefix_buf, raw_prefix);
        if (clean_prefix.len == 0) return error.InvalidTableName;

        const needs_r = std.ascii.isDigit(clean_prefix[0]);
        const head_len: usize = if (needs_r) 2 else 0;
        const max_prefix_len = max_name_len - head_len - 1 - clean_id.len;
        if (max_prefix_len == 0) return error.InvalidTableName;
        if (clean_prefix.len > max_prefix_len) {
            clean_prefix = std.mem.trimEnd(u8, clean_prefix[0..max_prefix_len], "_");
        }
        if (clean_prefix.len == 0) return error.InvalidTableName;

        return if (needs_r)
            std.fmt.allocPrint(allocator, "r_{s}_{s}", .{ clean_prefix, clean_id })
        else
            std.fmt.allocPrint(allocator, "{s}_{s}", .{ clean_prefix, clean_id });
    }

    return std.fmt.allocPrint(allocator, "r_{s}", .{clean_id});
}

/// Lowercases ASCII alphanumerics into `out`, collapsing runs of any other
/// byte into a single `_` and trimming leading/trailing `_`.
fn sanitizeInto(out: []u8, raw: []const u8) []const u8 {
    var len: usize = 0;
    var pending_underscore = false;
    for (raw) |c| {
        if (std.ascii.isAlphanumeric(c)) {
            if (pending_underscore and len > 0) {
                if (len >= out.len) break;
                out[len] = '_';
                len += 1;
            }
            pending_underscore = false;
            if (len >= out.len) break;
            out[len] = std.ascii.toLower(c);
            len += 1;
        } else if (len > 0) {
            pending_underscore = true;
        }
    }
    return std.mem.trimEnd(u8, out[0..len], "_");
}

/// PostgreSQL column type for `column_type`, matching `format_type`.
pub fn sqlType(column_type: compiled.ColumnType) []const u8 {
    return switch (column_type) {
        .int => "bigint",
        .float => "double precision",
        .bool => "boolean",
        .string => "text",
        .float_list => "double precision[]",
        .bool_list => "boolean[]",
        .string_list => "text[]",
    };
}

test "formatTableName produces valid unquoted PostgreSQL identifiers" {
    const gpa = std.testing.allocator;
    const run_id = "20261127_032055_123_a4f9";

    const default_name = try formatTableName(gpa, null, run_id);
    defer gpa.free(default_name);
    try std.testing.expectEqualStrings("r_20261127_032055_123_a4f9", default_name);

    const prefixed = try formatTableName(gpa, "Phase-Power!! Sweep", run_id);
    defer gpa.free(prefixed);
    try std.testing.expectEqualStrings("phase_power_sweep_20261127_032055_123_a4f9", prefixed);

    const digit_prefix = try formatTableName(gpa, "400G-BER", run_id);
    defer gpa.free(digit_prefix);
    try std.testing.expectEqualStrings("r_400g_ber_20261127_032055_123_a4f9", digit_prefix);

    const long_prefix = "very_long_measurement_experiment_prefix_name_that_exceeds_limit";
    const truncated = try formatTableName(gpa, long_prefix, run_id);
    defer gpa.free(truncated);
    try std.testing.expect(truncated.len <= max_name_len);
    try std.testing.expect(std.mem.endsWith(u8, truncated, "_" ++ run_id));
    try std.testing.expect(std.ascii.isLower(truncated[0]) or truncated[0] == '_');
    for (truncated) |c| {
        try std.testing.expect(std.ascii.isLower(c) or std.ascii.isDigit(c) or c == '_');
    }
}

test "fixed columns and prefix validation" {
    try std.testing.expect(isFixedColumn("seq"));
    try std.testing.expect(isFixedColumn("recorded_at"));
    try std.testing.expect(!isFixedColumn("run_id"));
    try std.testing.expect(!isFixedColumn("voltage"));

    try std.testing.expect(isValidPrefix("phase_power"));
    try std.testing.expect(!isValidPrefix(""));
    try std.testing.expect(!isValidPrefix("___---"));
    try std.testing.expect(!isValidPrefix("bad\x00name"));

    try std.testing.expect(isValidSchema("runs"));
    try std.testing.expect(!isValidSchema(""));
    const too_long: [max_name_len + 1]u8 = @splat('a');
    try std.testing.expect(!isValidSchema(&too_long));
}
