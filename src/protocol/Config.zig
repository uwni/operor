//! operor's settings file (docs/config.md): where operord keeps its files,
//! the VISA library and adapters to use, web auth, API bind address, and the
//! optional PostgreSQL database. `operor` and `operord` read it when they
//! start. Environment variables take precedence over the file for runtime and
//! state directories, command-line options over the file, and the file over
//! the platform defaults.
//!
//! The file is TOML. Relative paths in it are relative to its directory.
const Config = @This();

const std = @import("std");
const serde = @import("serde");
const known_folders = @import("known_folders");

const toml = serde.toml;

/// The file's name in operor's directory of the user's settings.
pub const file_name = "config.toml";

/// Minimum length of a configured `[[web.users]]` token.
pub const min_user_token_len = 16;

/// Maximum length of a PostgreSQL identifier (`NAMEDATALEN - 1`).
pub const max_pg_identifier_len = 63;

/// Access role for multi-user authentication.
pub const Role = enum {
    user,
    admin,
};

/// The directory of operord's socket and lock file. Its socket path must
/// fit in a socket address (103 bytes on macOS), which tests and scripts
/// get with a short directory here.
runtime_dir: ?[]const u8 = null,
/// The directory of operord's log; the runs' records go into its `runs`.
state_dir: ?[]const u8 = null,
/// Where the web UI starts choosing recipes; `operor web`'s working
/// directory without it.
recipe_dir: ?[]const u8 = null,
/// The adapters of `run` and `submit` without `--adapter-dir`, which the
/// web UI also tries first.
adapter_dir: ?[]const u8 = null,
/// The VISA library: a path, or a name the system looks up. The platform's
/// library without it.
visa_lib: ?[]const u8 = null,
operord: Operord = .{},
web: Web = .{},
api: Api = .{},
/// Optional PostgreSQL server for recipes with `pipeline.database`.
database: ?Database = null,

pub const Operord = struct {
    /// Seconds without clients and runs after which operord exits; 0:
    /// never. Without it operord exits after 10 minutes when the service
    /// manager started it, and otherwise never.
    idle_timeout: ?u32 = null,
};

pub const WebUser = struct {
    /// Authenticated username attached to runs and sessions.
    user: []const u8,
    /// Secret bearer/URL token for this user (at least 16 URL-safe bytes).
    token: []const u8,
    /// `user` (default) can cancel/archive/remove only their own runs and
    /// cannot view or edit `/api/settings`; `admin` can manage any run and settings.
    role: Role = .user,
};

pub const Web = struct {
    /// The port of `operor web`; without it the system picks a free one.
    port: ?u16 = null,
    /// Optional HTTP request header set by a trusted reverse proxy (for
    /// example `"X-Auth-User"` or `"X-Forwarded-User"`). When null and
    /// `users` is empty, `operor web` uses a single per-launch random token.
    trusted_user_header: ?[]const u8 = null,
    /// Optional multi-user tokens (`[[web.users]]`).
    users: []const WebUser = &.{},
};

pub const Api = struct {
    /// The address the frame server of `pipeline.api_port` listens on;
    /// "0.0.0.0" lets other computers connect.
    host: []const u8 = "127.0.0.1",
};

pub const Database = struct {
    /// `postgresql://user:password@host:port/database`.
    url: []const u8,
    /// The most connections operord keeps to the server.
    pool_size: u16 = 4,
    /// Schema for shared metadata tables (`recipes`, `adapters`, `runs`,
    /// `run_adapters`, `run_events`).
    meta_schema: []const u8 = "operor",
    /// Default schema for per-run measurement data tables.
    data_schema: []const u8 = "runs",
};

/// The settings and the file they come from.
pub const Loaded = struct {
    config: Config = .{},
    /// Absolute path of the settings file: the one given, or where the
    /// default one is; null when there is no directory for it, which
    /// happens only without a home directory.
    path: ?[]const u8 = null,
    /// Whether the file was given on the command line rather than found in
    /// the default place, so that operord gets it too.
    given: bool = false,
};

/// Why `load` failed, for `writeProblem`.
pub const Problem = struct {
    /// The settings file.
    path: []const u8 = "",
    /// The setting that is wrong, as `section.key`.
    key: []const u8 = "",
    /// What the setting should be, for `error.WrongType`.
    expected: []const u8 = "",
};

pub const LoadError = error{
    /// The file is not valid TOML.
    SyntaxError,
    UnknownSetting,
    WrongType,
    OutOfRange,
    MissingSetting,
    /// `api.host` is not an IP address.
    InvalidAddress,
    /// `database.url` is not a `postgresql://` URL.
    InvalidUrl,
    /// A PostgreSQL identifier setting (`meta_schema`, `data_schema`) is invalid.
    InvalidIdentifier,
    /// `web.trusted_user_header` is not a valid HTTP header name.
    InvalidHeader,
    /// A `web.users` entry has an invalid username or token.
    InvalidUser,
    /// Two `web.users` entries share the same token.
    DuplicateToken,
};

/// Reads the settings from `given_path`, or else from `config.toml` in the
/// user's settings directory, if it is there. A file that was given must
/// exist. Everything, also what `problem` says on `LoadError` and errors
/// reading the file, is allocated in `arena`.
pub fn load(
    arena: std.mem.Allocator,
    io: std.Io,
    environ: *const std.process.Environ.Map,
    given_path: ?[]const u8,
    problem: *Problem,
) !Loaded {
    var loaded: Loaded = .{ .given = given_path != null };
    const path = if (given_path) |path|
        try std.Io.Dir.path.resolveAlloc(arena, &.{ try std.process.currentPathAlloc(io, arena), path })
    else
        try defaultPath(io, arena, environ) orelse return loaded;
    loaded.path = path;
    problem.path = path;

    const text = std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(max_file_size)) catch |err| switch (err) {
        error.FileNotFound => if (given_path == null) return loaded else return err,
        else => |e| return e,
    };
    loaded.config = try parse(arena, text, problem);
    try resolvePaths(arena, &loaded.config, std.Io.Dir.path.dirname(path).?);
    return loaded;
}

/// Where the settings file is when none is given: `operor/config.toml` in
/// `~/Library/Application Support` on macOS, in `$XDG_CONFIG_HOME`
/// (`~/.config`) on Linux and in `%LOCALAPPDATA%` on Windows.
pub fn defaultPath(io: std.Io, allocator: std.mem.Allocator, environ: *const std.process.Environ.Map) !?[]u8 {
    const base = try known_folders.getPath(io, allocator, environ, .local_configuration) orelse return null;
    defer allocator.free(base);
    return try std.Io.Dir.path.join(allocator, &.{ base, "operor", file_name });
}

pub const max_file_size = 64 * 1024;

/// True when `name` is a valid PostgreSQL identifier (non-empty, at most
/// 63 bytes, and free of NUL bytes).
pub fn isValidPgIdentifier(name: []const u8) bool {
    if (name.len == 0 or name.len > max_pg_identifier_len) return false;
    return std.mem.findScalar(u8, name, 0) == null;
}

/// True when `name` is a valid RFC 9110 HTTP header field name.
pub fn isValidHeaderName(name: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |c| {
        const ok = std.ascii.isAlphanumeric(c) or switch (c) {
            '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~' => true,
            else => false,
        };
        if (!ok) return false;
    }
    return true;
}

/// True when `token` is a non-empty URL-safe token of at least
/// `min_user_token_len` bytes.
pub fn isValidUserToken(token: []const u8) bool {
    if (token.len < min_user_token_len) return false;
    for (token) |c| {
        const ok = std.ascii.isAlphanumeric(c) or switch (c) {
            '.', '_', '~', '-' => true,
            else => false,
        };
        if (!ok) return false;
    }
    return true;
}

/// True when `user` is a non-empty username without control characters or
/// leading/trailing whitespace.
pub fn isValidUsername(user: []const u8) bool {
    if (user.len == 0 or user.len > 128) return false;
    if (std.ascii.isWhitespace(user[0]) or std.ascii.isWhitespace(user[user.len - 1])) return false;
    for (user) |c| {
        if (c < 0x20 or c == 0x7f) return false;
    }
    return true;
}

/// The settings in `text`, a TOML document, allocated in `arena`.
pub fn parse(arena: std.mem.Allocator, text: []const u8, problem: *Problem) (LoadError || std.mem.Allocator.Error)!Config {
    const table = toml.parse(arena, text) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.SyntaxError,
    };
    // serde says neither which key is unknown nor which has the wrong type,
    // so the table is checked first.
    try check(Config, &table, "", arena, problem);
    var deserializer: toml.Deserializer = .init(&table);
    const config = serde.deserialize(Config, arena, &deserializer, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.WrongType,
    };

    if (std.Io.net.IpAddress.parse(config.api.host, 0)) |_| {} else |_| {
        problem.key = "api.host";
        return error.InvalidAddress;
    }
    if (config.web.trusted_user_header) |hdr| {
        if (!isValidHeaderName(hdr)) {
            problem.key = "web.trusted_user_header";
            return error.InvalidHeader;
        }
    }
    for (config.web.users, 0..) |u, i| {
        if (!isValidUsername(u.user)) {
            problem.key = "web.users.user";
            return error.InvalidUser;
        }
        if (!isValidUserToken(u.token)) {
            problem.key = "web.users.token";
            return error.InvalidUser;
        }
        for (config.web.users[0..i]) |prev| {
            if (std.mem.eql(u8, prev.token, u.token)) {
                problem.key = "web.users.token";
                return error.DuplicateToken;
            }
        }
    }
    if (config.database) |database| {
        const uri = std.Uri.parse(database.url) catch null;
        const scheme_ok = if (uri) |u| std.mem.eql(u8, u.scheme, "postgresql") or std.mem.eql(u8, u.scheme, "postgres") else false;
        if (!scheme_ok) {
            problem.key = "database.url";
            return error.InvalidUrl;
        }
        if (database.pool_size == 0) {
            problem.key = "database.pool_size";
            return error.OutOfRange;
        }
        if (!isValidPgIdentifier(database.meta_schema)) {
            problem.key = "database.meta_schema";
            return error.InvalidIdentifier;
        }
        if (!isValidPgIdentifier(database.data_schema)) {
            problem.key = "database.data_schema";
            return error.InvalidIdentifier;
        }
    }
    return config;
}

/// Checks that every key of `table` is a setting of `T` with a value of its
/// type, and that the settings without a default are there.
fn check(comptime T: type, table: *const toml.Table, section: []const u8, arena: std.mem.Allocator, problem: *Problem) (LoadError || std.mem.Allocator.Error)!void {
    const info = @typeInfo(T).@"struct";
    var it = table.iterator();
    entries: while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        inline for (info.field_names, info.field_types) |field_name, field_type| {
            if (std.mem.eql(u8, key, field_name)) {
                const Field = switch (@typeInfo(field_type)) {
                    .optional => |optional| optional.child,
                    else => field_type,
                };
                try checkValue(Field, entry.value_ptr, try qualified(arena, section, field_name), arena, problem);
                continue :entries;
            }
        }
        problem.key = try qualified(arena, section, key);
        return error.UnknownSetting;
    }
    inline for (info.field_names, info.field_attrs) |field_name, attrs| {
        if (attrs.default_value_ptr == null and table.get(field_name) == null) {
            problem.key = try qualified(arena, section, field_name);
            return error.MissingSetting;
        }
    }
}

fn checkValue(comptime T: type, value: *const toml.Value, name: []const u8, arena: std.mem.Allocator, problem: *Problem) (LoadError || std.mem.Allocator.Error)!void {
    problem.key = name;
    switch (@typeInfo(T)) {
        .@"struct" => {
            if (value.* != .table) return wrongType(problem, "a section");
            try check(T, &value.table, name, arena, problem);
        },
        .int => {
            if (value.* != .integer) return wrongType(problem, "a whole number");
            if (std.math.cast(T, value.integer) == null) return error.OutOfRange;
        },
        .@"enum" => {
            if (value.* != .string) return wrongType(problem, comptime enumExpected(T));
            inline for (@typeInfo(T).@"enum".field_names) |tag| {
                if (std.mem.eql(u8, value.string, tag)) return;
            }
            return wrongType(problem, comptime enumExpected(T));
        },
        .pointer => |ptr| {
            if (ptr.child == u8) {
                if (value.* != .string) return wrongType(problem, "a string");
            } else {
                if (value.* != .array) return wrongType(problem, "a list");
                for (value.array) |*item| {
                    try checkValue(ptr.child, item, name, arena, problem);
                }
            }
        },
        else => @compileError("no settings of type " ++ @typeName(T)),
    }
}

fn enumExpected(comptime T: type) []const u8 {
    comptime {
        const names = @typeInfo(T).@"enum".field_names;
        var out: []const u8 = "one of: ";
        for (names, 0..) |n, i| {
            if (i > 0) out = out ++ ", ";
            out = out ++ "'" ++ n ++ "'";
        }
        return out;
    }
}

fn wrongType(problem: *Problem, expected: []const u8) error{WrongType} {
    problem.expected = expected;
    return error.WrongType;
}

fn qualified(arena: std.mem.Allocator, section: []const u8, key: []const u8) ![]const u8 {
    if (section.len == 0) return key;
    return arena.print("{s}.{s}", .{ section, key });
}

/// Makes the directories in `config` absolute, relative to `dir`. The VISA
/// library is left alone: a name without a directory is the system's to
/// look up.
fn resolvePaths(arena: std.mem.Allocator, config: *Config, dir: []const u8) !void {
    inline for (.{ "runtime_dir", "state_dir", "recipe_dir", "adapter_dir" }) |name| {
        if (@field(config, name)) |path| {
            @field(config, name) = try std.Io.Dir.path.resolveAlloc(arena, &.{ dir, path });
        }
    }
}

/// Says what is wrong with the settings file, as `load` reported it.
pub fn writeProblem(w: *std.Io.Writer, problem: Problem, err: anyerror) std.Io.Writer.Error!void {
    switch (err) {
        error.SyntaxError => try w.print("'{s}' is not a valid TOML file", .{problem.path}),
        error.UnknownSetting => try w.print("'{s}': unknown setting '{s}'", .{ problem.path, problem.key }),
        error.WrongType => if (problem.expected.len > 0)
            try w.print("'{s}': '{s}' must be {s}", .{ problem.path, problem.key, problem.expected })
        else
            try w.print("'{s}': a setting has a value of the wrong type", .{problem.path}),
        error.OutOfRange => try w.print("'{s}': '{s}' is out of range", .{ problem.path, problem.key }),
        error.MissingSetting => try w.print("'{s}': '{s}' is missing", .{ problem.path, problem.key }),
        error.InvalidAddress => try w.print("'{s}': '{s}' must be an IP address, such as 127.0.0.1", .{ problem.path, problem.key }),
        error.InvalidUrl => try w.print("'{s}': '{s}' must be a URL such as postgresql://user@host/database", .{ problem.path, problem.key }),
        error.InvalidIdentifier => try w.print("'{s}': '{s}' must be a non-empty PostgreSQL identifier (at most 63 bytes)", .{ problem.path, problem.key }),
        error.InvalidHeader => try w.print("'{s}': '{s}' must be a valid HTTP header name", .{ problem.path, problem.key }),
        error.InvalidUser => try w.print("'{s}': '{s}' has an invalid user name or token (tokens must be at least 16 URL-safe characters)", .{ problem.path, problem.key }),
        error.DuplicateToken => try w.print("'{s}': '{s}' has a duplicate token", .{ problem.path, problem.key }),
        error.PostgresDisabled => try w.print("'{s}': '{s}' is set, but this binary was built without PostgreSQL support (-Dpg=false)", .{ problem.path, problem.key }),
        else => if (problem.key.len > 0)
            try w.print("'{s}': '{s}' cannot be used: {t}", .{ problem.path, problem.key, err })
        else
            try w.print("cannot read the settings file '{s}': {t}", .{ problem.path, err }),
    }
}
