//! PostgreSQL connection pool wrapper (`pg.Pool`) and failure classification
//! for the optional PostgreSQL `RunStore` backend.
//!
//! The pool starts with zero open connections (`connect_on_init_count = 0`),
//! so an unreachable server only affects runs whose recipe enables
//! `pipeline.database`.
const Database = @This();

const std = @import("std");
const pg = @import("pg");
const protocol = @import("protocol");

gpa: std.mem.Allocator,
io: std.Io,
pool: *pg.Pool,
/// Sanitized destination label without credentials, e.g.
/// `"postgresql://db.lab:5432/measurements"`. Owned.
name: []const u8,
/// Schema holding shared metadata tables (`recipes`, `adapters`, `runs`, `run_adapters`). Owned.
meta_schema: []const u8,
/// Default schema holding per-run data tables. Owned.
data_schema: []const u8,

/// How long a run may wait for a connection from the pool.
const acquire_timeout_ms = 10_000;

/// Creates a lazy pool for `settings` without connecting immediately.
pub fn init(gpa: std.mem.Allocator, io: std.Io, settings: protocol.Config.Database) !Database {
    const uri = try std.Uri.parse(settings.url);
    const pool = try pg.Pool.initUri(io, gpa, uri, .{
        .size = settings.pool_size,
        .timeout = acquire_timeout_ms,
        .connect_on_init_count = 0,
        .auth = .{ .application_name = "operor" },
    });
    errdefer pool.deinit();

    const name = try std.fmt.allocPrint(gpa, "{f}", .{uri.fmt(.{ .scheme = true, .authority = true, .path = true })});
    errdefer gpa.free(name);
    const meta_schema = try gpa.dupe(u8, settings.meta_schema);
    errdefer gpa.free(meta_schema);
    const data_schema = try gpa.dupe(u8, settings.data_schema);
    errdefer gpa.free(data_schema);

    return .{
        .gpa = gpa,
        .io = io,
        .pool = pool,
        .name = name,
        .meta_schema = meta_schema,
        .data_schema = data_schema,
    };
}

pub fn deinit(db: *Database) void {
    db.pool.deinit();
    db.gpa.free(db.name);
    db.gpa.free(db.meta_schema);
    db.gpa.free(db.data_schema);
    db.* = undefined;
}

/// Classification of why a PostgreSQL operation failed.
pub const Failure = struct {
    err: anyerror = error.Unexpected,
    /// Server-supplied message when PostgreSQL answered with an error.
    message: ?[]const u8 = null,
    /// Server-supplied SQLSTATE code when PostgreSQL answered with an error.
    code: ?[]const u8 = null,

    /// Server message if available, otherwise the Zig error name.
    pub fn reason(failure: Failure) []const u8 {
        return failure.message orelse @errorName(failure.err);
    }

    /// True when retrying later may succeed (network loss or transient PG
    /// SQLSTATE classes 08, 40, 53, 55, 57), false for schema/value/auth errors.
    pub fn retryable(failure: Failure) bool {
        return switch (failure.err) {
            error.PG => failure.hasClass(&.{ "08", "40", "53", "55", "57" }),
            error.ValueType, error.BindWrongType, error.IntWontFit, error.WrongNumberOfParameters => false,
            else => true,
        };
    }

    /// True when the connection itself broke (stale pooled connection or
    /// server restart) rather than the server rejecting a query.
    pub fn connectionBroke(failure: Failure) bool {
        return switch (failure.err) {
            error.PG => failure.hasClass(&.{ "08", "57" }),
            error.ValueType, error.BindWrongType, error.IntWontFit, error.WrongNumberOfParameters, error.Timeout, error.Canceled => false,
            else => true,
        };
    }

    /// True for SQLSTATE 23505 (unique_violation).
    pub fn duplicateKey(failure: Failure) bool {
        return failure.err == error.PG and std.mem.eql(u8, failure.code orelse "", "23505");
    }

    fn hasClass(failure: Failure, classes: []const []const u8) bool {
        const code = failure.code orelse return false;
        for (classes) |class| {
            if (std.mem.startsWith(u8, code, class)) return true;
        }
        return false;
    }

    /// Captures the failure of a statement on `conn`, copying PG strings into `arena`.
    pub fn of(arena: std.mem.Allocator, conn: *const pg.Conn, err: anyerror) Failure {
        if (err != error.PG) return .{ .err = err };
        const pg_err = conn.err orelse return .{ .err = err };
        return .{
            .err = err,
            .message = arena.dupe(u8, pg_err.message) catch null,
            .code = arena.dupe(u8, pg_err.code) catch null,
        };
    }
};

/// Acquires a connection from the pool, populating `failure` on error.
pub fn acquire(db: *Database, arena: std.mem.Allocator, failure: *Failure) !*pg.Conn {
    return db.pool.acquire() catch |err| {
        failure.* = .{ .err = err };
        if (err == error.PG) try db.refusal(arena, failure);
        return err;
    };
}

pub fn release(db: *Database, conn: *pg.Conn) void {
    db.pool.release(conn);
}

/// Attempts one connection and writes reachability status to `log_writer`.
pub fn logReachability(db: *Database, log_writer: *std.Io.Writer) void {
    var arena: std.heap.ArenaAllocator = .init(db.gpa);
    defer arena.deinit();
    var failure: Failure = .{};
    const conn = db.acquire(arena.allocator(), &failure) catch |err| {
        if (err == error.Canceled) return;
        log_writer.print("warning: cannot connect to database {s}: {s}; runs with pipeline.database fail until it is reachable\n", .{ db.name, failure.reason() }) catch {};
        log_writer.flush() catch {};
        return;
    };
    db.release(conn);
    log_writer.print("info: connected to database {s} (meta_schema={s}, data_schema={s})\n", .{ db.name, db.meta_schema, db.data_schema }) catch {};
    log_writer.flush() catch {};
}

/// Reads the server's auth-refusal message via a direct connection since
/// `pg.Pool.acquire` discards the temporary `pg.Conn.err`.
fn refusal(db: *Database, arena: std.mem.Allocator, failure: *Failure) error{Canceled}!void {
    const options = &db.pool._opts;
    var conn = pg.Conn.open(db.io, db.gpa, options.connect) catch |err| switch (err) {
        error.Canceled => return error.Canceled,
        else => return,
    };
    defer conn.deinit();
    conn.auth(options.auth) catch |err| {
        if (err == error.Canceled) return error.Canceled;
        const pg_err = conn.err orelse return;
        failure.message = arena.dupe(u8, pg_err.message) catch null;
        failure.code = arena.dupe(u8, pg_err.code) catch null;
    };
}

test "only transient failures are retryable and connection breaks are classified" {
    try std.testing.expect((Failure{ .err = error.ConnectionRefused }).retryable());
    try std.testing.expect((Failure{ .err = error.PG, .code = "57P01" }).retryable());
    try std.testing.expect((Failure{ .err = error.PG, .code = "55000" }).retryable());
    try std.testing.expect(!(Failure{ .err = error.PG, .code = "28P01" }).retryable());
    try std.testing.expect(!(Failure{ .err = error.PG, .code = "42703" }).retryable());
    try std.testing.expect(!(Failure{ .err = error.ValueType }).retryable());

    try std.testing.expect((Failure{ .err = error.EndOfStream }).connectionBroke());
    try std.testing.expect((Failure{ .err = error.PG, .code = "57P01" }).connectionBroke());
    try std.testing.expect(!(Failure{ .err = error.PG, .code = "55P03" }).connectionBroke());
    try std.testing.expect(!(Failure{ .err = error.Canceled }).connectionBroke());
    try std.testing.expect((Failure{ .err = error.PG, .code = "23505" }).duplicateKey());
}

test "database name omits user and password and keeps configured schemas" {
    var db: Database = try .init(std.testing.allocator, std.testing.io, .{
        .url = "postgresql://operor:secret@db.lab:5433/measurements",
        .meta_schema = "lab_meta",
        .data_schema = "lab_runs",
    });
    defer db.deinit();
    try std.testing.expectEqualStrings("postgresql://db.lab:5433/measurements", db.name);
    try std.testing.expectEqualStrings("lab_meta", db.meta_schema);
    try std.testing.expectEqualStrings("lab_runs", db.data_schema);
}
