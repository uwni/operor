//! Shared settings loader and `Env` factory for `operor` and `operord`
//! (docs/config.md). Reads `config.toml`, prints clear diagnostics on failure,
//! and opens the optional PostgreSQL `RunStore` when `[database]` is configured.
const std = @import("std");
const protocol = @import("protocol");
const operor = @import("operor");
const store_pg = @import("store_pg");

const Config = protocol.Config;
const Env = operor.Env;
const tty = operor.tty;

/// Reads the settings from `given_path`, or else the user's default
/// `config.toml`, into `arena`. Problems are printed to stderr, followed by
/// `error.Diagnosed`.
pub fn load(arena: std.mem.Allocator, io: std.Io, environ: *const std.process.Environ.Map, given_path: ?[]const u8) !Config.Loaded {
    var problem: Config.Problem = .{};
    return Config.load(arena, io, environ, given_path, &problem) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return report(io, problem, err);
    };
}

/// Constructs `Env` from `loaded` settings and `visa`. When `[database]` is
/// configured, opens the optional PostgreSQL `RunStore` (or diagnoses
/// `error.PostgresDisabled` when built with `-Dpg=false`).
pub fn env(gpa: std.mem.Allocator, io: std.Io, loaded: *const Config.Loaded, visa: Env.VisaSource) !Env {
    const store: ?operor.RunStore = if (loaded.config.database) |db_cfg|
        store_pg.open(gpa, io, db_cfg) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            const key = if (err == error.PostgresDisabled) "database" else "database.url";
            return report(io, .{ .path = loaded.path orelse "", .key = key }, err);
        }
    else
        null;
    errdefer if (store) |s| s.deinit();

    return Env.init(gpa, io, .{
        .visa = visa,
        .api_host = loaded.config.api.host,
        .store = store,
    });
}

fn report(io: std.Io, problem: Config.Problem, err: anyerror) error{Diagnosed} {
    var buffer: [512]u8 = undefined;
    var stderr = std.Io.File.stderr().writerStreaming(io, &buffer);
    const w = &stderr.interface;
    w.writeAll(tty.error_prefix) catch {};
    Config.writeProblem(w, problem, err) catch {};
    w.writeByte('\n') catch {};
    w.flush() catch {};
    return error.Diagnosed;
}
