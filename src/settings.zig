//! Shared settings loader and `Env` factory for `operor` and `operord`
//! (docs/config.md). Reads `config.toml`, prints clear diagnostics on failure,
//! and initializes local storage.
const std = @import("std");
const protocol = @import("protocol");
const operor = @import("operor");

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

/// Storage is local to the run root. No network connection is required.
pub fn env(gpa: std.mem.Allocator, io: std.Io, loaded: *const Config.Loaded, visa: Env.VisaSource, runs_dir: ?[]const u8) !Env {
    const store: ?operor.RunStore = if (runs_dir) |root| try operor.SQLiteStore.open(gpa, io, root) else null;
    errdefer if (store) |s| s.deinit();

    return Env.init(gpa, io, .{
        .visa = visa,
        .api_host = loaded.config.api.host,
        .store = store,
        .storage = loaded.config.storage,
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
