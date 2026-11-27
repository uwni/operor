//! What `/api/info` returns: program names, client name, version-mismatch
//! advice, protocol version, panel file suffix, and the wording tables and
//! line levels shared with `operor run` (docs/daemon/web-ui-pages.md, 8.3.7).
const std = @import("std");
const messages = @import("messages");
const protocol = @import("protocol");
const serde = @import("serde");
const api = @import("../api.zig");
const InstrumentSession = @import("../../executor/InstrumentSession.zig");

/// The JSON of `/api/info`, serialized from `api.Info`. Owned by the caller.
pub fn json(
    gpa: std.mem.Allocator,
    exe_name: []const u8,
    daemon_exe_name: []const u8,
    version: []const u8,
    cwd: []const u8,
    adapter_dir: ?[]const u8,
) ![]u8 {
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const payload: api.Info = .{
        .exe_name = exe_name,
        .daemon_exe_name = daemon_exe_name,
        .version = version,
        .protocol = protocol.api.version,
        .client_name = try api.webClientName(arena, exe_name, version),
        .version_mismatch = try messages.formatVersionMismatch(arena, exe_name, daemon_exe_name, version),
        .cwd = cwd,
        .panel_suffix = api.panel_suffix,
        .diagnostics = messages.diagnostic_texts,
        .diagnostic_line = messages.diagnostic_line_texts,
        .diagnostic_levels = messages.diagnostic_levels,
        .messages = messages.run_texts,
        .message_levels = messages.run_levels,
        .instrument_errors = comptime messages.StringMap.fromStruct(InstrumentSession.error_descriptions),
        .adapter_dir = adapter_dir,
    };
    return serde.json.toSlice(gpa, payload);
}
