//! What `/api/info` returns: what the page needs before it connects, the
//! suffix of panel files, and the wording of what runs report, so that the
//! page says it as `operor run` does: the diagnostic messages and the words
//! of a diagnostic's line around them, the lines of the run's events and
//! what the instrument errors mean (docs/daemon/web-ui-pages.md, 8.3.7).
const std = @import("std");
const protocol = @import("protocol");
const files = @import("files.zig");
const diagnostic_messages = @import("../../diagnostic_messages.zon");
const diagnostic_line = @import("../../diagnostic_line.zon");
const TextRenderer = @import("../../executor/TextRenderer.zig");
const InstrumentSession = @import("../../executor/InstrumentSession.zig");

/// The JSON of `/api/info` for operor `version`, run in `cwd`. Owned by the
/// caller.
pub fn json(gpa: std.mem.Allocator, version: []const u8, cwd: []const u8) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    var stringify: std.json.Stringify = .{ .writer = &out.writer };
    try stringify.beginObject();
    try stringify.objectField("version");
    try stringify.write(version);
    try stringify.objectField("protocol");
    try stringify.write(protocol.api.version);
    try stringify.objectField("cwd");
    try stringify.write(cwd);
    try stringify.objectField("panel_suffix");
    try stringify.write(files.panel_suffix);
    try stringify.objectField("diagnostics");
    try writeTexts(&stringify, diagnostic_messages);
    try stringify.objectField("diagnostic_line");
    try writeTexts(&stringify, diagnostic_line);
    try stringify.objectField("messages");
    try writeTexts(&stringify, TextRenderer.messages);
    try stringify.objectField("instrument_errors");
    try writeTexts(&stringify, InstrumentSession.error_descriptions);
    try stringify.endObject();
    return out.toOwnedSlice();
}

/// Writes a table of texts, a struct of string fields, as a JSON object.
fn writeTexts(stringify: *std.json.Stringify, comptime texts: anytype) !void {
    try stringify.beginObject();
    inline for (comptime std.meta.fieldNames(@TypeOf(texts))) |name| {
        try stringify.objectField(name);
        try stringify.write(@as([]const u8, @field(texts, name)));
    }
    try stringify.endObject();
}
