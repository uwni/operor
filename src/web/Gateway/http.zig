//! Shared HTTP response helpers and security headers for `Gateway` endpoints.
const std = @import("std");

pub const text_type: std.http.Header = .{ .name = "content-type", .value = "text/plain; charset=utf-8" };
pub const json_type: std.http.Header = .{ .name = "content-type", .value = "application/json" };
pub const no_store: std.http.Header = .{ .name = "cache-control", .value = "no-store" };
pub const no_cache: std.http.Header = .{ .name = "cache-control", .value = "no-cache" };
pub const no_sniff: std.http.Header = .{ .name = "x-content-type-options", .value = "nosniff" };

pub fn isRead(method: std.http.Method) bool {
    return method == .GET or method == .HEAD;
}

pub fn respondJson(request: *std.http.Server.Request, json: []const u8) !bool {
    try request.respond(json, .{
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ json_type, no_store, no_sniff },
    });
    return request.head.keep_alive;
}

pub fn respondMethodNotAllowed(request: *std.http.Server.Request, allow: []const u8) !bool {
    try request.respond("method not allowed\n", .{
        .status = .method_not_allowed,
        .keep_alive = request.head.keep_alive,
        .extra_headers = &.{ .{ .name = "allow", .value = allow }, text_type, no_store, no_sniff },
    });
    return request.head.keep_alive;
}

pub fn respondText(request: *std.http.Server.Request, status: std.http.Status, text: []const u8) !bool {
    var body_buffer: [512]u8 = undefined;
    const body = std.mem.print(&body_buffer, "{s}\n", .{text}) catch text;
    try request.respond(body, .{
        .status = status,
        .keep_alive = false,
        .extra_headers = &.{ text_type, no_store, no_sniff },
    });
    return false;
}
