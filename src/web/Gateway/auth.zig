//! Authentication and HTTP header/query helpers for `operor web`.
const std = @import("std");
const protocol = @import("protocol");
const api = @import("../api.zig");
const Gateway = @import("../Gateway.zig");

const Config = protocol.Config;

/// Authenticated identity resolved by the gateway for one request or WebSocket.
/// In zero-config single-token mode both fields are null, letting operord fall
/// back to the Unix socket peer's OS username.
pub const Identity = struct {
    user: ?[]const u8 = null,
    role: ?Config.Role = null,
};

pub fn authenticateHttp(gateway: *const Gateway, request: *const std.http.Server.Request) ?Identity {
    if (trustedHeaderIdentity(gateway, request)) |id| return id;
    const value = header(request, "authorization") orelse return null;
    const prefix = api.auth_scheme;
    if (!std.ascii.startsWithIgnoreCase(value, prefix)) return null;
    return matchToken(gateway, value[prefix.len..]);
}

pub fn authenticateWebSocket(gateway: *const Gateway, request: *const std.http.Server.Request, query: []const u8) ?Identity {
    if (trustedHeaderIdentity(gateway, request)) |id| return id;
    const candidate = queryParam(query, api.params.token) orelse "";
    return matchToken(gateway, candidate);
}

pub fn trustedHeaderIdentity(gateway: *const Gateway, request: *const std.http.Server.Request) ?Identity {
    const hdr_name = gateway.options.trusted_user_header orelse return null;
    const raw = std.mem.trim(u8, header(request, hdr_name) orelse return null, " \t");
    if (!Config.isValidUsername(raw)) return null;
    var role: Config.Role = .user;
    for (gateway.options.users) |u| {
        if (std.mem.eql(u8, u.user, raw)) {
            role = u.role;
            break;
        }
    }
    return .{ .user = raw, .role = role };
}

/// Validates `candidate` against configured `[[web.users]]` tokens (multi-user
/// mode) or the per-launch random token (zero-config mode) in constant time.
pub fn matchToken(gateway: *const Gateway, candidate: []const u8) ?Identity {
    if (gateway.options.users.len > 0) {
        var matched: ?Identity = null;
        for (gateway.options.users) |u| {
            if (timingSafeSliceEql(u.token, candidate)) {
                matched = .{ .user = u.user, .role = u.role };
            }
        }
        return matched;
    }
    if (gateway.options.trusted_user_header != null) return null;
    if (candidate.len != api.token_len) return null;
    if (!std.crypto.timing_safe.eql(api.Token, gateway.token, candidate[0..api.token_len].*)) return null;
    return .{ .user = null, .role = null };
}

fn timingSafeSliceEql(expected: []const u8, candidate: []const u8) bool {
    if (expected.len != candidate.len) return false;
    var diff: u8 = 0;
    for (expected, candidate) |a, b| diff |= a ^ b;
    return diff == 0;
}

pub fn copyUser(buf: *[128]u8, user: []const u8) []const u8 {
    const n = @min(buf.len, user.len);
    @memcpy(buf[0..n], user[0..n]);
    return buf[0..n];
}

pub fn isOwnOrigin(origin: []const u8, host: []const u8, allow_https: bool) bool {
    if (std.mem.startsWith(u8, origin, "http://") and std.mem.eql(u8, origin["http://".len..], host)) return true;
    if (allow_https and std.mem.startsWith(u8, origin, "https://") and std.mem.eql(u8, origin["https://".len..], host)) return true;
    return false;
}

pub fn header(request: *const std.http.Server.Request, name: []const u8) ?[]const u8 {
    var it = request.iterateHeaders();
    while (it.next()) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
    }
    return null;
}

/// The value of parameter `name` in `query`, which starts with '?' or is
/// empty, as it is written: still percent-encoded.
pub fn queryParam(query: []const u8, name: []const u8) ?[]const u8 {
    if (query.len == 0) return null;
    var it = std.mem.splitScalar(u8, query[1..], '&');
    while (it.next()) |pair| {
        const eq = std.mem.indexOfScalar(u8, pair, '=') orelse continue;
        if (std.mem.eql(u8, pair[0..eq], name)) return pair[eq + 1 ..];
    }
    return null;
}

test "query parameters are found by name" {
    try std.testing.expectEqualStrings("abc", queryParam("?token=abc", "token").?);
    try std.testing.expectEqualStrings("2", queryParam("?a=1&token=2", "token").?);
    try std.testing.expectEqual(@as(?[]const u8, null), queryParam("", "token"));
    try std.testing.expectEqual(@as(?[]const u8, null), queryParam("?tokens=1", "token"));
}

test "matchToken authenticates single-token and multi-user modes" {
    const users = [_]Config.WebUser{
        .{ .user = "alice", .token = "alice-secret-token-2026", .role = .admin },
        .{ .user = "bob", .token = "bob-secret-token-2026", .role = .user },
    };
    var multi: Gateway = undefined;
    multi.options = .{
        .assets = &.{},
        .operord = undefined,
        .exe_name = "operor",
        .daemon_exe_name = "operord",
        .version = "test",
        .cwd = "/",
        .users = &users,
    };
    multi.token = @splat('a');

    const alice = matchToken(&multi, "alice-secret-token-2026").?;
    try std.testing.expectEqualStrings("alice", alice.user.?);
    try std.testing.expectEqual(Config.Role.admin, alice.role.?);
    const bob = matchToken(&multi, "bob-secret-token-2026").?;
    try std.testing.expectEqualStrings("bob", bob.user.?);
    try std.testing.expectEqual(Config.Role.user, bob.role.?);
    // Random fallback token is NOT accepted when multi-user tokens are configured.
    try std.testing.expect(matchToken(&multi, &multi.token) == null);
    try std.testing.expect(matchToken(&multi, "wrong-token-00000000") == null);

    // Zero-config single-token mode returns anonymous (delegates to OS peer).
    multi.options.users = &.{};
    const single = matchToken(&multi, &multi.token).?;
    try std.testing.expect(single.user == null and single.role == null);
    try std.testing.expect(matchToken(&multi, "alice-secret-token-2026") == null);
}
