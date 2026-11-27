//! A point in time as a UTC calendar date and time of day. The protocol sends
//! times as milliseconds since the Unix epoch; this is how operord and its
//! clients show them.
const Utc = @This();

const std = @import("std");
const epoch = std.time.epoch;

year: u16,
/// 1 to 12.
month: u8,
/// 1 to 31.
day: u8,
hour: u8,
minute: u8,
second: u8,
millisecond: u16,

pub fn fromMilliseconds(ms: i64) Utc {
    const seconds: epoch.EpochSeconds = .{ .secs = @intCast(@divFloor(ms, std.time.ms_per_s)) };
    const year_day = seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = seconds.getDaySeconds();
    return .{
        .year = year_day.year,
        .month = month_day.month.numeric(),
        .day = month_day.day_index + 1,
        .hour = day_seconds.getHoursIntoDay(),
        .minute = day_seconds.getMinutesIntoHour(),
        .second = day_seconds.getSecondsIntoMinute(),
        .millisecond = @intCast(@mod(ms, std.time.ms_per_s)),
    };
}

/// Writes the time as "2026-11-18 15:30:12 UTC".
pub fn format(t: Utc, w: *std.Io.Writer) std.Io.Writer.Error!void {
    try w.print("{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2} UTC", .{ t.year, t.month, t.day, t.hour, t.minute, t.second });
}

/// Length of a run ID produced by `formatRunId` / `generateRunId`:
/// `YYYYMMDD_HHMMSS_mmm_xxxx` (24 ASCII characters).
pub const run_id_len = 24;

/// Writes the time as "20261118-153012", for `std.fmt.alt(t, .formatCompact)`.
pub fn formatCompact(t: Utc, w: *std.Io.Writer) std.Io.Writer.Error!void {
    try w.print("{d:0>4}{d:0>2}{d:0>2}-{d:0>2}{d:0>2}{d:0>2}", .{ t.year, t.month, t.day, t.hour, t.minute, t.second });
}

/// Writes the time as "20261118_153012_345", the prefix of a run ID.
pub fn formatRunStamp(t: Utc, w: *std.Io.Writer) std.Io.Writer.Error!void {
    try w.print("{d:0>4}{d:0>2}{d:0>2}_{d:0>2}{d:0>2}{d:0>2}_{d:0>3}", .{
        t.year, t.month, t.day, t.hour, t.minute, t.second, t.millisecond,
    });
}

/// Formats a 24-character UTC timestamped run ID (`YYYYMMDD_HHMMSS_mmm_xxxx`)
/// from milliseconds since the Unix epoch and 2 random bytes. Safe for
/// filenames, URLs, and unquoted PostgreSQL table names (`r_<id>`).
pub fn formatRunId(created_at_ms: i64, random_bytes: [2]u8, buf: *[run_id_len]u8) []const u8 {
    const t: Utc = .fromMilliseconds(created_at_ms);
    const suffix = std.fmt.bytesToHex(random_bytes, .lower);
    return std.fmt.bufPrint(buf, "{f}_{s}", .{ std.fmt.alt(t, .formatRunStamp), &suffix }) catch unreachable;
}

/// Generates a new 24-character run ID using secure random bytes for the
/// 4-hex-digit suffix.
pub fn generateRunId(io: std.Io, created_at_ms: i64, buf: *[run_id_len]u8) ![]const u8 {
    var random_bytes: [2]u8 = undefined;
    try io.randomSecure(&random_bytes);
    return formatRunId(created_at_ms, random_bytes, buf);
}

test "times are split into UTC date and time of day" {
    // 2026-11-18 15:30:12.345 UTC
    const t: Utc = .fromMilliseconds(1_795_015_812_345);
    try std.testing.expectEqual(Utc{
        .year = 2026,
        .month = 11,
        .day = 18,
        .hour = 15,
        .minute = 30,
        .second = 12,
        .millisecond = 345,
    }, t);
    var buffer: [32]u8 = undefined;
    try std.testing.expectEqualStrings("2026-11-18 15:30:12 UTC", try std.mem.print(&buffer, "{f}", .{t}));
    try std.testing.expectEqualStrings("20261118-153012", try std.mem.print(&buffer, "{f}", .{std.fmt.alt(t, .formatCompact)}));
    try std.testing.expectEqualStrings("20261118_153012_345", try std.mem.print(&buffer, "{f}", .{std.fmt.alt(t, .formatRunStamp)}));

    var id_buf: [run_id_len]u8 = undefined;
    const id = formatRunId(1_795_015_812_345, .{ 0xa4, 0xf9 }, &id_buf);
    try std.testing.expectEqualStrings("20261118_153012_345_a4f9", id);
    try std.testing.expectEqual(@as(usize, run_id_len), id.len);
}

test "generated run IDs have timestamp prefix and 4 lowercase hex digits" {
    var id_buf: [run_id_len]u8 = undefined;
    const id = try generateRunId(std.testing.io, 1_795_015_812_345, &id_buf);
    try std.testing.expectEqual(@as(usize, run_id_len), id.len);
    try std.testing.expect(std.mem.startsWith(u8, id, "20261118_153012_345_"));
    for (id[20..]) |c| try std.testing.expect((c >= '0' and c <= '9') or (c >= 'a' and c <= 'f'));
}
