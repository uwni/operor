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

/// Writes the time as "20261118-153012", as run IDs begin, for
/// `std.fmt.alt(t, .formatCompact)`.
pub fn formatCompact(t: Utc, w: *std.Io.Writer) std.Io.Writer.Error!void {
    try w.print("{d:0>4}{d:0>2}{d:0>2}-{d:0>2}{d:0>2}{d:0>2}", .{ t.year, t.month, t.day, t.hour, t.minute, t.second });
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
}
