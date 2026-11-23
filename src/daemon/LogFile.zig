//! operord's log file (docs/daemon/process.md, section 6.5): one line per
//! message, starting with the time in UTC. When the file would grow beyond
//! `max_size`, it is renamed to `operord.log.1`, replacing the previous one,
//! and a new file is started.
const LogFile = @This();

const std = @import("std");
const protocol = @import("protocol");

const file_name = protocol.paths.log_name;
pub const old_name = file_name ++ ".1";
pub const default_max_size = 10 * 1024 * 1024;

io: std.Io,
dir: std.Io.Dir,
file: std.Io.File,
size: u64,
max_size: u64 = default_max_size,
/// Also write every line to stderr, for an operord that runs in a terminal.
echo: bool = false,
mutex: std.Io.Mutex = .init,

/// Opens the log in `dir_path`, creating the directory if needed. New lines
/// are added to the end of the existing file.
pub fn open(io: std.Io, dir_path: []const u8) !LogFile {
    const dir = try std.Io.Dir.cwd().createDirPathOpen(io, dir_path, .{});
    errdefer dir.close(io);
    const file = try dir.createFile(io, file_name, .{ .truncate = false });
    errdefer file.close(io);
    return .{ .io = io, .dir = dir, .file = file, .size = try file.length(io) };
}

pub fn close(log_file: *LogFile) void {
    log_file.file.close(log_file.io);
    log_file.dir.close(log_file.io);
    log_file.* = undefined;
}

/// Writes a message the way `std.log` functions do. Never fails: a message
/// that cannot be written is lost.
pub fn log(
    log_file: *LogFile,
    comptime level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    const io = log_file.io;
    // Like `std.log.defaultLog`, logging must not take a pending cancelation.
    const protection = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(protection);

    var buffer: [2048]u8 = undefined;
    const line = formatLine(&buffer, std.Io.Clock.real.now(io).toMilliseconds(), level, scope, format, args);
    log_file.mutex.lockUncancelable(io);
    defer log_file.mutex.unlock(io);
    log_file.append(line);
    if (log_file.echo) std.debug.print("{s}", .{line});
}

/// Formats one line into `buffer`, cutting off what does not fit.
fn formatLine(
    buffer: []u8,
    now: i64,
    comptime level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) []const u8 {
    // Leaves room for the newline.
    var w: std.Io.Writer = .fixed(buffer[0 .. buffer.len - 1]);
    const t: protocol.Utc = .fromMilliseconds(now);
    const prefix = comptime level.asText() ++ if (scope == .default) ": " else "(" ++ @tagName(scope) ++ "): ";
    w.print("{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>3}Z " ++ prefix ++ format, .{
        t.year, t.month, t.day, t.hour, t.minute, t.second, t.millisecond,
    } ++ args) catch {};
    const len = w.buffered().len;
    buffer[len] = '\n';
    return buffer[0 .. len + 1];
}

fn append(log_file: *LogFile, line: []const u8) void {
    if (log_file.size > 0 and log_file.size + line.len > log_file.max_size) log_file.rotate() catch {};
    log_file.file.writePositionalAll(log_file.io, line, log_file.size) catch return;
    log_file.size += line.len;
}

fn rotate(log_file: *LogFile) !void {
    const io = log_file.io;
    try log_file.dir.rename(file_name, log_file.dir, old_name, io);
    const file = try log_file.dir.createFile(io, file_name, .{});
    log_file.file.close(io);
    log_file.file = file;
    log_file.size = 0;
}

test "lines carry the time, and a full log is moved aside" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir_path);

    var log_file: LogFile = try .open(io, dir_path);
    defer log_file.close();
    log_file.max_size = 100;
    log_file.log(.info, .default, "run {s} started", .{"r1"});
    log_file.log(.warn, .operord, "{d} runs", .{2});

    var buffer: [256]u8 = undefined;
    var text = try tmp.dir.readFile(io, file_name, &buffer);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, text, "\n"));
    try std.testing.expect(std.mem.endsWith(u8, text[0 .. std.mem.findScalar(u8, text, '\n').? + 1], "Z info: run r1 started\n"));
    try std.testing.expect(std.mem.endsWith(u8, text, "Z warning(operord): 2 runs\n"));

    // The third line would make the file longer than 100 bytes.
    log_file.log(.info, .default, "third", .{});
    text = try tmp.dir.readFile(io, file_name, &buffer);
    try std.testing.expect(std.mem.endsWith(u8, text, "Z info: third\n"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, text, "\n"));
    text = try tmp.dir.readFile(io, old_name, &buffer);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, text, "\n"));
}
