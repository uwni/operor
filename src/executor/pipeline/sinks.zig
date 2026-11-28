const std = @import("std");
const event = @import("../event.zig");
const frame_mod = @import("frame.zig");

/// Hands copies of events from the threads of a run to its event thread.
///
/// The sampler, monitor and frame-consumer threads push events; the
/// pipeline's event thread takes them and passes them to the run's sink.
/// Pushing never waits for the consumer: when the queue is full the event is
/// dropped and counted.
pub const EventQueue = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    buffer: []event.Event,
    queue: std.Io.Queue(event.Event),
    /// Events that were not queued because the queue was full or copying failed.
    dropped: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator, io: std.Io, capacity: usize) !EventQueue {
        const buffer = try allocator.alloc(event.Event, capacity);
        return .{
            .allocator = allocator,
            .io = io,
            .buffer = buffer,
            .queue = .init(buffer),
        };
    }

    /// Frees the queue and the events still in it.
    pub fn deinit(self: *EventQueue) void {
        self.close();
        while (self.pop()) |ev| {
            var owned = ev;
            owned.deinit(self.allocator);
        }
        self.allocator.free(self.buffer);
    }

    /// Queues a copy of `ev`. Safe to call from any thread.
    pub fn push(self: *EventQueue, ev: event.Event) void {
        var owned = ev.clone(self.allocator) catch {
            _ = self.dropped.fetchAdd(1, .monotonic);
            return;
        };
        const queued = self.queue.putUncancelable(self.io, &.{owned}, 0) catch 0;
        if (queued == 0) {
            owned.deinit(self.allocator);
            _ = self.dropped.fetchAdd(1, .monotonic);
        }
    }

    /// Waits for the next event, which the caller then owns. Returns null
    /// once the queue is closed and empty.
    pub fn pop(self: *EventQueue) ?event.Event {
        return self.queue.getOneUncancelable(self.io) catch |err| switch (err) {
            error.Closed => null,
        };
    }

    /// Ends the queue: later pushes are dropped, and `pop` returns null once
    /// the queued events are taken.
    pub fn close(self: *EventQueue) void {
        self.queue.close(self.io);
    }

    pub fn droppedCount(self: *const EventQueue) u64 {
        return self.dropped.load(.monotonic);
    }
};

/// Writes frames as CSV rows to the run's data file.
pub const FileSink = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    frame_columns: []const []const u8,
    scratch: std.Io.Writer.Allocating,

    /// Creates the file at `path`, and the directories it is in, and writes
    /// the header. A file that exists already is never overwritten: that is
    /// `error.PathAlreadyExists`.
    pub fn init(allocator: std.mem.Allocator, io: std.Io, path: []const u8, frame_columns: []const []const u8) !FileSink {
        const columns_copy = try allocator.dupe([]const u8, frame_columns);
        errdefer allocator.free(columns_copy);

        const cwd = std.Io.Dir.cwd();
        if (std.Io.Dir.path.dirname(path)) |dir| try cwd.createDirPath(io, dir);
        var sink = FileSink{
            .allocator = allocator,
            .io = io,
            .file = try cwd.createFile(io, path, .{ .exclusive = true }),
            .frame_columns = columns_copy,
            .scratch = .init(allocator),
        };
        errdefer {
            sink.scratch.deinit();
            sink.file.close(io);
        }

        try sink.writeHeader();
        return sink;
    }

    pub fn deinit(self: *FileSink) void {
        self.scratch.deinit();
        self.allocator.free(self.frame_columns);
        self.file.close(self.io);
    }

    pub fn writeFrame(self: *FileSink, frame: *const frame_mod.Frame) !void {
        var io_buffer: [4096]u8 = undefined;
        var file_writer = self.file.writerStreaming(self.io, &io_buffer);
        const writer = &file_writer.interface;

        var first = true;
        for (0..self.frame_columns.len) |col| {
            if (!first) try writer.writeByte(',');
            first = false;
            if (frame.getColumn(col)) |value| {
                const formatted = try frame_mod.Frame.text(&self.scratch, value);
                try writeCsvField(writer, formatted);
            }
        }
        try writer.writeByte('\n');
        try file_writer.interface.flush();
    }

    fn writeHeader(self: *FileSink) !void {
        var io_buffer: [1024]u8 = undefined;
        var file_writer = self.file.writerStreaming(self.io, &io_buffer);
        const writer = &file_writer.interface;

        var first = true;
        for (self.frame_columns) |column_name| {
            if (!first) try writer.writeByte(',');
            first = false;
            try writeCsvField(writer, column_name);
        }
        try writer.writeByte('\n');
        try file_writer.interface.flush();
    }
};

pub fn writeCsvField(writer: anytype, field: []const u8) !void {
    try writer.writeByte('"');
    for (field) |byte| {
        if (byte == '"') {
            try writer.writeAll("\"\"");
        } else {
            try writer.writeByte(byte);
        }
    }
    try writer.writeByte('"');
}

test "file sink writes one frame row with all saved fields" {
    const gpa = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", gpa);
    defer gpa.free(dir_path);
    const sink_path = try std.Io.Dir.path.join(gpa, &[_][]const u8{ dir_path, "samples.csv" });
    defer gpa.free(sink_path);

    const columns = [_][]const u8{ "voltage", "current" };
    var sink: FileSink = try .init(gpa, std.testing.io, sink_path, &columns);
    defer sink.deinit();

    const values = try gpa.alloc(?frame_mod.Value, 2);
    values[0] = .{ .float = 1.23 };
    values[1] = .{ .float = 0.45 };

    var frame = frame_mod.Frame{
        .values = values,
    };
    defer frame.deinit(gpa);

    try sink.writeFrame(&frame);

    const file_data = try tmp.dir.readFileAlloc(std.testing.io, "samples.csv", gpa, .limited(8 * 1024));
    defer gpa.free(file_data);

    try std.testing.expectEqualStrings(
        "\"voltage\",\"current\"\n\"1.23\",\"0.45\"\n",
        file_data,
    );
}

test "file sink creates the directories of its file and never overwrites one" {
    const gpa = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", gpa);
    defer gpa.free(dir_path);
    const sink_path = try std.Io.Dir.path.join(gpa, &.{ dir_path, "data", "sweep", "samples.csv" });
    defer gpa.free(sink_path);

    const columns = [_][]const u8{"voltage"};
    var sink: FileSink = try .init(gpa, std.testing.io, sink_path, &columns);
    sink.deinit();
    try std.testing.expectError(error.PathAlreadyExists, FileSink.init(gpa, std.testing.io, sink_path, &columns));

    const file_data = try tmp.dir.readFileAlloc(std.testing.io, "data/sweep/samples.csv", gpa, .limited(1024));
    defer gpa.free(file_data);
    try std.testing.expectEqualStrings("\"voltage\"\n", file_data);
}

test "file sink leaves unrelated frame columns blank" {
    const gpa = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", gpa);
    defer gpa.free(dir_path);
    const sink_path = try std.Io.Dir.path.join(gpa, &[_][]const u8{ dir_path, "partial.csv" });
    defer gpa.free(sink_path);

    const columns = [_][]const u8{ "voltage", "current" };
    var sink: FileSink = try .init(gpa, std.testing.io, sink_path, &columns);
    defer sink.deinit();

    const values = try gpa.alloc(?frame_mod.Value, 2);
    values[0] = .{ .float = 1.23 };
    values[1] = null;

    var frame = frame_mod.Frame{
        .values = values,
    };
    defer frame.deinit(gpa);

    try sink.writeFrame(&frame);

    const file_data = try tmp.dir.readFileAlloc(std.testing.io, "partial.csv", gpa, .limited(8 * 1024));
    defer gpa.free(file_data);

    try std.testing.expectEqualStrings(
        "\"voltage\",\"current\"\n\"1.23\",\n",
        file_data,
    );
}

test "file sink escapes csv quotes commas and newlines in frame values" {
    const gpa = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", gpa);
    defer gpa.free(dir_path);
    const sink_path = try std.Io.Dir.path.join(gpa, &[_][]const u8{ dir_path, "escaped.csv" });
    defer gpa.free(sink_path);

    const columns = [_][]const u8{"reading"};
    var sink: FileSink = try .init(gpa, std.testing.io, sink_path, &columns);
    defer sink.deinit();

    const values = try gpa.alloc(?frame_mod.Value, 1);
    values[0] = try (frame_mod.Value{ .string = .borrow("1,\"2\"\n3") }).dupe(gpa);

    var frame = frame_mod.Frame{
        .values = values,
    };
    defer frame.deinit(gpa);

    try sink.writeFrame(&frame);

    const file_data = try tmp.dir.readFileAlloc(std.testing.io, "escaped.csv", gpa, .limited(8 * 1024));
    defer gpa.free(file_data);

    try std.testing.expect(std.mem.containsAtLeast(u8, file_data, 1, "\"1,\"\"2\"\"\n3\""));
}

test "event queue accepts concurrent producers" {
    const gpa = std.testing.allocator;
    var queue: EventQueue = try .init(gpa, std.testing.io, 4096);
    defer queue.deinit();

    const producer_count = 4;
    const events_per_producer = 500;
    var threads: [producer_count]std.Thread = undefined;
    for (&threads, 0..) |*thread, producer| {
        thread.* = try std.Thread.spawn(.{}, pushTaskEvents, .{ &queue, producer, events_per_producer });
    }
    for (threads) |thread| thread.join();
    queue.close();

    var seen: usize = 0;
    while (queue.pop()) |popped| {
        var ev = popped;
        defer ev.deinit(gpa);
        try std.testing.expect(ev == .task);
        seen += 1;
    }
    try std.testing.expectEqual(@as(usize, producer_count * events_per_producer), seen);
    try std.testing.expectEqual(@as(u64, 0), queue.droppedCount());
}

test "event queue drops events when full" {
    const gpa = std.testing.allocator;
    var queue: EventQueue = try .init(gpa, std.testing.io, 2);
    defer queue.deinit();

    pushTaskEvents(&queue, 0, 3);
    try std.testing.expectEqual(@as(u64, 1), queue.droppedCount());
}

fn pushTaskEvents(queue: *EventQueue, producer: usize, count: usize) void {
    for (0..count) |i| queue.push(.{ .task = .{ .index = producer * count + i, .name = "task" } });
}
