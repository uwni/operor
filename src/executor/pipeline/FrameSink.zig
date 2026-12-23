//! Abstract frame sink interface plugged into `pipeline.Runtime`.
//!
//! Storage backends (such as SQLite in `src/store/sqlite/Writer.zig`)
//! implement this vtable without coupling `executor/pipeline` to any database
//! driver.
const FrameSink = @This();

const frame_mod = @import("frame.zig");
const sinks = @import("sinks.zig");

pub const Frame = frame_mod.Frame;
pub const EventQueue = sinks.EventQueue;

/// Why an external sink asks the run to stop scheduling new work.
pub const StopReason = enum(u8) {
    /// The sink's internal queue filled up.
    buffer_full,
    /// A permanent write failure ended writing.
    write_failed,
};

ptr: *anyopaque,
vtable: *const VTable,

pub const VTable = struct {
    /// Starts any background writer; `events` stays open until `finish` returns.
    start: *const fn (ptr: *anyopaque, events: *EventQueue) anyerror!void,
    /// Connect to the queue budget before the consumer starts.
    attach: ?*const fn (*anyopaque, *@import("FrameBuffer.zig"), @import("FrameBuffer.zig").Policy) void = null,
    gap: ?*const fn (*anyopaque, @import("FrameBuffer.zig").Gap) void = null,
    tick: ?*const fn (*anyopaque) void = null,
    /// Valid for this call. Retain with the run allocator to keep an immutable
    /// snapshot, or clone to transfer to a different allocator.
    push: *const fn (ptr: *anyopaque, frame: *const Frame) void,
    /// Non-null when the run should stop producing frames. Thread-safe.
    shouldStop: *const fn (ptr: *const anyopaque) ?StopReason,
    /// Flushes remaining frames after the last `push` and returns whether every
    /// frame was persisted. Any final error event is pushed to `events` before
    /// returning false.
    finish: *const fn (ptr: *anyopaque) bool,
    /// Releases the sink and its resources. Called after `finish` (or if
    /// `start` was never called).
    destroy: *const fn (ptr: *anyopaque) void,
};

pub fn start(self: FrameSink, events: *EventQueue) anyerror!void {
    return self.vtable.start(self.ptr, events);
}

pub fn push(self: FrameSink, frame: *const Frame) void {
    self.vtable.push(self.ptr, frame);
}

pub fn shouldStop(self: FrameSink) ?StopReason {
    return self.vtable.shouldStop(self.ptr);
}

pub fn finish(self: FrameSink) bool {
    return self.vtable.finish(self.ptr);
}

pub fn destroy(self: FrameSink) void {
    self.vtable.destroy(self.ptr);
}
