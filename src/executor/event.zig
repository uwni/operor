//! How a run hands its events to whoever renders or forwards them. The event
//! types themselves are part of the operord protocol.
const std = @import("std");
const protocol = @import("protocol");
const diagnostic = @import("../diagnostic.zig");

pub const Status = protocol.event.Status;
pub const Event = protocol.event.Event;
pub const Plan = protocol.event.Plan;
pub const Task = protocol.event.Task;
pub const DryRun = protocol.event.DryRun;
pub const Live = protocol.event.Live;
pub const Warning = protocol.event.Warning;
pub const SetupError = protocol.event.SetupError;
pub const Diagnostic = protocol.event.Diagnostic;
pub const RunError = protocol.event.RunError;
pub const Summary = protocol.event.Summary;
pub const State = protocol.event.State;

/// Receives the events of a run. Built like `std.mem.Allocator`: `ptr` points
/// at the implementation and `vtable` holds its functions.
///
/// Calls are never concurrent: before the run starts and after it has
/// finished they come from the thread that owns the run, in between from the
/// run's event thread.
pub const EventSink = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Handles one event. `event` and everything it references are only
        /// valid during the call; an implementation that keeps the event
        /// must `clone` it.
        emit: *const fn (ctx: *anyopaque, event: *const Event) void,
    };

    pub fn emit(sink: EventSink, event: *const Event) void {
        sink.vtable.emit(sink.ptr, event);
    }

    /// A sink that ignores every event.
    pub const discard: EventSink = .{
        .ptr = undefined,
        .vtable = &.{ .emit = discardEvent },
    };

    fn discardEvent(_: *anyopaque, _: *const Event) void {}
};

/// A `diagnostic.Reporter` that sends every diagnostic to an `EventSink` as a
/// `diagnostic` event.
pub const DiagnosticEvents = struct {
    sink: EventSink,
    /// Recipe the diagnostics belong to.
    file_path: []const u8,

    pub fn reporter(self: *DiagnosticEvents) diagnostic.Reporter {
        return .{ .diagnostics = self, .vtable = &.{ .add = add } };
    }

    fn add(ctx: *anyopaque, item: diagnostic.Diagnostic) error{OutOfMemory}!void {
        const self: *DiagnosticEvents = @ptrCast(@alignCast(ctx));
        self.sink.emit(&.{ .diagnostic = .{ .file_path = self.file_path, .item = item } });
    }
};
