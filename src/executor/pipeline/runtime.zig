const std = @import("std");
const config_mod = @import("config.zig");
const sinks = @import("sinks.zig");
const frame_mod = @import("frame.zig");
const FrameSink = @import("FrameSink.zig");
const hub_mod = @import("hub.zig");
const event = @import("../event.zig");
const api_server_mod = @import("../../api/server.zig");

const idle_sleep_ns: u64 = 100 * std.time.ns_per_us;
const min_event_queue_capacity: usize = 256;

pub const monitor_interval_ns: u64 = 250 * std.time.ns_per_ms;

pub const MonitorState = struct {
    high_usage_active: bool = false,
    last_overflow_warned: u64 = 0,
};

pub fn usagePercent(used: usize, capacity: usize) u8 {
    if (capacity == 0) return 0;
    return @intCast((used * 100) / capacity);
}

/// Moves frames from the sampler to the sinks, and events from every thread
/// of the run to the run's event sink, without blocking the sampler.
pub const Runtime = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    config: config_mod.ResolvedConfig,
    /// Receives the run's events; called from the event thread while the
    /// pipeline runs and from `finish` afterwards.
    sink: event.EventSink,
    events: sinks.EventQueue,
    frame_queue: frame_mod.FrameQueue,
    frame_producer_done: std.atomic.Value(bool) = .init(false),
    consumer_thread: ?std.Thread = null,
    event_thread: ?std.Thread = null,
    worker_error: ?anyerror = null,
    file_sink: ?sinks.FileSink = null,
    extra_sink: ?FrameSink = null,
    extra_sink_failed: bool = false,
    extra_sink_stop_reported: std.atomic.Value(bool) = .init(false),
    /// Present when frames can be subscribed to.
    hub: ?*hub_mod.Hub = null,
    api_server: ?*api_server_mod.ApiServer = null,

    /// Sets the pipeline up. A data file (`config.file_path`) that exists or
    /// cannot be created is reported to `sink` as a `setup_error` event,
    /// followed by `error.Diagnosed`. If `config.extra_sink` is set, `Runtime`
    /// takes ownership of it only when `init` succeeds.
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        config: config_mod.ResolvedConfig,
        frame_columns: []const []const u8,
        sink: event.EventSink,
    ) !Runtime {
        var events: sinks.EventQueue = try .init(allocator, io, eventQueueCapacity(config.buffer_size));
        errdefer events.deinit();

        var frame_queue = try frame_mod.FrameQueue.init(allocator, config.buffer_size);
        errdefer frame_queue.deinit();

        var runtime = Runtime{
            .allocator = allocator,
            .io = io,
            .config = config,
            .sink = sink,
            .events = events,
            .frame_queue = frame_queue,
        };

        if (config.frame_subscriptions or config.api_port != null) {
            runtime.hub = try hub_mod.Hub.create(allocator, io, config.buffer_size);
        }
        errdefer if (runtime.hub) |hub| hub.destroy();

        if (config.api_port) |port| {
            runtime.api_server = try api_server_mod.ApiServer.init(allocator, io, config.api_host, port, runtime.hub.?, frame_columns);
        }
        errdefer if (runtime.api_server) |srv| srv.deinit();

        // Last, so that a pipeline that cannot be set up leaves no file
        // behind that the next run would refuse to overwrite.
        if (config.file_path) |path| {
            runtime.file_sink = sinks.FileSink.init(allocator, io, path, frame_columns) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                sink.emit(&.{ .setup_error = if (err == error.PathAlreadyExists)
                    .{ .data_file_exists = .{ .path = path } }
                else
                    .{ .data_file = .{ .path = path, .err = @errorName(err) } } });
                return error.Diagnosed;
            };
        }
        runtime.extra_sink = config.extra_sink;
        return runtime;
    }

    pub fn deinit(self: *Runtime) void {
        std.debug.assert(self.consumer_thread == null and self.event_thread == null);
        // The server's connections use the hub, so it goes first.
        if (self.api_server) |srv| srv.deinit();
        if (self.hub) |hub| hub.destroy();
        if (self.extra_sink) |extra| extra.destroy();
        if (self.file_sink) |*file_sink| file_sink.deinit();
        self.frame_queue.deinit();
        self.events.deinit();
    }

    pub fn start(self: *Runtime) !void {
        if (self.hub) |hub| try hub.start();
        errdefer if (self.hub) |hub| hub.stopAndJoin();
        if (self.api_server) |srv| try srv.start();
        if (self.extra_sink) |extra| try extra.start(&self.events);
        errdefer if (self.extra_sink) |extra| {
            _ = extra.finish();
        };
        self.consumer_thread = try std.Thread.spawn(.{}, workerMain, .{self});
        errdefer {
            self.frame_producer_done.store(true, .release);
            self.consumer_thread.?.join();
            self.consumer_thread = null;
        }
        self.event_thread = try std.Thread.spawn(.{}, eventThreadMain, .{self});
    }

    /// Queues an event for the sink. Safe to call from any thread between
    /// `start` and `finish`.
    pub fn emit(self: *Runtime, ev: event.Event) void {
        self.events.push(ev);
    }

    /// True when an external sink asked the run to stop scheduling new work.
    /// Emits `.database_buffer_full` at most once when the reason is a full buffer.
    pub fn shouldStop(self: *Runtime) bool {
        const extra = self.extra_sink orelse return false;
        const reason = extra.shouldStop() orelse return false;
        if (reason == .buffer_full and !self.extra_sink_stop_reported.swap(true, .acq_rel)) {
            self.emit(.{ .warning = .database_buffer_full });
        }
        return true;
    }

    /// Hands a frame to the consumer thread. Returns false, after freeing the
    /// frame, when the frame buffer is full or an external sink asked to stop.
    pub fn publish(self: *Runtime, frame: *frame_mod.Frame) bool {
        if (self.shouldStop()) {
            frame.deinit(self.allocator);
            return false;
        }
        self.frame_queue.push(frame) catch |err| switch (err) {
            error.BufferOverflow => {
                frame.deinit(self.allocator);
                self.emit(.{ .warning = .frame_buffer_full });
                return false;
            },
        };
        return true;
    }

    pub fn emitWarnings(self: *Runtime, state: *MonitorState) void {
        const usage_percent = usagePercent(self.frame_queue.usage(), self.frame_queue.capacity);
        if (usage_percent >= self.config.warn_usage_percent) {
            if (!state.high_usage_active) {
                self.emit(.{ .warning = .{ .buffer_usage_high = .{ .percent = usage_percent } } });
                state.high_usage_active = true;
            }
        } else if (usage_percent + 10 < self.config.warn_usage_percent) {
            state.high_usage_active = false;
        }

        const overflows = self.frame_queue.overflowCount();
        if (overflows > state.last_overflow_warned) {
            self.emit(.{ .warning = .{ .frame_buffer_overflows = .{ .count = overflows } } });
            state.last_overflow_warned = overflows;
        }
    }

    /// Shuts the pipeline down after the sampler stopped producing: drains the
    /// remaining frames and events, then emits the summary. The sink receives
    /// nothing from the pipeline after this returns.
    pub fn finish(self: *Runtime, monitor: *MonitorState) void {
        self.frame_producer_done.store(true, .release);
        self.emitWarnings(monitor);
        if (self.consumer_thread) |thread| {
            thread.join();
            self.consumer_thread = null;
        }
        // The consumer is done; flush external sink before closing events so
        // any final write-failure event reaches the event thread.
        if (self.extra_sink) |extra| {
            if (!extra.finish()) self.extra_sink_failed = true;
        }
        // Let the hub deliver the remaining frames and exit.
        if (self.hub) |hub| hub.stopAndJoin();

        const capacity = self.frame_queue.capacity;
        const max_usage = self.frame_queue.highWatermark();
        const current_usage = self.frame_queue.usage();
        const summary: event.Summary = .{
            .buffer_capacity = capacity,
            .max_buffer_usage = max_usage,
            .current_buffer_usage = current_usage,
            .frame_buffer_overflows = self.frame_queue.overflowCount(),
            .max_usage_percent = usagePercent(max_usage, capacity),
            .current_usage_percent = usagePercent(current_usage, capacity),
        };

        self.events.close();
        if (self.event_thread) |thread| {
            thread.join();
            self.event_thread = null;
        }

        // The event thread is gone, so the last events go to the sink directly.
        self.sink.emit(&.{ .summary = summary });
        const dropped = self.events.droppedCount();
        if (dropped > 0) {
            self.sink.emit(&.{ .warning = .{ .dropped_events = .{ .count = dropped } } });
        }
    }

    /// Subscribes to the frames the run produces from now on. Fails with
    /// `error.FrameSubscriptionsDisabled` unless the run was configured for it.
    pub fn subscribeFrames(self: *Runtime, buffer_size: usize) !*hub_mod.Subscription {
        const hub = self.hub orelse return error.FrameSubscriptionsDisabled;
        return hub.subscribe(buffer_size);
    }

    pub fn unsubscribeFrames(self: *Runtime, subscription: *hub_mod.Subscription) void {
        self.hub.?.unsubscribe(subscription);
    }

    pub fn workerResult(self: *const Runtime) ?anyerror {
        return self.worker_error orelse if (self.extra_sink_failed) error.DatabaseWriteFailed else null;
    }

    fn workerMain(self: *Runtime) void {
        self.runWorker() catch |err| {
            self.worker_error = err;
        };
    }

    fn runWorker(self: *Runtime) !void {
        var frame: frame_mod.Frame = .{};
        while (true) {
            if (self.frame_queue.pop(&frame)) {
                defer frame.deinit(self.allocator);
                try self.processFrame(&frame);
                continue;
            }

            if (self.frame_producer_done.load(.acquire)) break;
            self.io.sleep(.fromNanoseconds(idle_sleep_ns), .awake) catch break;
        }

        while (self.frame_queue.pop(&frame)) {
            defer frame.deinit(self.allocator);
            try self.processFrame(&frame);
        }
    }

    fn eventThreadMain(self: *Runtime) void {
        while (self.events.pop()) |popped| {
            var ev = popped;
            self.sink.emit(&ev);
            ev.deinit(self.allocator);
        }
    }

    fn processFrame(self: *Runtime, frame: *const frame_mod.Frame) !void {
        try self.writeFileSink(frame);
        if (self.extra_sink) |extra| extra.push(frame);
        if (self.hub) |hub| hub.push(frame);
    }

    fn writeFileSink(self: *Runtime, frame: *const frame_mod.Frame) !void {
        if (self.file_sink) |*file_sink| {
            file_sink.writeFrame(frame) catch |err| {
                self.emit(.{ .run_error = .{ .file_sink_write_failed = .{ .err = @errorName(err) } } });
                return error.FileSinkFailed;
            };
        }
    }
};

fn eventQueueCapacity(frame_buffer_size: usize) usize {
    return @max(frame_buffer_size, min_event_queue_capacity);
}
