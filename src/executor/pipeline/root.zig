const std = @import("std");
const config = @import("config.zig");
const runtime = @import("runtime.zig");
const frame_mod = @import("frame.zig");
const sinks = @import("sinks.zig");
const hub = @import("hub.zig");

pub const FrameSink = @import("FrameSink.zig");
pub const EventQueue = sinks.EventQueue;
pub const resolveConfig = config.resolveConfig;
pub const emitBufferSizeNotice = config.emitBufferSizeNotice;

pub const monitor_interval_ns = runtime.monitor_interval_ns;
pub const MonitorState = runtime.MonitorState;
pub const usagePercent = runtime.usagePercent;
pub const Frame = frame_mod.Frame;
pub const Value = frame_mod.Value;
pub const Subscription = hub.Subscription;
pub const default_subscription_buffer_size = hub.default_subscription_buffer_size;

pub const Runtime = runtime.Runtime;

test {
    std.testing.refAllDecls(@This());
    _ = @import("frame.zig");
    _ = @import("FrameBuffer.zig");
    _ = @import("Backlog.zig");
    _ = @import("hub.zig");
    _ = @import("ring_buffer.zig");
    _ = @import("sinks.zig");
    // The server of `pipeline.api_port`, which `Runtime` starts.
    _ = @import("../../api/server.zig");
}
