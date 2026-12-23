const session = @import("../session.zig");
const event = @import("../event.zig");
const recipe_compiled = @import("../../recipe/compiled.zig");
const FrameSink = @import("FrameSink.zig");

/// Fully resolved runtime configuration for the sampling pipeline.
pub const ResolvedConfig = struct {
    limit: usize = 128 << 20,
    global_limit: usize = 512 << 20,
    overflow: @import("protocol").Config.Overflow = .drop_newest,
    disk_full: @import("protocol").Config.DiskFull = .retry,
    buffer_size: usize,
    row_hint: usize = 0,
    warn_usage_percent: u8,
    file_path: ?[]const u8 = null,
    api_host: []const u8 = "127.0.0.1",
    api_port: ?u16 = null,
    /// Whether frames can be subscribed to even without `api_port`.
    frame_subscriptions: bool = false,
    /// Optional external frame sink (for example SQLite), owned by `Runtime`
    /// once `Runtime.init` succeeds.
    extra_sink: ?FrameSink = null,
};

pub fn resolveConfig(recipe_pipeline: *const recipe_compiled.PipelineConfig, opts: *const session.RunSpec) ResolvedConfig {
    const resolved = recipe_pipeline.resolve(.{
        .buffer_size = opts.pipeline_buffer_size,
        .warn_usage_percent = opts.pipeline_warn_usage_percent,
    });
    return .{
        .buffer_size = resolved.buffer_size,
        .warn_usage_percent = resolved.warn_usage_percent,
        .file_path = recipe_pipeline.file_path,
        .api_port = recipe_pipeline.api_port,
        .frame_subscriptions = opts.frame_subscriptions,
    };
}

/// Emits an informational notice when an explicitly requested `buffer_size` was
/// rounded up to a power of two (at least `PipelineConfig.min_buffer_size`).
pub fn emitBufferSizeNotice(
    sink: event.EventSink,
    recipe_pipeline: *const recipe_compiled.PipelineConfig,
    opts: *const session.RunSpec,
    actual: usize,
) void {
    const requested = opts.pipeline_buffer_size orelse recipe_pipeline.buffer_size orelse return;
    if (actual == requested) return;
    sink.emit(&.{ .warning = .{ .buffer_size_adjusted = .{
        .requested = requested,
        .actual = actual,
    } } });
}
