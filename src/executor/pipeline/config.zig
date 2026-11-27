const session = @import("../session.zig");
const recipe_compiled = @import("../../recipe/compiled.zig");
const FrameSink = @import("FrameSink.zig");

/// Fully resolved runtime configuration for the sampling pipeline.
pub const ResolvedConfig = struct {
    mode: recipe_compiled.PipelineMode,
    buffer_size: usize,
    warn_usage_percent: u8,
    file_path: ?[]const u8 = null,
    api_host: []const u8 = "127.0.0.1",
    api_port: ?u16 = null,
    /// Whether frames can be subscribed to even without `api_port`.
    frame_subscriptions: bool = false,
    /// Optional external frame sink (for example PostgreSQL), owned by `Runtime`
    /// once `Runtime.init` succeeds.
    extra_sink: ?FrameSink = null,
};

pub fn resolveConfig(recipe_pipeline: *const recipe_compiled.PipelineConfig, opts: *const session.RunSpec) ResolvedConfig {
    const resolved = recipe_pipeline.resolve(.{
        .mode = opts.pipeline_mode,
        .buffer_size = opts.pipeline_buffer_size,
        .warn_usage_percent = opts.pipeline_warn_usage_percent,
    });
    return .{
        .mode = resolved.mode,
        .buffer_size = resolved.buffer_size,
        .warn_usage_percent = resolved.warn_usage_percent,
        .file_path = recipe_pipeline.file_path,
        .api_port = recipe_pipeline.api_port,
        .frame_subscriptions = opts.frame_subscriptions,
    };
}
