const std = @import("std");
const session = @import("../session.zig");
const recipe_compiled = @import("../../recipe/compiled.zig");

/// Fully resolved runtime configuration for the sampling pipeline.
pub const ResolvedConfig = struct {
    mode: recipe_compiled.PipelineMode,
    buffer_size: usize,
    warn_usage_percent: u8,
    file_path: ?[]const u8 = null,
    api_port: ?u16 = null,
    /// Whether frames can be subscribed to even without `api_port`.
    frame_subscriptions: bool = false,
};

pub fn resolveConfig(recipe_pipeline: *const recipe_compiled.PipelineConfig, opts: *const session.RunSpec) ResolvedConfig {
    const mode = opts.pipeline_mode orelse recipe_pipeline.mode orelse .safe;
    const requested_buffer_size = opts.pipeline_buffer_size orelse recipe_pipeline.buffer_size orelse defaultBufferSize(mode);

    return .{
        .mode = mode,
        .buffer_size = normalizeBufferSize(requested_buffer_size),
        .warn_usage_percent = normalizeWarnUsagePercent(opts.pipeline_warn_usage_percent orelse recipe_pipeline.warn_usage_percent orelse 85),
        .file_path = recipe_pipeline.file_path,
        .api_port = recipe_pipeline.api_port,
        .frame_subscriptions = opts.frame_subscriptions,
    };
}

fn defaultBufferSize(mode: recipe_compiled.PipelineMode) usize {
    return switch (mode) {
        .safe => 4096,
        .realtime => 8192,
    };
}

fn normalizeBufferSize(requested: usize) usize {
    const clamped = @max(requested, 64);
    return std.math.ceilPowerOfTwo(usize, clamped) catch clamped;
}

fn normalizeWarnUsagePercent(requested: u8) u8 {
    if (requested == 0) return 85;
    if (requested > 100) return 100;
    return requested;
}
