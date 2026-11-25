const std = @import("std");
const recipe_compiled = @import("../recipe/compiled.zig");
const visa = @import("../visa/root.zig");
pub const Context = @import("Context.zig");

/// What a run executes and how.
pub const RunSpec = struct {
    /// Directory containing adapter documents.
    adapter_dir: []const u8,
    /// Path to the recipe document to execute.
    recipe_path: []const u8,
    /// The run's ID, which takes the place of `{run}` in
    /// `pipeline.file_path`. Without one the run uses the time it is
    /// prepared, as in "20261119-101530".
    id: ?[]const u8 = null,
    /// If true, rendered commands are reported instead of being sent to
    /// instruments, and no data file is written.
    dry_run: bool = true,
    /// Optional runtime override for the ring buffer size.
    pipeline_buffer_size: ?usize = null,
    /// Optional runtime override for the pipeline mode preset.
    pipeline_mode: ?recipe_compiled.PipelineMode = null,
    /// Optional runtime override for the buffer usage warning threshold.
    pipeline_warn_usage_percent: ?u8 = null,
    /// Allow `Run.subscribeFrames`. Recipes with `pipeline.api_port` always allow it.
    frame_subscriptions: bool = false,
    /// How the run is named to other runs and sessions of the process that
    /// want one of its instruments, e.g. "run 20261119-101530-1".
    owner: []const u8 = "a run",
};

/// Options for `execute`, which runs one recipe to completion and prints its output.
pub const ExecOptions = struct {
    /// Directory containing adapter documents.
    adapter_dir: []const u8,
    /// Path to the recipe document to execute.
    recipe_path: []const u8,
    /// I/O interface for filesystem and other operations.
    io: std.Io,
    /// If true, rendered commands are logged instead of being sent to instruments.
    dry_run: bool = true,
    /// Optional runtime override for the ring buffer size.
    pipeline_buffer_size: ?usize = null,
    /// Optional runtime override for the pipeline mode preset.
    pipeline_mode: ?recipe_compiled.PipelineMode = null,
    /// Optional runtime override for the buffer usage warning threshold.
    pipeline_warn_usage_percent: ?u8 = null,
    /// Writer for logs.
    log: *std.Io.Writer,
    /// Optional path to the VISA shared library. When null the platform default
    /// locations are searched (e.g. /Library/Frameworks/VISA.framework/VISA on macOS).
    visa_lib: ?[]const u8 = null,

    pub fn spec(opts: *const ExecOptions) RunSpec {
        return .{
            .adapter_dir = opts.adapter_dir,
            .recipe_path = opts.recipe_path,
            .dry_run = opts.dry_run,
            .pipeline_buffer_size = opts.pipeline_buffer_size,
            .pipeline_mode = opts.pipeline_mode,
            .pipeline_warn_usage_percent = opts.pipeline_warn_usage_percent,
        };
    }
};

/// Runtime state associated with one precompiled instrument.
pub const InstrumentRuntime = struct {
    handle: ?visa.Instrument,
};

pub const Value = Context.Value;
