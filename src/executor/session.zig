const recipe_compiled = @import("../recipe/compiled.zig");
const visa = @import("../visa/root.zig");
pub const Context = @import("Context.zig");

/// What a run executes and how.
pub const RunSpec = struct {
    /// Directory containing adapter documents.
    adapter_dir: []const u8,
    /// Path to the recipe document to execute.
    recipe_path: []const u8,
    /// The run's ID, which takes the place of `{run}` in `pipeline.file_path`
    /// and names its database table. Without one the run generates a 24-char
    /// UTC timestamped ID (`YYYYMMDD_HHMMSS_mmm_xxxx`).
    id: ?[]const u8 = null,
    /// Milliseconds since the Unix epoch when the run was created; defaults to
    /// the current wall-clock time when `Run.init` runs.
    created_at_ms: ?i64 = null,
    /// If true, rendered commands are reported instead of being sent to
    /// instruments, and no data file or database table is written.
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
    /// want one of its instruments, e.g. "run 20261127_032055_123_a4f9".
    owner: []const u8 = "a run",
    /// Authenticated username who started this run (persisted in metadata).
    user: ?[]const u8 = null,
    /// Optional human note attached to this run (persisted in metadata).
    note: ?[]const u8 = null,
};

/// Runtime state associated with one precompiled instrument.
pub const InstrumentRuntime = struct {
    handle: ?visa.Instrument,
};

pub const Value = Context.Value;
