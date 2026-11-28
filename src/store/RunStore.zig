//! Abstract optional run-storage boundary (`RunStore`).
//!
//! Core execution (`src/executor/`) depends ONLY on this interface and
//! `executor/pipeline/FrameSink.zig` — never on any database driver. Concrete
//! backends (such as `src/store/postgres/`) live in separate modules and are
//! injected through `Env.Options.store`.
const RunStore = @This();

const std = @import("std");
const protocol = @import("protocol");
const recipe_compiled = @import("../recipe/compiled.zig");
const pipeline_mod = @import("../executor/pipeline/root.zig");

pub const FrameSink = pipeline_mod.FrameSink;
pub const EventArchive = @import("EventArchive.zig");
pub const ColumnType = recipe_compiled.ColumnType;
pub const Status = protocol.event.Status;

/// Exact text of one adapter file captured when a run was compiled.
pub const AdapterSnapshot = struct {
    name: []const u8,
    source: []const u8,
};

/// Metadata and schema information passed to `prepareRun` when a run with
/// `pipeline.database` starts.
pub const RunMeta = struct {
    run_id: []const u8,
    recipe_name: []const u8,
    recipe_path: []const u8,
    recipe_source: []const u8,
    adapters: []const AdapterSnapshot,
    owner: ?[]const u8 = null,
    note: ?[]const u8 = null,
    dry_run: bool = false,
    created_at_ms: i64,
    /// Optional per-recipe override from `pipeline.database.schema`.
    schema_override: ?[]const u8 = null,
    /// Optional per-recipe prefix from `pipeline.database.prefix`.
    table_prefix: ?[]const u8 = null,
    /// Recorded column names in frame order.
    columns: []const []const u8,
    /// Inferred column types aligned with `columns`.
    column_types: []const ColumnType,
    /// Ring-buffer capacity for asynchronous batch writing.
    buffer_size: usize,
};

/// Returned by `prepareRun` once metadata and the per-run data table exist.
pub const PreparedRun = struct {
    /// Fully qualified table name (`<schema>.<table>`), owned by `allocator`.
    table_name: []u8,
    /// Frame sink handed to `pipeline.Runtime` (which calls `destroy`).
    sink: FrameSink,
    /// Optional asynchronous run-event archive owned by `Run`.
    events: ?EventArchive = null,
};

/// Final state recorded when a prepared run finishes, fails, or is cancelled.
pub const FinishInfo = struct {
    run_id: []const u8,
    status: Status,
    finished_at_ms: i64,
    err: ?[]const u8 = null,
};

/// Sanitized description of why `prepareRun` failed. Strings are allocated in
/// the `problem_arena` passed to `prepareRun` (or static).
pub const PrepareProblem = struct {
    server: []const u8 = "",
    err: []const u8 = "",
};

/// Parameters for `readRows`.
pub const ReadRequest = struct {
    /// Fully qualified table name (`<schema>.<table>`).
    table_name: []const u8,
    /// Zero-based index of the first row to read.
    offset: u64 = 0,
    /// Maximum rows to return (>= 1).
    limit: u32 = 100,
    /// Take every `stride`-th row starting from `offset` (>= 1).
    stride: u32 = 1,
    /// Approximate payload byte budget for cell text; stops collecting rows
    /// and sets `DataPage.truncated` once exceeded (after at least one row).
    max_bytes: usize = 512 * 1024,
};

/// Approximate JSON payload byte cost of one row of text/null cells, used by
/// CSV and database `run.data` readers to enforce `ReadRequest.max_bytes`.
pub fn estimateRowBytes(cells: []const ?[]const u8) usize {
    var total: usize = 4;
    for (cells) |cell| {
        total += if (cell) |text| text.len + 4 else 5;
    }
    return total;
}

/// A bounded page or strided sample of persisted rows. All slices live in the
/// arena passed to the reader.
pub const DataPage = struct {
    columns: []const []const u8,
    rows: []const []const ?[]const u8,
    total_rows: u64,
    truncated: bool = false,
};

/// Human-readable reason why `readRows` failed (in `arena` or static).
pub const ReadProblem = struct {
    message: []const u8 = "",
};

ptr: *anyopaque,
vtable: *const VTable,

pub const VTable = struct {
    /// Sanitized destination label (never contains credentials), for `daemon.status`.
    name: *const fn (ptr: *const anyopaque) []const u8,
    /// Prepares storage for one run (snapshots, run row, per-run data table)
    /// and returns a `FrameSink` for streaming frames.
    prepareRun: *const fn (
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        meta: *const RunMeta,
        problem_arena: std.mem.Allocator,
        problem: *PrepareProblem,
    ) anyerror!PreparedRun,
    /// Records the run's terminal status and timestamp. Best-effort: errors are
    /// absorbed so finishing a run never blocks shutdown.
    finishRun: *const fn (ptr: *anyopaque, info: *const FinishInfo) void,
    /// Reads a bounded page or strided sample of rows from a run's data table.
    readRows: *const fn (
        ptr: *anyopaque,
        arena: std.mem.Allocator,
        request: *const ReadRequest,
        problem: *ReadProblem,
    ) anyerror!DataPage,
    /// Optional startup reachability check logged to `log_writer`.
    logReachability: *const fn (ptr: *anyopaque, io: std.Io, log_writer: *std.Io.Writer) void,
    /// Releases the store and any connection pool it holds.
    deinit: *const fn (ptr: *anyopaque) void,
};

pub fn name(self: RunStore) []const u8 {
    return self.vtable.name(self.ptr);
}

pub fn prepareRun(
    self: RunStore,
    allocator: std.mem.Allocator,
    meta: *const RunMeta,
    problem_arena: std.mem.Allocator,
    problem: *PrepareProblem,
) anyerror!PreparedRun {
    return self.vtable.prepareRun(self.ptr, allocator, meta, problem_arena, problem);
}

pub fn finishRun(self: RunStore, info: *const FinishInfo) void {
    self.vtable.finishRun(self.ptr, info);
}

pub fn readRows(
    self: RunStore,
    arena: std.mem.Allocator,
    request: *const ReadRequest,
    problem: *ReadProblem,
) anyerror!DataPage {
    return self.vtable.readRows(self.ptr, arena, request, problem);
}

pub fn logReachability(self: RunStore, io: std.Io, log_writer: *std.Io.Writer) void {
    self.vtable.logReachability(self.ptr, io, log_writer);
}

pub fn deinit(self: RunStore) void {
    self.vtable.deinit(self.ptr);
}

test {
    _ = @import("EventArchive.zig");
    _ = @import("store_test.zig");
}
