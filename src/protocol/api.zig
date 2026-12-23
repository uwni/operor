//! operord's methods and notifications: their names and the types of their
//! parameters and results. See docs/daemon/protocol.md.
const std = @import("std");
const Config = @import("Config.zig");
const event = @import("event.zig");
const outline_mod = @import("outline.zig");
const rpc = @import("rpc.zig");
const session = @import("session.zig");

/// Version of the protocol. It changes only when a change would break
/// existing clients or servers; both sides check it in `hello`.
pub const version: u32 = 2;

pub const Empty = session.Empty;
pub const Role = Config.Role;

pub const Method = enum {
    hello,
    @"daemon.status",
    @"daemon.shutdown",
    @"resources.list",
    @"adapters.describe",
    @"recipe.preview",
    @"run.start",
    @"run.list",
    @"run.get",
    @"run.cancel",
    @"run.subscribe",
    @"run.unsubscribe",
    @"run.archive",
    @"run.remove",
    @"run.file",
    @"run.data",
    @"runs.subscribe",
    @"session.open",
    @"session.close",
    @"session.set",
    @"session.write",
    @"session.read",
    @"session.query",
    @"session.call",

    /// Whether the method may only be called after a successful `hello`.
    /// `daemon.status` and `daemon.shutdown` may always be called, so that a
    /// client can see which operord is running and stop it whatever protocol
    /// either side speaks, for example after an upgrade. Their parameters
    /// and results therefore never change, except by gaining fields with
    /// default values.
    pub fn needsHello(method: Method) bool {
        return switch (method) {
            .hello, .@"daemon.status", .@"daemon.shutdown" => false,
            else => true,
        };
    }

    pub fn Params(comptime method: Method) type {
        return method.Spec().Params;
    }

    pub fn Result(comptime method: Method) type {
        return method.Spec().Result;
    }

    fn Spec(comptime method: Method) type {
        return switch (method) {
            .hello => hello,
            .@"daemon.status" => daemon_status,
            .@"daemon.shutdown" => daemon_shutdown,
            .@"resources.list" => resources_list,
            .@"adapters.describe" => adapters_describe,
            .@"recipe.preview" => recipe_preview,
            .@"run.start" => run_start,
            .@"run.list" => run_list,
            .@"run.get" => run_get,
            .@"run.cancel", .@"run.unsubscribe", .@"run.remove" => run_action,
            .@"run.archive" => run_archive,
            .@"run.subscribe" => run_subscribe,
            .@"run.file" => run_file,
            .@"run.data" => run_data,
            .@"runs.subscribe" => runs_subscribe,
            .@"session.open" => session_open,
            .@"session.close" => session_close,
            .@"session.set" => session_set,
            .@"session.write" => session_write,
            .@"session.read" => session_read,
            .@"session.query" => session_query,
            .@"session.call" => session_call,
        };
    }
};

/// What a request comes back with: the method's result or an error.
pub fn Reply(comptime method: Method) type {
    return union(enum) {
        result: method.Result(),
        failure: rpc.Error(ErrorData),
    };
}

/// `error.data` of a failed request. `setup_failed` errors carry it, and the
/// `invalid_params` errors of `session.call` whose arguments do not fit the
/// command.
pub const ErrorData = struct {
    /// The `setup_error` and `diagnostic` events that explain the failure.
    events: []const event.Event,
    /// For `recipe.preview`, the recipe's structure when the document parsed.
    outline: ?outline_mod.RecipeOutline = null,
};

/// The first request on every connection.
pub const hello = struct {
    pub const Params = struct {
        /// The client's protocol `version`.
        protocol: u32,
        /// Name and version of the client, e.g. "operor 0.5.0".
        client: []const u8,
        /// Optional authenticated user delegated by a trusted local gateway
        /// (such as `operor web`). When null, operord uses the Unix socket
        /// peer's OS username.
        user: ?[]const u8 = null,
        /// Optional access role delegated alongside `user`.
        role: ?Role = null,
    };
    pub const Result = struct {
        protocol: u32,
        /// Version of operord.
        version: []const u8,
        pid: u32,
        /// Authenticated user for this connection, if resolved.
        user: ?[]const u8 = null,
        /// Effective role for this connection.
        role: Role = .user,
    };
};

pub const daemon_status = struct {
    pub const Params = Empty;
    pub const Result = struct {
        version: []const u8,
        protocol: u32,
        pid: u32,
        /// Milliseconds since the Unix epoch.
        started_at: i64,
        /// Runs that have not finished.
        active_runs: usize,
        clients: usize,
        /// operord's log file.
        log_file: []const u8 = "",
        /// operord was started by the platform's service manager, which
        /// starts it again when a client connects after it exited.
        managed: bool = false,
        /// The settings file operord loaded, or empty when none was used.
        settings_file: []const u8 = "",
        /// Sanitized database destination (without credentials), or null when
        /// no database store is configured.
        database: ?[]const u8 = null,
    };
};

pub const daemon_shutdown = struct {
    pub const Params = struct {
        /// Cancel the runs in progress. Without it operord refuses to shut
        /// down while a run is in progress.
        cancel_runs: bool = false,
    };
    pub const Result = Empty;
};

pub const resources_list = struct {
    pub const Params = Empty;
    pub const Result = struct {
        resources: []const Resource,
    };
};

/// An instrument that VISA finds.
pub const Resource = struct {
    /// VISA resource address, as VISA lists it.
    address: []const u8,
    /// The name that runs and sessions claim the instrument by (see
    /// `session.open`), which every address of the instrument has.
    canonical: []const u8,
    /// Current owner claiming this instrument (run or session), if in use.
    owner: ?[]const u8 = null,
};

/// The adapters in a directory and their commands, for clients that build
/// recipes, such as the web UI's flowchart.
pub const adapters_describe = struct {
    pub const Params = struct {
        /// Absolute path.
        adapter_dir: []const u8,
    };
    pub const Result = struct {
        /// By file name.
        adapters: []const AdapterInfo,
        /// Problems found in the adapters, as `diagnostic` events. An adapter
        /// that cannot be parsed is left out of `adapters`, and a command
        /// that a recipe could not call is left out of its adapter.
        events: []const event.Event,
    };
};

pub const AdapterInfo = struct {
    /// File name, which recipes give as an instrument's `adapter`.
    name: []const u8,
    description: ?[]const u8,
    version: ?[]const u8,
    manufacturer: ?[]const u8,
    models: []const []const u8,
    /// In the order the adapter declares them.
    commands: []const CommandInfo,
};

pub const CommandInfo = struct {
    name: []const u8,
    description: ?[]const u8,
    /// In the order they first appear in the command's template.
    args: []const ArgInfo,
    /// What the command reads back, which a step can `assign`; null when
    /// the command only writes.
    read: ?ReadShape,
};

pub const ArgInfo = struct {
    name: []const u8,
    type: ArgType,
    /// A recipe may leave it out: it has a default, or it is in an optional
    /// part of the template, which is then left out too.
    optional: bool,
    /// The default, with the types the adapter gives its values.
    default: ?ArgValue,
    /// The names a recipe may give an `option` argument, in the adapter's
    /// order.
    options: []const []const u8,
};

/// The type of a placeholder in a command's template.
pub const ArgType = enum { string, int, float, bool, list, option };

/// The type a response, or a part of it, is parsed as.
pub const ValueType = enum { raw, float, int, string, bool };

pub const ReadShape = union(enum) {
    /// One value.
    scalar: ValueType,
    /// A fixed number of values, split at a separator.
    list: []const ValueType,
    /// Any number of values of one type, split at a separator.
    spread: ValueType,
    /// Named fields, matched in the response.
    object: []const ReadField,
};

pub const ReadField = struct {
    name: []const u8,
    type: ValueType,
};

/// Same as `operor run --preview`.
pub const recipe_preview = struct {
    pub const Params = struct {
        /// Absolute path.
        adapter_dir: []const u8,
        /// Absolute path.
        recipe: []const u8,
        /// The recipe's content, compiled instead of the file at `recipe`,
        /// which still resolves relative paths and labels the diagnostics.
        /// Lets a client check a recipe it edits before saving it.
        source: ?[]const u8 = null,
    };
    pub const Result = struct {
        text: []const u8,
        /// Warnings found while precompiling.
        events: []const event.Event,
        /// The recipe's structure as precompile sees it.
        outline: outline_mod.RecipeOutline,
    };
};

pub const run_start = struct {
    pub const Params = struct {
        /// Absolute path.
        adapter_dir: []const u8,
        /// Absolute path.
        recipe: []const u8,
        dry_run: bool = false,
        /// Optional human note attached to this run.
        note: ?[]const u8 = null,
    };
    pub const Result = struct {
        run: []const u8,
    };
};

pub const run_list = struct {
    pub const Params = Empty;
    pub const Result = struct {
        /// Oldest first.
        runs: []const RunInfo,
    };
};

pub const run_get = struct {
    pub const Params = RunRef;
    pub const Result = struct {
        run: RunInfo,
        /// Names of the values in each frame.
        columns: []const []const u8,
        frame_count: u64,
        latest_frame: ?Frame,
        /// Set once the run has finished.
        summary: ?event.Summary,
        /// The file the run writes its frames to; null when it writes none.
        data_file: ?[]const u8 = null,
        /// The SQLite file the run writes its
        /// frames to; null when database storage is not enabled.
        database_file: ?[]const u8 = null,
        archive_file: ?[]const u8 = null,
        archive_error: bool = false,
        /// The files kept with the run, which `run.file` reads: the recipe
        /// as `recipe/<file name>` and the adapters it uses as
        /// `adapters/<file name>`, as they were compiled for the run.
        files: []const []const u8 = &.{},
    };
};

/// Reads one of the files that `run.get` lists in `files`; another name
/// fails with `invalid_params`.
pub const run_file = struct {
    pub const Params = struct {
        run: []const u8,
        name: []const u8,
    };
    pub const Result = struct {
        data: Data,
    };
};

/// Which persisted output of a run to read in `run.data`.
pub const DataSource = enum {
    /// Prefer SQLite when configured and present; otherwise fall back to CSV.
    auto,
    database,
    csv,
};

/// The persisted storage backing the rows returned by `run.data`.
pub const ActualDataSource = enum {
    database,
    csv,
};

/// Reads a bounded page or strided sample of persisted rows from a run's CSV
/// file or SQLite data table.
pub const run_data = struct {
    pub const max_limit: u32 = 2000;

    pub const Params = struct {
        run: []const u8,
        source: DataSource = .auto,
        /// Zero-based index of the first data row to read.
        offset: u64 = 0,
        /// Maximum rows to return (clamped to 1..=2000).
        limit: u32 = 100,
        /// Take every `stride`-th row starting from `offset` (>= 1).
        stride: u32 = 1,
    };
    pub const Result = struct {
        source: ActualDataSource,
        /// Path of the CSV or SQLite file.
        location: []const u8,
        /// Column names in order.
        columns: []const []const u8,
        /// Row cells as text (aligned with `columns`); null is a missing/NULL cell.
        rows: []const []const ?[]const u8,
        /// Total number of persisted data rows in this source.
        total_rows: u64,
        /// Zero-based index of the first requested row.
        offset: u64,
        /// Row step used when sampling rows from `offset`.
        stride: u32,
        /// True when fewer rows than requested were returned because the
        /// response reached the RPC payload byte budget.
        truncated: bool = false,
        /// Persisted sources recorded on this run.
        available_sources: []const ActualDataSource = &.{},
    };
};

/// `run.cancel`, `run.unsubscribe` and `run.remove`. Cancelling a finished
/// run, or unsubscribing without a subscription, does nothing. Removing a run
/// also deletes its record from disk.
pub const run_action = struct {
    pub const Params = RunRef;
    pub const Result = Empty;
};

/// Marks an ended run as archived (or unarchived). Archived runs keep all
/// files and data on disk, but are hidden from the default run list.
pub const run_archive = struct {
    pub const Params = struct {
        run: []const u8,
        archived: bool = true,
        retry: bool = false,
    };
    pub const Result = Empty;
};

pub const run_subscribe = struct {
    pub const Params = struct {
        run: []const u8,
        /// The first event to send. Events are numbered from 1; a client
        /// that reconnects passes the number after the last one it received.
        from_seq: u64 = 1,
        /// Also send the run's frames as they are produced.
        frames: bool = false,
    };
    pub const Result = struct {
        /// Number of events the run had logged when the subscription began.
        seq: u64,
    };
};

/// Lists the runs, like `run.list`, and then tells the client about every
/// change: `run.updated` when a run is added or changes state, `run.removed`
/// when it is removed. Every change after the list is sent, though several
/// changes of one run may arrive as one. Ends when the client disconnects.
pub const runs_subscribe = struct {
    pub const Params = Empty;
    pub const Result = run_list.Result;
};

pub const RunRef = struct {
    run: []const u8,
};

pub const RunInfo = struct {
    id: []const u8,
    status: event.Status,
    adapter_dir: []const u8,
    recipe: []const u8,
    dry_run: bool,
    /// Milliseconds since the Unix epoch.
    created_at: i64,
    finished_at: ?i64,
    /// Name of the error the run failed with.
    err: ?[]const u8,
    /// Authenticated user who started the run, if known.
    owner: ?[]const u8 = null,
    /// Optional human note attached to the run.
    note: ?[]const u8 = null,
    /// True when the run has been archived (hidden from the default list).
    archived: bool = false,
    missing_frames: u64 = 0,
    storage_incomplete: bool = false,
    packaging: ?[]const u8 = null,
    backup: ?[]const u8 = null,
};

/// Values of one frame, in column order. Columns without a value are left out.
pub const Frame = struct {
    fields: []const Field,

    pub const Field = struct {
        name: []const u8,
        value: []const u8,
    };
};

pub const session_open = session.session_open;
pub const session_close = session.session_close;
pub const session_set = session.session_set;
pub const session_write = session.session_write;
pub const session_read = session.session_read;
pub const session_query = session.session_query;
pub const session_call = session.session_call;
pub const SessionRef = session.SessionRef;
pub const SessionSettings = session.SessionSettings;
pub const SerialParity = session.SerialParity;
pub const SerialStopBits = session.SerialStopBits;
pub const SerialFlowControl = session.SerialFlowControl;
pub const Response = session.Response;
pub const Data = session.Data;
pub const CallArg = session.CallArg;
pub const ArgValue = session.ArgValue;
pub const ArgScalar = session.ArgScalar;
pub const ReadValue = session.ReadValue;
pub const ReadFieldValue = session.ReadFieldValue;
pub const ReadScalar = session.ReadScalar;

/// Messages operord sends without being asked, to subscribed clients.
pub const Notification = union(enum) {
    /// One event of the run.
    @"run.event": struct {
        run: []const u8,
        /// Null for `live` events, which are not numbered: a client only
        /// receives the latest values.
        seq: ?u64,
        event: event.Event,
    },
    /// Frames the run produced.
    @"run.frames": struct {
        run: []const u8,
        /// Frames this subscription has missed so far because the client
        /// read too slowly.
        dropped: u64,
        frames: []const Frame,
    },
    /// A run was added or changed state (`runs.subscribe`).
    @"run.updated": struct {
        run: RunInfo,
    },
    /// A run was removed (`runs.subscribe`).
    @"run.removed": RunRef,
};

test {
    _ = @import("session.zig");
    std.testing.refAllDecls(@This());
}
