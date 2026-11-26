//! operord's methods and notifications: their names and the types of their
//! parameters and results. See docs/daemon/protocol.md.
const std = @import("std");
const serde = @import("serde");
const event = @import("event.zig");
const outline_mod = @import("outline.zig");
const rpc = @import("rpc.zig");

/// Version of the protocol. It changes only when a change would break
/// existing clients or servers; both sides check it in `hello`.
pub const version: u32 = 2;

pub const Empty = struct {};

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
    @"run.remove",
    @"run.file",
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
            .@"run.subscribe" => run_subscribe,
            .@"run.file" => run_file,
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
    };
    pub const Result = struct {
        protocol: u32,
        /// Version of operord.
        version: []const u8,
        pid: u32,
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

/// `run.cancel`, `run.unsubscribe` and `run.remove`. Cancelling a finished
/// run, or unsubscribing without a subscription, does nothing. Removing a run
/// also deletes its record from disk.
pub const run_action = struct {
    pub const Params = RunRef;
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
};

/// Values of one frame, in column order. Columns without a value are left out.
pub const Frame = struct {
    fields: []const Field,

    pub const Field = struct {
        name: []const u8,
        value: []const u8,
    };
};

/// Opens an interactive session: an instrument that the client drives
/// command by command, as `operor repl` does. Like a run, the session claims
/// its instrument, which fails with `instrument_in_use` while a run or
/// another session has it, and holds the instrument's VISA lock, which fails
/// with `instrument_error` while another program has it. The session belongs
/// to the connection: it is closed when the client disconnects.
pub const session_open = struct {
    pub const Params = struct {
        /// VISA resource address.
        resource: []const u8,
        /// The directory of `adapter`, an absolute path.
        adapter_dir: ?[]const u8 = null,
        /// File name of an adapter in `adapter_dir`, as a recipe's instrument
        /// gives it. The session then has the adapter's instrument settings
        /// and can `session.call` its commands. An adapter that cannot be
        /// loaded fails with `setup_failed`.
        adapter: ?[]const u8 = null,
    };
    pub const Result = struct {
        session: u64,
        /// The instrument's canonical name, which the session claimed: aliases
        /// replaced, abbreviations expanded and in upper case, so that every
        /// address of the instrument has it.
        canonical: []const u8,
    };
};

/// Closes the session, which gives the instrument back.
pub const session_close = struct {
    pub const Params = SessionRef;
    pub const Result = Empty;
};

/// Changes some of the session's settings.
pub const session_set = struct {
    pub const Params = struct {
        session: u64,
        settings: SessionSettings,
    };
    pub const Result = Empty;
};

/// Sends `data`, followed by the session's write termination.
pub const session_write = struct {
    pub const Params = struct {
        session: u64,
        data: Data,
    };
    pub const Result = Empty;
};

/// Reads one response, without its read termination.
pub const session_read = struct {
    pub const Params = SessionRef;
    pub const Result = Response;
};

/// Writes like `session.write`, waits the session's query delay, then reads
/// like `session.read`.
pub const session_query = struct {
    pub const Params = session_write.Params;
    pub const Result = Response;
};

pub const SessionRef = struct {
    session: u64,
};

/// Settings of a session's instrument. Fields left out keep their values.
pub const SessionSettings = struct {
    /// How long one read or write may take.
    timeout_ms: ?u32 = null,
    /// What ends a response; at most 4 bytes. An empty one reads until the
    /// instrument stops sending.
    read_termination: ?[]const u8 = null,
    /// What follows each write; at most 4 bytes.
    write_termination: ?[]const u8 = null,
    /// How long `session.query` waits between writing and reading.
    query_delay_ms: ?u32 = null,
    /// How many bytes one VISA read asks for.
    chunk_size: ?u32 = null,
};

pub const Response = struct {
    data: Data,
};

/// Bytes sent to or received from an instrument. JSON strings hold text, so
/// bytes that are not valid UTF-8 travel in base64.
pub const Data = union(enum) {
    text: []const u8,
    base64: []const u8,

    /// Holds `bytes` as text when they are valid UTF-8, else in base64,
    /// which is allocated in `arena`.
    pub fn encode(arena: std.mem.Allocator, bytes: []const u8) std.mem.Allocator.Error!Data {
        if (std.unicode.utf8ValidateSlice(bytes)) return .{ .text = bytes };
        const encoder = std.base64.standard.Encoder;
        const encoded = try arena.alloc(u8, encoder.calcSize(bytes.len));
        return .{ .base64 = encoder.encode(encoded, bytes) };
    }

    /// The bytes that `data` holds, decoded into `arena` when they are in
    /// base64. Fails with `error.InvalidBase64` when they are not.
    pub fn decode(data: Data, arena: std.mem.Allocator) error{ OutOfMemory, InvalidBase64 }![]const u8 {
        const encoded = switch (data) {
            .text => |text| return text,
            .base64 => |encoded| encoded,
        };
        const decoder = std.base64.standard.Decoder;
        const len = decoder.calcSizeForSlice(encoded) catch return error.InvalidBase64;
        const bytes = try arena.alloc(u8, len);
        decoder.decode(bytes, encoded) catch return error.InvalidBase64;
        return bytes;
    }
};

/// Sends a command of the session's adapter, its arguments formatted as a
/// recipe formats them, and with `read`, reads the response and parses it.
/// Fails with `invalid_params` when the session has no adapter or the adapter
/// no such command, or when the arguments do not fit the command, which
/// `error.data.events` explain; with `instrument_error` when the instrument
/// fails; and with `response_mismatch` when the response does not have the
/// form that `read` gives.
pub const session_call = struct {
    pub const Params = struct {
        session: u64,
        command: []const u8,
        /// Constants, by name. Arguments left out take their defaults, as in
        /// a recipe.
        args: []const CallArg = &.{},
    };
    pub const Result = struct {
        /// Null for a command without `read`.
        value: ?ReadValue,
    };
};

/// An argument of `session.call`, written as in a recipe's `args`.
pub const CallArg = struct {
    name: []const u8,
    value: ArgValue,
};

pub const ArgValue = union(enum) {
    scalar: ArgScalar,
    /// For a `list` argument.
    list: []const ArgScalar,
};

pub const ArgScalar = union(enum) {
    int: i64,
    float: f64,
    bool: bool,
    string: []const u8,
};

/// A response, parsed as the command's `read` says.
pub const ReadValue = union(enum) {
    scalar: ReadScalar,
    /// The items of a `list` or `spread` read.
    list: []const ReadScalar,
    /// The fields of an `object` read, in its order.
    object: []const ReadFieldValue,
};

pub const ReadFieldValue = struct {
    name: []const u8,
    value: ReadScalar,
};

pub const ReadScalar = union(enum) {
    int: i64,
    /// NaN and the infinities travel as null, which JSON has instead.
    float: f64,
    bool: bool,
    /// Bytes that are not UTF-8, which a `raw` read may give, travel in
    /// base64.
    string: Data,
};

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

test "data that is not UTF-8 travels in base64 and comes back unchanged" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const text: Data = try .encode(arena, "VOLT 1.5\r\n");
    try std.testing.expectEqualStrings("VOLT 1.5\r\n", text.text);

    // A definite-length block with binary samples.
    const block = "#14\x00\xff\x80\x01";
    const binary: Data = try .encode(arena, block);
    try std.testing.expectEqualStrings("IzE0AP+AAQ==", binary.base64);
    try std.testing.expectEqualStrings(block, try binary.decode(arena));

    var json: std.Io.Writer.Allocating = .init(arena);
    try serde.json.toWriter(&json.writer, Response{ .data = binary });
    try std.testing.expectEqualStrings("{\"data\":{\"base64\":\"IzE0AP+AAQ==\"}}", json.written());
    const parsed = try serde.json.fromSlice(Response, arena, json.written());
    try std.testing.expectEqualStrings(block, try parsed.data.decode(arena));

    try std.testing.expectError(error.InvalidBase64, (Data{ .base64 = "not base64!" }).decode(arena));
}

test {
    std.testing.refAllDecls(@This());
}
