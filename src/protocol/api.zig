//! operord's methods and notifications: their names and the types of their
//! parameters and results. See docs/daemon.md, section 5.
const std = @import("std");
const event = @import("event.zig");
const rpc = @import("rpc.zig");

/// Version of the protocol. It changes only when a change would break
/// existing clients or servers; both sides check it in `hello`.
pub const version: u32 = 1;

pub const Empty = struct {};

pub const Method = enum {
    hello,
    @"daemon.status",
    @"daemon.shutdown",
    @"resources.list",
    @"recipe.preview",
    @"run.start",
    @"run.list",
    @"run.get",
    @"run.cancel",
    @"run.subscribe",
    @"run.unsubscribe",
    @"run.remove",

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
            .@"recipe.preview" => recipe_preview,
            .@"run.start" => run_start,
            .@"run.list" => run_list,
            .@"run.get" => run_get,
            .@"run.cancel", .@"run.unsubscribe", .@"run.remove" => run_action,
            .@"run.subscribe" => run_subscribe,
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

/// `error.data` of a failed request. Only `setup_failed` errors carry it.
pub const ErrorData = struct {
    /// The `setup_error` and `diagnostic` events that explain the failure.
    events: []const event.Event,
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
        /// VISA resource addresses.
        resources: []const []const u8,
    };
};

/// Same as `operor run --preview`.
pub const recipe_preview = struct {
    pub const Params = struct {
        /// Absolute path.
        adapter_dir: []const u8,
        /// Absolute path.
        recipe: []const u8,
    };
    pub const Result = struct {
        text: []const u8,
        /// Warnings found while precompiling.
        events: []const event.Event,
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
};

test {
    std.testing.refAllDecls(@This());
}
