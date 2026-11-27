//! Interactive session methods and binary/adapter data payloads for the
//! operord protocol (re-exported by `api.zig`).
const std = @import("std");
const serde = @import("serde");

pub const Empty = struct {};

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
        /// Optional session settings applied on top of any adapter defaults.
        settings: ?SessionSettings = null,
    };
    pub const Result = struct {
        session: u64,
        /// The instrument's canonical name, which the session claimed: aliases
        /// replaced, abbreviations expanded and in upper case, so that every
        /// address of the instrument has it.
        canonical: []const u8,
        /// Authenticated owner of this session, if known.
        owner: ?[]const u8 = null,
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

/// Serial port parity check (`VI_ATTR_ASRL_PARITY`).
pub const SerialParity = enum {
    none,
    odd,
    even,
    mark,
    space,
};

/// Serial port stop bits (`VI_ATTR_ASRL_STOP_BITS`).
pub const SerialStopBits = enum {
    @"1",
    @"1.5",
    @"2",
};

/// Serial port flow control (`VI_ATTR_ASRL_FLOW_CNTRL`).
pub const SerialFlowControl = enum {
    none,
    xon_xoff,
    rts_cts,
    dtr_dsr,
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
    /// Serial port baud rate (`VI_ATTR_ASRL_BAUD`), e.g. 9600 or 115200.
    baud_rate: ?u32 = null,
    /// Serial port data bits (`VI_ATTR_ASRL_DATA_BITS`): 5, 6, 7, or 8.
    data_bits: ?u8 = null,
    /// Serial port parity (`VI_ATTR_ASRL_PARITY`).
    parity: ?SerialParity = null,
    /// Serial port stop bits (`VI_ATTR_ASRL_STOP_BITS`): "1", "1.5", or "2".
    stop_bits: ?SerialStopBits = null,
    /// Serial port flow control (`VI_ATTR_ASRL_FLOW_CNTRL`).
    flow_control: ?SerialFlowControl = null,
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
