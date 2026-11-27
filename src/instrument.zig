const std = @import("std");
const protocol = @import("protocol");
const serde_lib = @import("serde");
const diagnostic = @import("diagnostic.zig");

// ── Instrument session options ──────────────────────────────────────────

pub const default_chunk_size: usize = 1024;

pub const SerialParity = protocol.api.SerialParity;
pub const SerialStopBits = protocol.api.SerialStopBits;
pub const SerialFlowControl = protocol.api.SerialFlowControl;

pub const SerialSettingRule = struct {
    pub const baud_rate_expected = "a positive integer";
    pub const data_bits_expected = "5, 6, 7, or 8";
    pub const parity_expected = "none, odd, even, mark, or space";
    pub const stop_bits_expected = "1, 1.5, or 2";
    pub const flow_control_expected = "none, xon_xoff, rts_cts, or dtr_dsr";
};

/// Serial port (ASRL) parameters applied when opening or configuring a VISA
/// serial session. Null fields leave the VISA driver's current value unchanged.
pub const SerialOptions = struct {
    baud_rate: ?u32 = null,
    data_bits: ?u8 = null,
    parity: ?SerialParity = null,
    stop_bits: ?SerialStopBits = null,
    flow_control: ?SerialFlowControl = null,

    pub fn isEmpty(self: SerialOptions) bool {
        return self.baud_rate == null and
            self.data_bits == null and
            self.parity == null and
            self.stop_bits == null and
            self.flow_control == null;
    }

    /// Returns `base` with any non-null fields from `override` taking precedence.
    pub fn merge(base: SerialOptions, override: SerialOptions) SerialOptions {
        return .{
            .baud_rate = override.baud_rate orelse base.baud_rate,
            .data_bits = override.data_bits orelse base.data_bits,
            .parity = override.parity orelse base.parity,
            .stop_bits = override.stop_bits orelse base.stop_bits,
            .flow_control = override.flow_control orelse base.flow_control,
        };
    }

    pub fn validateBaudRate(rate: u32) error{InvalidBaudRate}!u32 {
        if (rate == 0) return error.InvalidBaudRate;
        return rate;
    }

    pub fn validateDataBits(bits: u8) error{InvalidDataBits}!u8 {
        if (bits < 5 or bits > 8) return error.InvalidDataBits;
        return bits;
    }

    pub fn parseParity(text: []const u8) ?SerialParity {
        return std.meta.stringToEnum(SerialParity, text);
    }

    pub fn parseStopBits(text: []const u8) ?SerialStopBits {
        return std.meta.stringToEnum(SerialStopBits, text);
    }

    pub fn parseFlowControl(text: []const u8) ?SerialFlowControl {
        return std.meta.stringToEnum(SerialFlowControl, text);
    }
};

/// Stop-bits value accepted in YAML/TOML documents: `1`, `1.5`, `2`, or their
/// string forms `"1"`, `"1.5"`, `"2"`.
pub const StopBitsDoc = union(enum) {
    int: i64,
    float: f64,
    string: []const u8,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };
};

/// Raw serial port configuration parsed from an adapter or recipe document.
pub const SerialSpec = struct {
    baud_rate: ?i64 = null,
    data_bits: ?i64 = null,
    parity: ?[]const u8 = null,
    stop_bits: ?StopBitsDoc = null,
    flow_control: ?[]const u8 = null,

    /// Validates every field set in `spec`, reporting all problems to
    /// `reporter` before failing with `error.AnalysisFail`.
    pub fn resolve(spec: SerialSpec, reporter: diagnostic.Reporter) diagnostic.Error!SerialOptions {
        var out: SerialOptions = .{};
        var failed = false;
        var buf: [64]u8 = undefined;

        if (spec.baud_rate) |raw| {
            if (raw <= 0 or raw > std.math.maxInt(u32)) {
                const text = std.fmt.bufPrint(&buf, "{d}", .{raw}) catch "overflow";
                try reporter.add(.fatal, null, .{ .invalid_serial_setting = .{
                    .setting = "baud_rate",
                    .value = text,
                    .expected = SerialSettingRule.baud_rate_expected,
                } });
                failed = true;
            } else {
                out.baud_rate = @intCast(raw);
            }
        }
        if (spec.data_bits) |raw| {
            if (raw < 5 or raw > 8) {
                const text = std.fmt.bufPrint(&buf, "{d}", .{raw}) catch "overflow";
                try reporter.add(.fatal, null, .{ .invalid_serial_setting = .{
                    .setting = "data_bits",
                    .value = text,
                    .expected = SerialSettingRule.data_bits_expected,
                } });
                failed = true;
            } else {
                out.data_bits = @intCast(raw);
            }
        }
        if (spec.parity) |raw| {
            if (SerialOptions.parseParity(raw)) |parsed| {
                out.parity = parsed;
            } else {
                try reporter.add(.fatal, null, .{ .invalid_serial_setting = .{
                    .setting = "parity",
                    .value = raw,
                    .expected = SerialSettingRule.parity_expected,
                } });
                failed = true;
            }
        }
        if (spec.stop_bits) |raw| {
            if (parseStopBitsDoc(raw)) |parsed| {
                out.stop_bits = parsed;
            } else {
                const text = switch (raw) {
                    .int => |v| std.fmt.bufPrint(&buf, "{d}", .{v}) catch "overflow",
                    .float => |v| std.fmt.bufPrint(&buf, "{d}", .{v}) catch "overflow",
                    .string => |s| s,
                };
                try reporter.add(.fatal, null, .{ .invalid_serial_setting = .{
                    .setting = "stop_bits",
                    .value = text,
                    .expected = SerialSettingRule.stop_bits_expected,
                } });
                failed = true;
            }
        }
        if (spec.flow_control) |raw| {
            if (SerialOptions.parseFlowControl(raw)) |parsed| {
                out.flow_control = parsed;
            } else {
                try reporter.add(.fatal, null, .{ .invalid_serial_setting = .{
                    .setting = "flow_control",
                    .value = raw,
                    .expected = SerialSettingRule.flow_control_expected,
                } });
                failed = true;
            }
        }

        if (failed) return error.AnalysisFail;
        return out;
    }

    fn parseStopBitsDoc(doc: StopBitsDoc) ?SerialStopBits {
        return switch (doc) {
            .int => |v| switch (v) {
                1 => .@"1",
                2 => .@"2",
                else => null,
            },
            .float => |v| if (v == 1.0)
                .@"1"
            else if (v == 1.5)
                .@"1.5"
            else if (v == 2.0)
                .@"2"
            else
                null,
            .string => |s| SerialOptions.parseStopBits(s),
        };
    }
};

/// What ends the messages to or from an instrument, e.g. "\r\n": at most
/// `max_len` bytes. Adapters, runs and sessions all make theirs with `init`,
/// so that they accept and refuse the same ones.
pub const Termination = struct {
    pub const max_len = 4;

    buf: [max_len]u8 = undefined,
    len: usize = 0,

    /// The termination `bytes`; more than `max_len` of them fail with
    /// `error.TerminationTooLong`.
    pub fn init(bytes: []const u8) error{TerminationTooLong}!Termination {
        if (bytes.len > max_len) return error.TerminationTooLong;
        var termination: Termination = .{ .len = bytes.len };
        @memcpy(termination.buf[0..bytes.len], bytes);
        return termination;
    }

    pub fn constSlice(self: *const Termination) []const u8 {
        return self.buf[0..self.len];
    }
};

test "a termination has at most max_len bytes" {
    try std.testing.expectEqualStrings("\r\n", (try Termination.init("\r\n")).constSlice());
    try std.testing.expectEqualStrings("1234", (try Termination.init("1234")).constSlice());
    try std.testing.expectError(error.TerminationTooLong, Termination.init("12345"));
}

test "serial spec resolves valid values and reports every invalid field" {
    const gpa = std.testing.allocator;
    const ok = try (SerialSpec{
        .baud_rate = 115200,
        .data_bits = 7,
        .parity = "even",
        .stop_bits = .{ .float = 1.5 },
        .flow_control = "rts_cts",
    }).resolve(diagnostic.Reporter.discard);
    try std.testing.expectEqual(@as(?u32, 115200), ok.baud_rate);
    try std.testing.expectEqual(@as(?u8, 7), ok.data_bits);
    try std.testing.expectEqual(@as(?SerialParity, .even), ok.parity);
    try std.testing.expectEqual(@as(?SerialStopBits, .@"1.5"), ok.stop_bits);
    try std.testing.expectEqual(@as(?SerialFlowControl, .rts_cts), ok.flow_control);

    try std.testing.expectEqual(@as(?SerialStopBits, .@"1"), (try (SerialSpec{ .stop_bits = .{ .int = 1 } }).resolve(diagnostic.Reporter.discard)).stop_bits);
    try std.testing.expectEqual(@as(?SerialStopBits, .@"2"), (try (SerialSpec{ .stop_bits = .{ .string = "2" } }).resolve(diagnostic.Reporter.discard)).stop_bits);

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var diagnostics = diagnostic.Diagnostics.init(&out.writer, "psu.yaml");
    try std.testing.expectError(error.AnalysisFail, (SerialSpec{
        .baud_rate = 0,
        .data_bits = 9,
        .parity = "bad",
        .stop_bits = .{ .int = 3 },
        .flow_control = "hw",
    }).resolve(diagnostics.reporter()));
    try std.testing.expectEqual(@as(usize, 5), diagnostics.count);

    const merged = SerialOptions.merge(
        .{ .baud_rate = 9600, .data_bits = 8, .parity = .none },
        .{ .baud_rate = 115200, .stop_bits = .@"2" },
    );
    try std.testing.expectEqual(@as(?u32, 115200), merged.baud_rate);
    try std.testing.expectEqual(@as(?u8, 8), merged.data_bits);
    try std.testing.expectEqual(@as(?SerialParity, .none), merged.parity);
    try std.testing.expectEqual(@as(?SerialStopBits, .@"2"), merged.stop_bits);
}

/// High-level session configuration applied when opening an instrument.
pub const InstrumentOptions = struct {
    /// Per-operation timeout in milliseconds. Null leaves the backend default unchanged.
    timeout_ms: ?u32 = null,
    /// Response suffix removed from owned reads when present.
    read_termination: Termination = .{},
    /// Delay inserted between a write and the following read in query flows.
    query_delay_ms: u32 = 0,
    /// Size of the temporary chunk buffer used when reading owned responses.
    chunk_size: usize = default_chunk_size,
    /// Serial port (ASRL) parameters. Null fields leave VISA defaults unchanged.
    serial: SerialOptions = .{},
    /// True when serial settings were explicitly set for this specific resource
    /// (e.g. in a recipe instrument entry or `session.set`), so applying them
    /// to a non-serial resource fails with `error.NotSerialInstrument` instead
    /// of being ignored.
    serial_required: bool = false,

    pub fn normalizedChunkSize(self: InstrumentOptions) usize {
        return if (self.chunk_size == 0) default_chunk_size else self.chunk_size;
    }
};

// ── Response encoding ───────────────────────────────────────────────────

/// Supported response encodings declared by adapter commands.
pub const Encoding = enum {
    raw,
    float,
    int,
    string,
    bool,

    /// The encoding an adapter's `read` names, as the tag is spelled.
    pub fn fromString(tag: []const u8) ?Encoding {
        return std.meta.stringToEnum(Encoding, tag);
    }
};

test "every encoding is read by its name" {
    for (std.enums.values(Encoding)) |encoding| {
        try std.testing.expectEqual(encoding, Encoding.fromString(@tagName(encoding)));
    }
    try std.testing.expectEqual(@as(?Encoding, null), Encoding.fromString("double"));
}

/// Parsed response shape declared by adapter commands.
pub const ResponseSpec = union(enum) {
    scalar: Encoding,
    list: ListResponseSpec,
    /// Split by separator and parse every token as the same type; length is determined at runtime.
    spread: SpreadResponseSpec,
    object: ObjectResponseSpec,

    pub fn deinit(self: ResponseSpec, allocator: std.mem.Allocator) void {
        switch (self) {
            .scalar => {},
            .list => |list| {
                allocator.free(list.separator);
                allocator.free(list.items);
            },
            .spread => |s| allocator.free(s.separator),
            .object => |obj| {
                for (obj.segments) |seg| switch (seg) {
                    .literal => |lit| allocator.free(lit),
                    .field => |f| allocator.free(f.name),
                };
                allocator.free(obj.segments);
            },
        }
    }
};

/// Split response fields into a runtime list and parse each field with the
/// corresponding encoding.
pub const ListResponseSpec = struct {
    separator: []const u8,
    items: []const Encoding,
};

/// Split by separator and collect all tokens as a homogeneous list; length depends on the response.
pub const SpreadResponseSpec = struct {
    separator: []const u8,
    type: Encoding,
};

/// One named field in an object response.
pub const ObjectField = struct {
    name: []const u8,
    encoding: Encoding,
};

/// One segment in a structured response template: either a literal to match or a named field to capture.
pub const ObjectSegment = union(enum) {
    literal: []const u8,
    field: ObjectField,
};

/// Structured response parsed by matching a read template against the response string.
/// Segments alternate between literals (matched/consumed) and fields (captured and parsed).
/// Fields are accessible by name in recipe expressions (e.g. `${result.hour}`).
pub const ObjectResponseSpec = struct {
    segments: []const ObjectSegment,
};
