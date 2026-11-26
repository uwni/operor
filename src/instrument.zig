const std = @import("std");

// ── Instrument session options ──────────────────────────────────────────

pub const default_chunk_size: usize = 1024;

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
