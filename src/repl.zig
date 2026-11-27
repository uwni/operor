//! `operor repl`: a prompt for sending commands to instruments by hand. The
//! instruments are reached through a backend: `LocalBackend` opens them in
//! this process, and `RemoteBackend` has operord open them as interactive
//! sessions, so that no run of operord uses them at the same time.
const std = @import("std");
const protocol = @import("protocol");
const tty = @import("tty.zig");
const loop = @import("repl/loop.zig");
const commands = @import("repl/commands.zig");

pub const LineEditor = @import("repl/LineEditor.zig");
pub const LocalBackend = @import("repl/LocalBackend.zig");
pub const RemoteBackend = @import("repl/RemoteBackend.zig");

const Repl = loop.Repl;
const runLoop = loop.runLoop;
const printFailure = loop.printFailure;
const printHelp = commands.printHelp;

/// Recommended stdin buffer size for line-oriented REPL input.
pub const stdin_buffer_bytes: usize = LineEditor.repl_max_line_bytes + 1;

/// Why an operation of a backend failed.
///
/// A backend reaches the instruments for the REPL. It has a `Handle` type
/// for an open instrument, a `failure` field of this type, and these
/// methods, which allocate what they return in `arena`:
///
///     list(backend, arena) ![]const protocol.api.Resource
///     open(backend, arena, resource) !Opened(Handle)
///     close(backend, *Handle) void
///     write(backend, arena, *Handle, data) !void
///     read(backend, arena, *Handle) ![]const u8
///     query(backend, arena, *Handle, data) ![]const u8
///     set(backend, arena, *Handle, Settings) !void
///
/// When an operation fails with `error.Failed`, `failure` says why, and the
/// REPL prints it and carries on. Other errors end the REPL.
pub const Failure = union(enum) {
    /// Printed after "error:".
    message: []const u8,
    /// Printed the way `operor run` prints them.
    events: []const protocol.event.Event,
};

/// What a backend's `open` returns.
pub fn Opened(comptime Handle: type) type {
    return struct {
        handle: Handle,
        /// The instrument's canonical name, as `session.open` gives it: every
        /// address of the instrument has it.
        canonical: []const u8,
    };
}

/// Reads commands from `reader` until `quit` or the end of the input, and
/// runs them on the instruments that `backend` reaches. With `keys`, the
/// lines are edited on a terminal, which sends its keys there; else they
/// are read from `reader`. Opens `resource` first when it is given; when
/// that fails, says why and returns `error.Diagnosed`.
pub fn run(
    gpa: std.mem.Allocator,
    backend: anytype,
    resource: ?[]const u8,
    reader: *std.Io.Reader,
    out: *std.Io.Writer,
    keys: ?LineEditor.Keys,
) !void {
    var repl: Repl(@TypeOf(backend.*)) = .{ .gpa = gpa, .backend = backend };
    defer repl.deinit();
    defer out.flush() catch {};

    if (resource) |addr| {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        const name = repl.open(arena.allocator(), addr, null) catch |err| switch (err) {
            error.Failed => {
                try printFailure(out, backend.failure);
                return error.Diagnosed;
            },
            else => |e| return e,
        };
        try out.print(comptime tty.styledText("Connected to {s} ({s})", .{.green}) ++ "\n", .{ addr, name });
    }

    try printHelp(out, repl.state());
    try out.flush();
    var editor: ?LineEditor = if (keys) |k| .init(gpa, k, out) else null;
    defer if (editor) |*e| e.deinit();
    try runLoop(gpa, .{ .reader = reader, .editor = if (editor) |*e| e else null }, out, &repl);
}

test {
    _ = @import("repl/LineEditor.zig");
    _ = @import("repl/commands.zig");
    _ = @import("repl/parser.zig");
}

const MockBackend = @import("repl/MockBackend.zig");
const err_label = loop.err_label;

/// Runs the REPL on `input` with `backend` and returns what it printed.
fn testRun(backend: *MockBackend, input: []const u8) ![]u8 {
    const gpa = std.testing.allocator;
    var reader: std.Io.Reader = .fixed(input);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    {
        var repl: Repl(MockBackend) = .{ .gpa = gpa, .backend = backend };
        defer repl.deinit();
        try runLoop(gpa, .{ .reader = &reader }, &out.writer, &repl);
    }
    // Every instrument the REPL opened was closed when it ended.
    try std.testing.expectEqual(@as(usize, 0), backend.open_count);
    return out.toOwnedSlice();
}

test "repl auto-selects first connection" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa, .responses = &.{ "TEST,MODEL,123\n", "5.000\n" } };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR
        \\write CONF:VOLT 10
        \\query *IDN?
        \\read
        \\close
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expectEqual(@as(usize, 2), backend.writes.items.len);
    try std.testing.expectEqualStrings("USB0::INSTR", backend.writes.items[0].resource);
    try std.testing.expectEqualStrings("CONF:VOLT 10", backend.writes.items[0].data);
    try std.testing.expectEqualStrings("USB0::INSTR", backend.writes.items[1].resource);
    try std.testing.expectEqualStrings("*IDN?", backend.writes.items[1].data);
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Connected to USB0::INSTR (d1)"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "ok\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "TEST,MODEL,123\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "5.000\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Disconnected from d1.\n"));
}

test "repl multi-connection with targeted commands" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa, .responses = &.{"DMM,Model,123\n"} };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\open TCPIP0::1.1::INSTR as psu
        \\dmm.query *IDN?
        \\psu.write VOLT 3.3
        \\close psu
        \\close dmm
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expectEqual(@as(usize, 2), backend.writes.items.len);
    try std.testing.expectEqualStrings("USB0::INSTR", backend.writes.items[0].resource);
    try std.testing.expectEqualStrings("*IDN?", backend.writes.items[0].data);
    try std.testing.expectEqualStrings("TCPIP0::1.1::INSTR", backend.writes.items[1].resource);
    try std.testing.expectEqualStrings("VOLT 3.3", backend.writes.items[1].data);
}

test "repl select and deselect" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\open TCPIP0::INSTR as psu
        \\select psu
        \\write VOLT 5.0
        \\select
        \\write VOLT 1.0
        \\quit
        \\
    );
    defer gpa.free(output);

    // The first write goes to psu, which was selected; the second has no
    // instrument, since none is selected.
    try std.testing.expectEqual(@as(usize, 1), backend.writes.items.len);
    try std.testing.expectEqualStrings("TCPIP0::INSTR", backend.writes.items[0].resource);
    try std.testing.expectEqualStrings("VOLT 5.0", backend.writes.items[0].data);
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "no instrument selected"));
}

test "repl list shows resources with connection status" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa, .resources = &.{ "USB0::INSTR", "TCPIP0::INSTR", "GPIB0::22::INSTR" } };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\open TCPIP0::INSTR as psu
        \\list
        \\quit
        \\
    );
    defer gpa.free(output);

    // list shows no numbers; connected resources show name, unconnected show bare address.
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "dmm) USB0::INSTR"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "psu) TCPIP0::INSTR"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "GPIB0::22::INSTR"));
    // Unconnected resource must NOT have a number prefix.
    try std.testing.expect(!std.mem.containsAtLeast(u8, output, 1, "3) GPIB0::22::INSTR"));
}

test "repl interactive open scans and prompts" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa, .resources = &.{ "USB0::0x0957::INSTR", "TCPIP0::192.168.1.1::INSTR" } };
    defer backend.deinit();
    const output = try testRun(&backend, "open\n2\nclose d1\nquit\n");
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "1) USB0::0x0957::INSTR"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "2) TCPIP0::192.168.1.1::INSTR"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Enter index:"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Connected to TCPIP0::192.168.1.1::INSTR (d1)"));
}

test "repl interactive open with invalid index" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa, .resources = &.{"USB0::INSTR"} };
    defer backend.deinit();
    const output = try testRun(&backend, "open\n5\nquit\n");
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "index out of range"));
}

test "repl rejects duplicate address" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\open USB0::INSTR as dmm2
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "already connected to USB0::INSTR"));
}

test "repl knows an instrument by its canonical name, whichever address opened it" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{
        .gpa = gpa,
        .resources = &.{ "GPIB0::1::INSTR", "GPIB0::2::INSTR" },
        .canonical = &.{.{ "gpib::1", "GPIB0::1::INSTR" }},
    };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open gpib::1 as psu
        \\open GPIB0::1::INSTR as dmm
        \\open gpib0::1::instr as dmm
        \\list
        \\open
        \\1
        \\quit
        \\
    );
    defer gpa.free(output);

    // The REPL refuses the other addresses itself, without opening them.
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, err_label ++ " already connected to GPIB0::1::INSTR (psu)\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, err_label ++ " already connected to gpib0::1::instr (psu)\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, output, 1, "(dmm)"));
    // `list` names it, and `open` no longer offers it.
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "psu) GPIB0::1::INSTR"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "  1) GPIB0::2::INSTR\n"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Connected to GPIB0::2::INSTR (d1)"));
}

test "repl rejects commands when disconnected" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\write CONF:VOLT 10
        \\read
        \\query *IDN?
        \\close
        \\quit
        \\
    );
    defer gpa.free(output);

    // write, read, query → "no instrument selected"; close → "no instrument selected"
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 4, "no instrument selected"));
}

test "repl reports a failure of the backend and carries on" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa, .unavailable = &.{"GPIB0::5::INSTR"} };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open GPIB0::5::INSTR as psu
        \\open GPIB0::6::INSTR as psu
        \\read
        \\psu.write OUTP ON
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, err_label ++ " cannot open it: run 1 is using it\n"));
    // The name of the failed connection stayed free.
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Connected to GPIB0::6::INSTR (psu)"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, err_label ++ " the instrument did not answer in time\n"));
    try std.testing.expectEqual(@as(usize, 1), backend.writes.items.len);
}

test "repl gives automatic names that no connection has" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::1::INSTR as d1
        \\open USB0::2::INSTR
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Connected to USB0::2::INSTR (d2)"));
}

test "repl set applies options" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open ASRL1::INSTR as dmm
        \\set timeout_ms 5000
        \\set query_delay_ms 100
        \\set chunk_size 2048
        \\set write_termination \n
        \\set read_termination \r\n
        \\set baud_rate 115200
        \\set data_bits 7
        \\set parity even
        \\set stop_bits 1.5
        \\set flow_control rts_cts
        \\quit
        \\
    );
    defer gpa.free(output);

    // All ten set commands should succeed.
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 10, "ok\n"));
    const settings = backend.settings.items;
    try std.testing.expectEqual(@as(usize, 10), settings.len);
    try std.testing.expectEqual(@as(?u32, 5000), settings[0].timeout_ms);
    try std.testing.expectEqual(@as(?u32, 100), settings[1].query_delay_ms);
    try std.testing.expectEqual(@as(?u32, 2048), settings[2].chunk_size);
    try std.testing.expectEqualStrings("\n", settings[3].write_termination.?);
    try std.testing.expectEqualStrings("\r\n", settings[4].read_termination.?);
    try std.testing.expectEqual(@as(?u32, 115200), settings[5].baud_rate);
    try std.testing.expectEqual(@as(?u8, 7), settings[6].data_bits);
    try std.testing.expectEqual(@as(?protocol.api.SerialParity, .even), settings[7].parity);
    try std.testing.expectEqual(@as(?protocol.api.SerialStopBits, .@"1.5"), settings[8].stop_bits);
    try std.testing.expectEqual(@as(?protocol.api.SerialFlowControl, .rts_cts), settings[9].flow_control);
    // Each command sets one setting only.
    try std.testing.expectEqual(@as(?u32, null), settings[1].timeout_ms);
}

test "repl targeted set with name.set" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\open TCPIP0::INSTR as psu
        \\select psu
        \\dmm.set timeout_ms 3000
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "ok\n"));
    try std.testing.expectEqual(@as(usize, 1), backend.settings.items.len);
    try std.testing.expectEqual(@as(?u32, 3000), backend.settings.items[0].timeout_ms);
}

test "repl set rejects unknown key and invalid enum" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open ASRL1::INSTR as dmm
        \\set unknown_option 9600
        \\set parity invalid
        \\set stop_bits 3
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "unknown setting"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "invalid parity 'invalid' (expected none, odd, even, mark, or space)"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "invalid stop_bits '3' (expected 1, 1.5, or 2)"));
    try std.testing.expectEqual(@as(usize, 0), backend.settings.items.len);
}

test "repl set rejects invalid integer" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\set timeout_ms abc
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "invalid integer"));
    try std.testing.expectEqual(@as(usize, 0), backend.settings.items.len);
}
