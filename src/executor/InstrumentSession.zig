//! An instrument that a client drives command by command, as `operor repl`
//! does, rather than through a recipe (docs/daemon/instruments.md). Like a
//! run, a session claims its instrument in the registry of the process, and
//! it holds the instrument's VISA lock while it is open.
const InstrumentSession = @This();

const std = @import("std");
const protocol = @import("protocol");
const visa = @import("../visa/root.zig");
const InstrumentRegistry = @import("InstrumentRegistry.zig");

allocator: std.mem.Allocator,
registry: *InstrumentRegistry,
/// The instrument's canonical resource name, which the session claimed. Owned.
claim: []u8,
instrument: visa.Instrument,
/// Follows every write.
write_termination: visa.Termination = .{},

pub const Settings = protocol.api.SessionSettings;

pub const OpenError = error{InUse} || visa.Error;

/// Opens the instrument at `resource` for `owner`, which names the session to
/// the runs and sessions that want the instrument as well. Fails with
/// `error.InUse` while a run or another session of the process has it, and
/// then copies their name into `arena` as `conflict.owner`; with
/// `error.InstrumentLocked` while another program has it; and with another
/// `visa.Error` when VISA cannot open it. `describeOpenError` puts this into
/// words.
pub fn open(
    allocator: std.mem.Allocator,
    rm: *const visa.ResourceManager,
    registry: *InstrumentRegistry,
    resource: []const u8,
    owner: []const u8,
    arena: std.mem.Allocator,
    conflict: *InstrumentRegistry.Conflict,
) OpenError!InstrumentSession {
    const claim = try rm.canonicalName(allocator, resource);
    errdefer allocator.free(claim);
    try registry.claim(&.{claim}, owner, arena, conflict);
    errdefer registry.release(&.{claim});
    var instrument: visa.Instrument = .init(rm.session, rm.vtable);
    try instrument.open(allocator, resource, .{});
    return .{ .allocator = allocator, .registry = registry, .claim = claim, .instrument = instrument };
}

/// Closes the instrument, which releases its lock, and gives back the claim.
pub fn close(session: *InstrumentSession) void {
    session.instrument.deinit();
    session.registry.release(&.{session.claim});
    session.allocator.free(session.claim);
    session.* = undefined;
}

pub const SetError = error{TerminationTooLong} || visa.Error;

/// Changes the settings that `settings` sets, all of them or, when it fails,
/// none.
pub fn set(session: *InstrumentSession, settings: Settings) SetError!void {
    const write_termination = if (settings.write_termination) |bytes| try termination(bytes) else null;
    const old = session.instrument.options;
    var options = old;
    if (settings.timeout_ms) |timeout_ms| options.timeout_ms = timeout_ms;
    if (settings.read_termination) |bytes| options.read_termination = try termination(bytes);
    if (settings.query_delay_ms) |query_delay_ms| options.query_delay_ms = query_delay_ms;
    if (settings.chunk_size) |chunk_size| options.chunk_size = chunk_size;

    session.instrument.options = options;
    session.instrument.applyOptions() catch |err| {
        session.instrument.options = old;
        session.instrument.applyOptions() catch {};
        return err;
    };
    if (write_termination) |bytes| session.write_termination = bytes;
}

fn termination(bytes: []const u8) error{TerminationTooLong}!visa.Termination {
    if (bytes.len > visa.Termination.max_len) return error.TerminationTooLong;
    return .fromSlice(bytes);
}

/// Sends `data`, followed by the write termination.
pub fn write(session: *InstrumentSession, data: []const u8) visa.Error!void {
    const suffix = session.write_termination.constSlice();
    if (suffix.len == 0) return session.instrument.write(data);
    // One write, so that the end of the message is signalled after the
    // termination only, as GPIB does with EOI.
    const message = try std.mem.concat(session.allocator, u8, &.{ data, suffix });
    defer session.allocator.free(message);
    return session.instrument.write(message);
}

/// Reads one response, without its read termination, into `allocator`.
pub fn read(session: *InstrumentSession, allocator: std.mem.Allocator) visa.Error![]u8 {
    return session.instrument.readToOwned(allocator);
}

/// Writes `data` like `write`, waits the query delay, then reads like `read`.
pub fn query(session: *InstrumentSession, allocator: std.mem.Allocator, data: []const u8) ![]u8 {
    try session.write(data);
    try session.instrument.waitQueryDelay();
    return session.read(allocator);
}

/// Says in words why `open` failed with `err`, given the `conflict` it
/// described.
pub fn describeOpenError(
    arena: std.mem.Allocator,
    resource: []const u8,
    err: OpenError,
    conflict: InstrumentRegistry.Conflict,
) std.mem.Allocator.Error![]const u8 {
    return switch (err) {
        error.InUse => arena.print("cannot open {s}: {s} is using it", .{ resource, conflict.owner }),
        else => arena.print("cannot open {s}: {s}", .{ resource, describeError(err) }),
    };
}

/// What the errors of instruments mean, in words, by error name. Runs that
/// cannot open an instrument and the web UI say it the same way.
pub const error_descriptions = .{
    .InstrumentLocked = "another program or VISA session is using it",
    .ResourceNotFound = "VISA does not know this resource",
    .TimeoutError = "the instrument did not answer in time",
    .ConnectionError = "the connection to the instrument was lost",
    .InvalidSession = "the VISA session is no longer valid",
    .VisaError = "VISA reported an error",
    .TerminationTooLong = std.fmt.comptimePrint("a termination has at most {d} bytes", .{visa.Termination.max_len}),
    .OutOfMemory = "out of memory",
};

/// Says in words what an error of a session's operation means.
pub fn describeError(err: anyerror) []const u8 {
    return describeErrorName(@errorName(err));
}

/// `describeError` for an error that travels by name, as in events.
pub fn describeErrorName(name: []const u8) []const u8 {
    inline for (comptime std.meta.fieldNames(@TypeOf(error_descriptions))) |known| {
        if (std.mem.eql(u8, name, known)) return @field(error_descriptions, known);
    }
    return name;
}

test "settings are checked before any of them changes" {
    var session: InstrumentSession = .{
        .allocator = std.testing.allocator,
        .registry = undefined,
        .claim = &.{},
        .instrument = .init(0, undefined),
    };
    try std.testing.expectError(error.TerminationTooLong, session.set(.{
        .query_delay_ms = 5,
        .write_termination = "\r\n",
        .read_termination = "12345",
    }));
    try std.testing.expectEqual(@as(u32, 0), session.instrument.options.query_delay_ms);
    try std.testing.expectEqualStrings("", session.write_termination.constSlice());
}
