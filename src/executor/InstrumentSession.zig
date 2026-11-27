//! An instrument that a client drives command by command, as `operor repl`
//! does, rather than through a recipe (docs/daemon/instruments.md). Like a
//! run, a session claims its instrument in the registry of the process, and
//! it holds the instrument's VISA lock while it is open. A session opened
//! with an adapter also sends the adapter's commands (`call`).
const InstrumentSession = @This();

const std = @import("std");
const protocol = @import("protocol");
const visa = @import("../visa/root.zig");
const Adapter = @import("../adapter/Adapter.zig");
const diagnostic = @import("../diagnostic.zig");
const expr = @import("../expr.zig");
const config = @import("../recipe/config.zig");
const precompile_adapter = @import("../recipe/precompile/adapter.zig");
const precompile_args = @import("../recipe/precompile/args.zig");
const SlotMap = @import("../recipe/precompile/slot_map.zig").SlotMap;
const InstrumentRegistry = @import("InstrumentRegistry.zig");
const Value = @import("Context.zig").Value;
const instrument_mod = @import("../instrument.zig");
const ResponseSpec = instrument_mod.ResponseSpec;
const response = @import("response.zig");
const step = @import("step.zig");

const api = protocol.api;

allocator: std.mem.Allocator,
registry: *InstrumentRegistry,
/// The instrument's canonical resource name, which the session claimed. Owned.
claim: []u8,
instrument: visa.Instrument,
/// Follows every write.
write_termination: visa.Termination = .{},
/// The adapter the session was opened with, whose commands `call` sends.
/// Owned.
adapter: ?Adapter = null,

pub const Settings = protocol.api.SessionSettings;

pub const ValidationError = error{
    TerminationTooLong,
    InvalidBaudRate,
    InvalidDataBits,
};

pub const OpenError = error{InUse} || ValidationError || visa.Error;

/// Opens the instrument at `resource` for `owner`, which names the session to
/// the runs and sessions that want the instrument as well. Fails with
/// `error.InUse` while a run or another session of the process has it, and
/// then copies their name into `arena` as `conflict.owner`; with
/// `error.InstrumentLocked` while another program has it; and with another
/// `visa.Error` when VISA cannot open it. `describeOpenError` puts this into
/// words. With `adapter`, the session has the adapter's instrument settings,
/// and it owns the adapter once it is open. Optional `settings` override the
/// adapter's defaults.
pub fn open(
    allocator: std.mem.Allocator,
    rm: *const visa.ResourceManager,
    registry: *InstrumentRegistry,
    resource: []const u8,
    owner: []const u8,
    adapter: ?Adapter,
    settings: ?Settings,
    arena: std.mem.Allocator,
    conflict: *InstrumentRegistry.Conflict,
) OpenError!InstrumentSession {
    const base_options: instrument_mod.InstrumentOptions = if (adapter) |a| a.options else .{};
    const base_write_term: visa.Termination = if (adapter) |a| a.write_termination else .{};
    const resolved = if (settings) |s| try mergeSettings(base_options, base_write_term, s) else ResolvedSettings{
        .options = base_options,
        .write_termination = base_write_term,
    };

    const claim = try rm.canonicalName(allocator, resource);
    errdefer allocator.free(claim);
    try registry.claim(&.{claim}, owner, arena, conflict);
    errdefer registry.release(&.{claim});
    var instrument: visa.Instrument = .init(rm.session, rm.vtable);
    try instrument.open(allocator, resource, resolved.options);
    return .{
        .allocator = allocator,
        .registry = registry,
        .claim = claim,
        .instrument = instrument,
        .write_termination = resolved.write_termination,
        .adapter = adapter,
    };
}

/// The instruments VISA finds, each with the canonical name that a session
/// opened on it claims, and the current in-process owner if claimed in
/// `registry`, as `resources.list` gives them. Allocated in `arena`.
pub fn listResources(arena: std.mem.Allocator, rm: *visa.ResourceManager, registry: ?*InstrumentRegistry) visa.Error![]const api.Resource {
    const found = try rm.listResources(arena);
    const resources = try arena.alloc(api.Resource, found.items.len);
    for (found.items, resources) |item, *resource| {
        const owner = if (registry) |reg| try reg.ownerOf(arena, item.canonical) else null;
        resource.* = .{ .address = item.name, .canonical = item.canonical, .owner = owner };
    }
    return resources;
}

/// Closes the instrument, which releases its lock, and gives back the claim.
pub fn close(session: *InstrumentSession) void {
    if (session.adapter) |*adapter| adapter.deinit();
    session.instrument.deinit();
    session.registry.release(&.{session.claim});
    session.allocator.free(session.claim);
    session.* = undefined;
}

pub const SetError = ValidationError || visa.Error;

const ResolvedSettings = struct {
    options: instrument_mod.InstrumentOptions,
    write_termination: visa.Termination,
};

fn mergeSettings(
    base_options: instrument_mod.InstrumentOptions,
    base_write_term: visa.Termination,
    settings: Settings,
) ValidationError!ResolvedSettings {
    const write_termination = if (settings.write_termination) |bytes| try visa.Termination.init(bytes) else base_write_term;
    var options = base_options;
    if (settings.timeout_ms) |timeout_ms| options.timeout_ms = timeout_ms;
    if (settings.read_termination) |bytes| options.read_termination = try .init(bytes);
    if (settings.query_delay_ms) |query_delay_ms| options.query_delay_ms = query_delay_ms;
    if (settings.chunk_size) |chunk_size| options.chunk_size = chunk_size;

    const serial_override: instrument_mod.SerialOptions = .{
        .baud_rate = if (settings.baud_rate) |rate| try instrument_mod.SerialOptions.validateBaudRate(rate) else null,
        .data_bits = if (settings.data_bits) |bits| try instrument_mod.SerialOptions.validateDataBits(bits) else null,
        .parity = settings.parity,
        .stop_bits = settings.stop_bits,
        .flow_control = settings.flow_control,
    };
    if (!serial_override.isEmpty()) {
        options.serial = options.serial.merge(serial_override);
        options.serial_required = true;
    }

    return .{ .options = options, .write_termination = write_termination };
}

/// Changes the settings that `settings` sets, all of them or, when it fails,
/// none.
pub fn set(session: *InstrumentSession, settings: Settings) SetError!void {
    const old = session.instrument.options;
    const resolved = try mergeSettings(old, session.write_termination, settings);

    session.instrument.options = resolved.options;
    session.instrument.applyOptions() catch |err| {
        session.instrument.options = old;
        session.instrument.applyOptions() catch {};
        return err;
    };
    session.write_termination = resolved.write_termination;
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

/// Sends the adapter's command `name` with `args`, and parses what it reads
/// as its `read` says; null for a command without `read`. The arguments are
/// constants, checked and formatted as a recipe's are: problems with them
/// are reported to `reporter`, followed by `error.AnalysisFail`. A response
/// that does not have the form of `read` fails with `error.ResponseMismatch`
/// and is put in `mismatch`. Everything is allocated in `arena`.
pub fn call(
    session: *InstrumentSession,
    arena: std.mem.Allocator,
    name: []const u8,
    args: []const api.CallArg,
    reporter: diagnostic.Reporter,
    mismatch: *[]const u8,
) !?api.ReadValue {
    const adapter = if (session.adapter) |*adapter| adapter else return error.NoAdapter;
    const source = adapter.commands.get(name) orelse return error.UnknownCommand;
    var context = reporter.context;
    context.command_name = name;
    const command = try precompile_adapter.compileCommand(arena, arena, source, adapter.instrument.bool_format, adapter.instrument.float_precision, reporter, context);

    var given: std.array_hash_map.String(config.ArgValueDoc) = .empty;
    for (args) |arg| {
        const entry = try given.getOrPut(arena, arg.name);
        if (entry.found_existing) return error.DuplicateArgument;
        entry.value_ptr.* = try argValueDoc(arena, arg.value);
    }
    var no_variables: SlotMap = .{ .slots = .empty, .initial_values = &.{}, .list_slot_capacities = &.{}, .const_count = 0, .scratch_alloc = arena };
    const step_args = try precompile_args.compileStepArgs(arena, &command, given, &no_variables, reporter, context);
    const values = try arena.alloc(Value, step_args.len);
    for (step_args, values) |arg, *value| value.* = step.resolveStepArg(expr.NullResolver{}, arg, arena) catch |err| switch (err) {
        error.OutOfMemory => |e| return e,
        // Built-in variables such as `$ITER`, which only runs have.
        else => return error.NotConstant,
    };

    var buffer: [step.command_stack_bytes]u8 = undefined;
    var rendered = try command.render(arena, &buffer, values, "", null);
    defer rendered.deinit(arena);
    const spec = command.response orelse {
        try session.write(rendered.bytes);
        return null;
    };
    const reply = try session.query(arena, rendered.bytes);
    const bool_map = try precompile_adapter.cloneBoolTextMap(arena, adapter.instrument.bool_format);
    const parsed = response.parse(arena, spec, reply, bool_map) catch |err| switch (err) {
        error.OutOfMemory => |e| return e,
        else => {
            mismatch.* = reply;
            return error.ResponseMismatch;
        },
    };
    return try readValue(arena, spec, parsed);
}

fn argValueDoc(arena: std.mem.Allocator, value: api.ArgValue) !config.ArgValueDoc {
    return switch (value) {
        .scalar => |scalar| .{ .scalar = argScalarDoc(scalar) },
        .list => |items| list: {
            const docs = try arena.alloc(config.ArgScalarDoc, items.len);
            for (items, docs) |item, *doc| doc.* = argScalarDoc(item);
            break :list .{ .list = docs };
        },
    };
}

fn argScalarDoc(scalar: api.ArgScalar) config.ArgScalarDoc {
    return switch (scalar) {
        inline else => |payload, tag| @unionInit(config.ArgScalarDoc, @tagName(tag), payload),
    };
}

fn readValue(arena: std.mem.Allocator, spec: ResponseSpec, parsed: response.Parsed) !api.ReadValue {
    return switch (parsed) {
        .scalar => |value| .{ .scalar = try readScalar(arena, value) },
        .list => |items| .{ .list = try readScalars(arena, items) },
        .object => |values| object: {
            const fields = try arena.alloc(api.ReadFieldValue, values.len);
            var index: usize = 0;
            for (spec.object.segments) |segment| switch (segment) {
                .literal => {},
                .field => |field| {
                    fields[index] = .{ .name = field.name, .value = try readScalar(arena, values[index]) };
                    index += 1;
                },
            };
            break :object .{ .object = fields };
        },
    };
}

fn readScalars(arena: std.mem.Allocator, values: []const Value) ![]const api.ReadScalar {
    const scalars = try arena.alloc(api.ReadScalar, values.len);
    for (values, scalars) |value, *scalar| scalar.* = try readScalar(arena, value);
    return scalars;
}

fn readScalar(arena: std.mem.Allocator, value: Value) !api.ReadScalar {
    return switch (value) {
        .int => |int| .{ .int = int },
        .float => |float| .{ .float = float },
        .bool => |b| .{ .bool = b },
        .string => |string| .{ .string = try .encode(arena, string.items()) },
        // A response's values are scalars.
        .list => unreachable,
    };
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
    .NotSerialInstrument = "serial settings apply only to serial (ASRL) instruments",
    .UnsupportedSerialSetting = "the instrument or VISA driver does not support this serial setting",
    .InvalidBaudRate = "baud_rate must be a positive integer",
    .InvalidDataBits = "data_bits must be 5, 6, 7, or 8",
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
    try std.testing.expectError(error.InvalidBaudRate, session.set(.{
        .query_delay_ms = 5,
        .baud_rate = 0,
    }));
    try std.testing.expectError(error.InvalidDataBits, session.set(.{
        .query_delay_ms = 5,
        .data_bits = 9,
    }));
    try std.testing.expectEqual(@as(u32, 0), session.instrument.options.query_delay_ms);
    try std.testing.expectEqualStrings("", session.write_termination.constSlice());
    try std.testing.expect(session.instrument.options.serial.isEmpty());
}

test "session.call takes typed text as the recipe that the web UI's editor writes for it" {
    // web/src/lib/recipe/recipe.test.ts checks that the page reads `text` as
    // `value`, which the panel sends, and writes `yaml` into the recipe. Both
    // reach `compileStepArgs` as the same `ArgValueDoc`, and so render the
    // same command.
    const serde = @import("serde");
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const Case = struct { type: api.ArgType, text: []const u8, value: api.ArgValue, yaml: []const u8 };
    const cases = try serde.json.fromSlice([]const Case, arena, @embedFile("typed_args.json"));
    try std.testing.expect(cases.len > 0);
    for (cases) |case| {
        const recipe = try serde.yaml.fromSlice(struct { x: config.ArgValueDoc }, arena, try std.fmt.allocPrint(arena, "x: {s}\n", .{case.yaml}));
        try std.testing.expectEqualDeep(recipe.x, try argValueDoc(arena, case.value));
    }
}
