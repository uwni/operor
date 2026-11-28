//! `adapters.describe`: the adapters in a directory and the commands a recipe
//! can call, for clients that build recipes.
const std = @import("std");
const protocol = @import("protocol");
const diagnostic = @import("../diagnostic.zig");
const doc_parse = @import("../doc_parse.zig");
const Adapter = @import("../adapter/Adapter.zig");
const parse = @import("../adapter/parse.zig");
const schema = @import("../adapter/schema.zig");
const instrument = @import("../instrument.zig");
const command_mod = @import("../recipe/command.zig");
const precompile_adapter = @import("../recipe/precompile/adapter.zig");
const event = @import("../executor/event.zig");

const api = protocol.api;

/// Describes the adapter documents in `adapter_dir`, an absolute path, by
/// file name. A directory that cannot be opened is reported to `sink` as a
/// `setup_error` event, followed by `error.Diagnosed`; problems in the
/// adapters as `diagnostic` events. The result is allocated in `arena`.
pub fn describe(arena: std.mem.Allocator, io: std.Io, adapter_dir: []const u8, sink: event.EventSink) ![]const api.AdapterInfo {
    var dir = std.Io.Dir.openDirAbsolute(io, adapter_dir, .{ .iterate = true }) catch |err| {
        sink.emit(&.{ .setup_error = .{ .adapter_dir = .{ .path = adapter_dir, .err = @errorName(err) } } });
        return error.Diagnosed;
    };
    defer dir.close(io);

    var names: std.ArrayList([]const u8) = .empty;
    var entries = dir.iterate();
    while (try entries.next(io)) |entry| {
        if (entry.kind != .file or doc_parse.detectFormat(entry.name) == null) continue;
        try names.append(arena, try arena.dupe(u8, entry.name));
    }
    std.mem.sort([]const u8, names.items, {}, lessThan);

    var adapters: std.ArrayList(api.AdapterInfo) = .empty;
    for (names.items) |name| {
        var diagnostics: event.DiagnosticEvents = .{ .sink = sink, .file_path = try std.Io.Dir.path.join(arena, &.{ adapter_dir, name }) };
        const reporter = diagnostics.reporter().withContext(.{ .adapter_name = name });
        // Allocated in `arena` like the result, which points into it.
        const adapter = parse.parseAdapterInDir(arena, io, dir, name, reporter) catch |err| switch (err) {
            error.AnalysisFail => continue,
            else => |e| return e,
        };
        try adapters.append(arena, try describeAdapter(arena, name, &adapter, reporter));
    }
    return adapters.items;
}

fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
    return std.mem.lessThan(u8, lhs, rhs);
}

/// Leaves out the commands that precompile would reject, which it reports.
fn describeAdapter(arena: std.mem.Allocator, name: []const u8, adapter: *const Adapter, reporter: diagnostic.Reporter) !api.AdapterInfo {
    var commands: std.ArrayList(api.CommandInfo) = .empty;
    for (adapter.commands.keys(), adapter.commands.values()) |command_name, command| {
        var context = reporter.context;
        context.command_name = command_name;
        const compiled = precompile_adapter.compileCommand(arena, arena, command, adapter.instrument.bool_format, adapter.instrument.float_precision, reporter, context) catch |err| switch (err) {
            error.AnalysisFail => continue,
            else => |e| return e,
        };
        try commands.append(arena, .{
            .name = command_name,
            .description = command.description,
            .args = try describeArgs(arena, compiled.args, command.args),
            .read = if (command.response) |response| try describeResponse(arena, response) else null,
        });
    }
    return .{
        .name = name,
        .description = adapter.meta.description,
        .version = adapter.meta.version,
        .manufacturer = adapter.instrument.manufacturer,
        .models = adapter.instrument.models orelse &.{},
        .commands = commands.items,
    };
}

fn describeArgs(arena: std.mem.Allocator, args: []const command_mod.CommandArg, specs: ?std.StringHashMap(schema.ArgSpec)) ![]const api.ArgInfo {
    const infos = try arena.alloc(api.ArgInfo, args.len);
    for (args, infos) |arg, *info| {
        const spec: schema.ArgSpec = if (specs) |map| map.get(arg.name) orelse .{} else .{};
        const option_entries = arg.format.option_entries orelse &.{};
        const options = try arena.alloc([]const u8, option_entries.len);
        for (option_entries, options) |entry, *option| option.* = entry.key;
        info.* = .{
            .name = arg.name,
            .type = switch (arg.type) {
                inline else => |arg_type| @field(api.ArgType, @tagName(arg_type)),
            },
            .optional = arg.is_optional or arg.default != null,
            .default = if (spec.default) |value| try defaultValue(arena, value) else null,
            .options = options,
        };
    }
    return infos;
}

fn defaultValue(arena: std.mem.Allocator, value: schema.ArgDefault) !api.ArgValue {
    return switch (value) {
        .scalar => |scalar| .{ .scalar = defaultScalar(scalar) },
        .list => |items| list: {
            const scalars = try arena.alloc(api.ArgScalar, items.len);
            for (items, scalars) |item, *scalar| scalar.* = defaultScalar(item);
            break :list .{ .list = scalars };
        },
    };
}

fn defaultScalar(scalar: schema.ArgDefaultScalar) api.ArgScalar {
    return switch (scalar) {
        inline else => |payload, tag| @unionInit(api.ArgScalar, @tagName(tag), payload),
    };
}

fn describeResponse(arena: std.mem.Allocator, response: instrument.ResponseSpec) !api.ReadShape {
    return switch (response) {
        .scalar => |encoding| .{ .scalar = valueType(encoding) },
        .list => |list| .{ .list = list: {
            const types = try arena.alloc(api.ValueType, list.items.len);
            for (list.items, types) |encoding, *value_type| value_type.* = valueType(encoding);
            break :list types;
        } },
        .spread => |spread| .{ .spread = valueType(spread.type) },
        .object => |object| .{ .object = fields: {
            var fields: std.ArrayList(api.ReadField) = .empty;
            for (object.segments) |segment| switch (segment) {
                .literal => {},
                .field => |field| try fields.append(arena, .{ .name = field.name, .type = valueType(field.encoding) }),
            };
            break :fields fields.items;
        } },
    };
}

fn valueType(encoding: instrument.Encoding) api.ValueType {
    return switch (encoding) {
        inline else => |tag| @field(api.ValueType, @tagName(tag)),
    };
}

test "describes each adapter's commands in order and reports what it leaves out" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const EventLog = @import("EventLog.zig");
    const testing = @import("../testing.zig");

    var workspace: testing.TestWorkspace = .init(std.testing.allocator);
    defer workspace.deinit();
    try workspace.writeFile("adapters/psu.yaml",
        \\metadata:
        \\  description: Bench power supply
        \\  version: "1.0"
        \\instrument:
        \\  manufacturer: ACME
        \\  models: [P1, P2]
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float},(@{channels:list})"
        \\    args:
        \\      channels:
        \\        separator: ","
        \\  set_source:
        \\    write: "SOUR {source:option}[ {delay:int}]"
        \\    args:
        \\      source:
        \\        options:
        \\          IMM: IMM
        \\          EXT: EXTERNAL
        \\          BUS: BUS
        \\        default: BUS
        \\  broken:
        \\    write: "X {value:complex}"
        \\  measure:
        \\    write: "MEAS?"
        \\    read: [float, int]
    );
    try workspace.writeFile("adapters/bad.yaml", "commands: 5");
    try workspace.writeFile("adapters/notes.txt", "not an adapter");
    const dir = try workspace.realpathAlloc("adapters");
    defer std.testing.allocator.free(dir);

    var log: EventLog = .init(arena, std.testing.io);
    const adapters = try describe(arena, std.testing.io, dir, log.sink());

    try std.testing.expectEqual(@as(usize, 1), adapters.len);
    const psu = adapters[0];
    try std.testing.expectEqualStrings("psu.yaml", psu.name);
    try std.testing.expectEqualStrings("Bench power supply", psu.description.?);
    try std.testing.expectEqualStrings("ACME", psu.manufacturer.?);
    try std.testing.expectEqual(@as(usize, 2), psu.models.len);

    try std.testing.expectEqual(@as(usize, 3), psu.commands.len);
    const set_voltage = psu.commands[0];
    try std.testing.expectEqualStrings("set_voltage", set_voltage.name);
    try std.testing.expectEqualStrings("voltage", set_voltage.args[0].name);
    try std.testing.expectEqual(api.ArgType.float, set_voltage.args[0].type);
    try std.testing.expect(!set_voltage.args[0].optional);
    try std.testing.expectEqual(api.ArgType.list, set_voltage.args[1].type);
    try std.testing.expectEqual(@as(?api.ReadShape, null), set_voltage.read);

    const set_source = psu.commands[1];
    const source = set_source.args[0];
    try std.testing.expectEqual(api.ArgType.option, source.type);
    try std.testing.expect(source.optional);
    try std.testing.expectEqualStrings("BUS", source.default.?.scalar.string);
    try std.testing.expectEqual(@as(usize, 3), source.options.len);
    for ([_][]const u8{ "IMM", "EXT", "BUS" }, source.options) |expected, option| try std.testing.expectEqualStrings(expected, option);
    const delay = set_source.args[1];
    try std.testing.expect(delay.optional);
    try std.testing.expect(delay.default == null);

    const measure = psu.commands[2];
    try std.testing.expectEqualStrings("measure", measure.name);
    try std.testing.expectEqual(api.ValueType.float, measure.read.?.list[0]);
    try std.testing.expectEqual(api.ValueType.int, measure.read.?.list[1]);

    // The broken adapter and the broken command, as precompile reports them.
    try std.testing.expectEqual(@as(usize, 2), log.pending.items.len);
    const bad = log.pending.items[0].diagnostic;
    try std.testing.expect(std.mem.endsWith(u8, bad.file_path, "bad.yaml"));
    try std.testing.expectEqual(std.meta.Tag(protocol.diagnostic.Message).wrong_type, std.meta.activeTag(bad.item.message));
    const broken = log.pending.items[1].diagnostic.item;
    try std.testing.expectEqualStrings("broken", broken.context.command_name.?);
    try std.testing.expectEqual(std.meta.Tag(protocol.diagnostic.Message).invalid_argument_type, std.meta.activeTag(broken.message));

    var missing: EventLog = .init(arena, std.testing.io);
    try std.testing.expectError(error.Diagnosed, describe(arena, std.testing.io, "/nonexistent/adapters", missing.sink()));
    try std.testing.expect(missing.pending.items[0] == .setup_error);
}

test "describes defaults with the types the adapter gives them" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const EventLog = @import("EventLog.zig");
    const testing = @import("../testing.zig");

    var workspace: testing.TestWorkspace = .init(std.testing.allocator);
    defer workspace.deinit();
    try workspace.writeFile("adapters/levels.yaml",
        \\commands:
        \\  set_levels:
        \\    write: "LEV {levels:list}[ {gain:float}][ {auto:bool}]"
        \\    args:
        \\      levels:
        \\        separator: ";"
        \\        default: ["a,b", 2, 1.0, true]
        \\      gain:
        \\        default: 1.0
        \\      auto:
        \\        default: true
    );
    const dir = try workspace.realpathAlloc("adapters");
    defer std.testing.allocator.free(dir);

    var log: EventLog = .init(arena, std.testing.io);
    const adapters = try describe(arena, std.testing.io, dir, log.sink());
    const args = adapters[0].commands[0].args;
    // An item with a comma stays one item, and 1.0 stays a float.
    const levels = args[0].default.?.list;
    try std.testing.expectEqualStrings("a,b", levels[0].string);
    try std.testing.expectEqual(@as(i64, 2), levels[1].int);
    try std.testing.expectEqual(@as(f64, 1), levels[2].float);
    try std.testing.expect(levels[3].bool);
    try std.testing.expectEqual(@as(f64, 1), args[1].default.?.scalar.float);
    try std.testing.expect(args[2].default.?.scalar.bool);
    // The page gets them typed.
    const json = try @import("serde").json.toSlice(arena, args[0].default.?);
    try std.testing.expect(std.mem.startsWith(u8, json, "{\"list\":[{\"string\":\"a,b\"},{\"int\":2},{\"float\":"));
}
