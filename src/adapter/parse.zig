const std = @import("std");
const Adapter = @import("Adapter.zig");
const diagnostic = @import("../diagnostic.zig");
const doc_parse = @import("../doc_parse.zig");
const schema = @import("schema.zig");
const instrument = @import("../instrument.zig");
const testing = @import("../testing.zig");

const max_adapter_file_size: usize = 512 * 1024;

/// Raw serialized shape of a adapter document.
const AdapterDoc = struct {
    metadata: schema.AdapterMeta = .{},
    instrument: schema.InstrumentSpec = .{},
    commands: std.array_hash_map.String(CommandDoc),
};

/// Raw serialized shape of a single command entry.
const CommandDoc = struct {
    write: []const u8,
    read: ?schema.ReadSpec = null,
    description: ?[]const u8 = null,
    args: ?std.StringHashMap(schema.ArgSpec) = null,
};

/// Parses a adapter document from an already-open directory.
pub fn parseAdapterInDir(
    allocator: std.mem.Allocator,
    io: std.Io,
    dir: std.Io.Dir,
    file_name: []const u8,
    reporter: diagnostic.Reporter,
) anyerror!Adapter {
    var adapter_arena: std.heap.ArenaAllocator = .init(allocator);
    errdefer adapter_arena.deinit();
    const alloc = adapter_arena.allocator();

    const document = doc_parse.readFileInDir(AdapterDoc, alloc, io, dir, file_name, max_adapter_file_size) catch |err| {
        const message = documentMessage(err) orelse return @as(anyerror!Adapter, err);
        try failDocument(reporter, file_name, message);
        return error.AnalysisFail;
    };
    const path = try dir.realPathFileAlloc(io, file_name, alloc);

    return buildAdapter(&adapter_arena, document, path, reporter);
}

fn documentMessage(err: anyerror) ?diagnostic.Message {
    return switch (err) {
        error.FileNotFound => .adapter_not_found,
        error.SyntaxError => .syntax_error,
        error.UnsupportedFormat => .unsupported_format,
        error.WrongType => .wrong_type,
        else => null,
    };
}

fn failDocument(reporter: diagnostic.Reporter, file_name: []const u8, message: diagnostic.Message) error{OutOfMemory}!void {
    var context = reporter.context;
    context.adapter_name = file_name;
    try reporter
        .withSourceKind(.adapter_document)
        .withContext(context)
        .add(.fatal, null, message);
}

fn buildAdapter(
    adapter_arena: *std.heap.ArenaAllocator,
    document: doc_parse.Document(AdapterDoc),
    path: []const u8,
    reporter: diagnostic.Reporter,
) !Adapter {
    const alloc = adapter_arena.allocator();
    const parsed = document.value;

    var commands: std.array_hash_map.String(schema.Command) = .empty;
    var it = parsed.commands.iterator();
    while (it.next()) |entry| {
        const cmd_doc = entry.value_ptr.*;
        var command_context = reporter.context;
        command_context.command_name = entry.key_ptr.*;
        var cmd: schema.Command = try .parse(alloc, cmd_doc.write, cmd_doc.read, cmd_doc.description, reporter.withContext(command_context));
        cmd.args = cmd_doc.args;
        try commands.put(alloc, entry.key_ptr.*, cmd);
    }

    const inst = parsed.instrument;
    // All instrument settings are checked before any fails, so every problem is reported.
    const write_termination = termination(reporter, inst, .write_termination);
    const read_termination = termination(reporter, inst, .read_termination);
    const serial = if (inst.serial) |spec|
        spec.resolve(reporter.withSourceKind(.adapter_document))
    else
        instrument.SerialOptions{};

    return Adapter{
        .arena = adapter_arena.*,
        .path = path,
        .source = document.source,
        .meta = parsed.metadata,
        .instrument = inst,
        .commands = commands,
        .write_termination = try write_termination,
        .options = .{
            .timeout_ms = inst.timeout_ms,
            .read_termination = try read_termination,
            .query_delay_ms = inst.query_delay_ms orelse 0,
            .chunk_size = inst.chunk_size orelse instrument.default_chunk_size,
            .serial = try serial,
        },
    };
}

/// The termination `inst` sets as `setting`, or none; one that is too long
/// is reported.
fn termination(
    reporter: diagnostic.Reporter,
    inst: schema.InstrumentSpec,
    comptime setting: std.meta.FieldEnum(schema.InstrumentSpec),
) diagnostic.Error!instrument.Termination {
    const bytes = @field(inst, @tagName(setting)) orelse "";
    return instrument.Termination.init(bytes) catch return reporter.withSourceKind(.adapter_document).fail(null, .{ .termination_too_long = .{
        .setting = @tagName(setting),
        .len = bytes.len,
        .max_len = instrument.Termination.max_len,
    } });
}

test "parse adapter templates and placeholders" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float},(@{channels:list})"
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("set_voltage") orelse return error.TestUnexpectedResult;
    try std.testing.expect(cmd.response == null);
    try std.testing.expectEqual(@as(usize, 5), cmd.template.len);

    switch (cmd.template[1]) {
        .placeholder => |placeholder| {
            try std.testing.expectEqualStrings("voltage", placeholder.name);
            try std.testing.expectEqualStrings("float", placeholder.arg_type);
        },
        else => return error.TestUnexpectedResult,
    }
    switch (cmd.template[3]) {
        .placeholder => |placeholder| {
            try std.testing.expectEqualStrings("channels", placeholder.name);
            try std.testing.expectEqualStrings("list", placeholder.arg_type);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "parse adapter response encoding" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  measure_voltage:
        \\    write: "MEAS:VOLT?"
        \\    read: float
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("measure_voltage") orelse return error.TestUnexpectedResult;
    switch (cmd.response.?) {
        .scalar => |encoding| try std.testing.expectEqual(schema.Encoding.float, encoding),
        .list, .spread, .object => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 1), cmd.template.len);
}

test "parse adapter list response encoding" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  measure_all:
        \\    write: "MEAS:ALL?"
        \\    read: [float, float]
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("measure_all") orelse return error.TestUnexpectedResult;
    switch (cmd.response.?) {
        .scalar, .spread, .object => return error.TestUnexpectedResult,
        .list => |list| {
            try std.testing.expectEqualStrings(",", list.separator);
            try std.testing.expectEqual(@as(usize, 2), list.items.len);
            try std.testing.expectEqual(schema.Encoding.float, list.items[0]);
            try std.testing.expectEqual(schema.Encoding.float, list.items[1]);
        },
    }
}

test "parse adapter list response with custom separator" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  read_pair:
        \\    write: "PAIR?"
        \\    read:
        \\      split: ";"
        \\      items: [int, string]
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("read_pair") orelse return error.TestUnexpectedResult;
    switch (cmd.response.?) {
        .scalar, .spread, .object => return error.TestUnexpectedResult,
        .list => |list| {
            try std.testing.expectEqualStrings(";", list.separator);
            try std.testing.expectEqual(@as(usize, 2), list.items.len);
            try std.testing.expectEqual(schema.Encoding.int, list.items[0]);
            try std.testing.expectEqual(schema.Encoding.string, list.items[1]);
        },
    }
}

test "parse adapter with write termination" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\metadata:
        \\  version: "1.0"
        \\  description: PSU over serial
        \\instrument:
        \\  write_termination: "\n"
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
    );
    defer adapter.deinit();

    try std.testing.expectEqualStrings("\n", adapter.write_termination.constSlice());
}

test "parse adapter without write termination defaults to none" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  measure:
        \\    write: "MEAS?"
        \\    read: float
    );
    defer adapter.deinit();

    try std.testing.expectEqualStrings("", adapter.write_termination.constSlice());
}

test "parse adapter instrument options" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\metadata:
        \\  version: "1.0"
        \\  description: Scope over TCPIP
        \\instrument:
        \\  timeout_ms: 2500
        \\  read_termination: "\n"
        \\  write_termination: "\r\n"
        \\  query_delay_ms: 25
        \\  chunk_size: 4096
        \\  serial:
        \\    baud_rate: 115200
        \\    data_bits: 7
        \\    parity: even
        \\    stop_bits: 1.5
        \\    flow_control: rts_cts
        \\commands:
        \\  idn:
        \\    write: "*IDN?"
        \\    read: string
    );
    defer adapter.deinit();

    try std.testing.expectEqual(@as(?u32, 2500), adapter.options.timeout_ms);
    try std.testing.expectEqualStrings("\n", adapter.options.read_termination.constSlice());
    try std.testing.expectEqualStrings("\r\n", adapter.write_termination.constSlice());
    try std.testing.expectEqual(@as(u32, 25), adapter.options.query_delay_ms);
    try std.testing.expectEqual(@as(usize, 4096), adapter.options.chunk_size);
    try std.testing.expectEqual(@as(?u32, 115200), adapter.options.serial.baud_rate);
    try std.testing.expectEqual(@as(?u8, 7), adapter.options.serial.data_bits);
    try std.testing.expectEqual(@as(?instrument.SerialParity, .even), adapter.options.serial.parity);
    try std.testing.expectEqual(@as(?instrument.SerialStopBits, .@"1.5"), adapter.options.serial.stop_bits);
    try std.testing.expectEqual(@as(?instrument.SerialFlowControl, .rts_cts), adapter.options.serial.flow_control);
    try std.testing.expect(!adapter.options.serial_required);
}

test "terminations longer than a termination can be are reported, both of them" {
    const gpa = std.testing.allocator;

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var diagnostics = diagnostic.Diagnostics.init(&out.writer, "psu.yaml");
    try std.testing.expectError(error.AnalysisFail, parseTestYamlTo(gpa, diagnostics.reporter(),
        \\instrument:
        \\  write_termination: "\r\n\r\n\r"
        \\  read_termination: "\n\n\n\n\n\n"
        \\commands: {}
    ));
    try std.testing.expectEqual(@as(usize, 2), diagnostics.count);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "adapter=<test>: \x1b[4mwrite_termination\x1b[0m has \x1b[4m5\x1b[0m bytes, but a termination has at most \x1b[4m4\x1b[0m\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "adapter=<test>: \x1b[4mread_termination\x1b[0m has \x1b[4m6\x1b[0m bytes, but a termination has at most \x1b[4m4\x1b[0m\n") != null);

    // As long as one can be is fine.
    var adapter = try parseTestYaml(gpa,
        \\instrument:
        \\  write_termination: "\r\n\r\n"
        \\commands: {}
    );
    defer adapter.deinit();
    try std.testing.expectEqualStrings("\r\n\r\n", adapter.write_termination.constSlice());
}

fn parseTestYaml(allocator: std.mem.Allocator, content: []const u8) !Adapter {
    var diagnostics = diagnostic.Diagnostics.init(null, "<test>");
    return parseTestYamlTo(allocator, diagnostics.reporter(), content);
}

fn parseTestYamlTo(allocator: std.mem.Allocator, reporter: diagnostic.Reporter, content: []const u8) !Adapter {
    var adapter_arena: std.heap.ArenaAllocator = .init(allocator);
    errdefer adapter_arena.deinit();
    const alloc = adapter_arena.allocator();

    const source = try alloc.dupe(u8, content);
    const document: doc_parse.Document(AdapterDoc) = .{ .source = source, .value = try doc_parse.parseByFormat(AdapterDoc, .yaml, alloc, source) };

    return buildAdapter(&adapter_arena, document, try alloc.dupe(u8, "<test>"), reporter.withContext(.{ .adapter_name = "<test>" }));
}

test "parse adapter result owns document data independent of diagnostics" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.writeFile("adapters/psu.yaml",
        \\metadata:
        \\  description: owned adapter
        \\instrument:
        \\  manufacturer: Acme
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
        \\    args:
        \\      voltage:
        \\        precision: 2
    );

    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var diagnostics = diagnostic.Diagnostics.init(null, "recipe.yaml");

    var adapter = try parseAdapterInDir(gpa, std.testing.io, dir, "psu.yaml", diagnostics.reporter().withContext(.{ .adapter_name = "psu.yaml" }));
    defer adapter.deinit();

    try std.testing.expectEqualStrings("owned adapter", adapter.meta.description.?);
    try std.testing.expectEqualStrings("Acme", adapter.instrument.manufacturer.?);

    const cmd = adapter.commands.get("set_voltage") orelse return error.TestUnexpectedResult;
    switch (cmd.template[1]) {
        .placeholder => |placeholder| {
            try std.testing.expectEqualStrings("voltage", placeholder.name);
            try std.testing.expectEqualStrings("float", placeholder.arg_type);
        },
        else => return error.TestUnexpectedResult,
    }
    const args = cmd.args orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(?u8, 2), (args.get("voltage") orelse return error.TestUnexpectedResult).precision);
}

test "parse adapter document diagnostic does not invent byte position" {
    const gpa = std.testing.allocator;

    var workspace: testing.TestWorkspace = .init(gpa);
    defer workspace.deinit();

    try workspace.makePath("adapters");
    const adapter_dir = try workspace.realpathAlloc("adapters");
    defer gpa.free(adapter_dir);
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, adapter_dir, .{});
    defer dir.close(std.testing.io);

    var parse_arena: std.heap.ArenaAllocator = .init(gpa);
    defer parse_arena.deinit();

    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    var diagnostics = diagnostic.Diagnostics.init(&out.writer, "recipe.yaml");

    try std.testing.expectError(
        error.AnalysisFail,
        parseAdapterInDir(
            parse_arena.allocator(),
            std.testing.io,
            dir,
            "missing.yaml",
            diagnostics.reporter().withContext(.{ .instrument_name = "psu", .adapter_name = "missing.yaml" }),
        ),
    );

    try std.testing.expect(std.mem.containsAtLeast(u8, out.written(), 1, "adapter=missing.yaml: adapter not found\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, out.written(), 1, "at byte"));
}

test "parse args object form" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  set_output:
        \\    write: "OUTP {enabled:bool}"
        \\    args:
        \\      enabled:
        \\        true: "ON"
        \\        false: "OFF"
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("set_output") orelse return error.TestUnexpectedResult;
    const args = cmd.args orelse return error.TestUnexpectedResult;
    const obj = args.get("enabled") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("ON", obj.true_text.?);
    try std.testing.expectEqualStrings("OFF", obj.false_text.?);
}

test "parse args object default form" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  select_channel:
        \\    write: "INST {channel:string}"
        \\    args:
        \\      channel:
        \\        default: "1"
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("select_channel") orelse return error.TestUnexpectedResult;
    const args = cmd.args orelse return error.TestUnexpectedResult;
    const obj = args.get("channel") orelse return error.TestUnexpectedResult;
    switch (obj.default.?) {
        .scalar => |scalar| switch (scalar) {
            .string => |s| try std.testing.expectEqualStrings("1", s),
            else => return error.TestUnexpectedResult,
        },
        .list => return error.TestUnexpectedResult,
    }
}

test "parse args object precision and option values" {
    const gpa = std.testing.allocator;

    var adapter = try parseTestYaml(gpa,
        \\commands:
        \\  configure:
        \\    write: "WAV {wavelength:float};TRIG:SOUR {source:option}"
        \\    args:
        \\      wavelength:
        \\        precision: 2
        \\      source:
        \\        options:
        \\          IMM: IMM
        \\          BUS: BUS
        \\          EXT: EXT
    );
    defer adapter.deinit();

    const cmd = adapter.commands.get("configure") orelse return error.TestUnexpectedResult;
    const args = cmd.args orelse return error.TestUnexpectedResult;

    try std.testing.expectEqual(@as(?u8, 2), (args.get("wavelength") orelse return error.TestUnexpectedResult).precision);

    const source = args.get("source") orelse return error.TestUnexpectedResult;
    const options = source.options orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 3), options.count());
    try std.testing.expectEqualStrings("IMM", options.get("IMM") orelse return error.TestUnexpectedResult);
    try std.testing.expectEqualStrings("BUS", options.get("BUS") orelse return error.TestUnexpectedResult);
    try std.testing.expectEqualStrings("EXT", options.get("EXT") orelse return error.TestUnexpectedResult);
}
