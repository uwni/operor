//! Tests of interactive sessions, through clients of a TestServer whose
//! instruments are the fake VISA library's (src/visa/fake.zig).
const std = @import("std");
const protocol = @import("protocol");
const TestServer = @import("TestServer.zig");
const fake = @import("../visa/fake.zig");

const Code = protocol.rpc.Code;

test "sessions need VISA, and only their own connection can use them" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .library = "/nonexistent/visa" };
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    // The events say why, as they do when a run cannot start.
    const opened = (try client.call(arena, .@"session.open", .{ .resource = "GPIB0::1::INSTR" })).failure;
    try std.testing.expectEqual(Code.setup_failed, opened.code);
    try std.testing.expectEqualStrings("/nonexistent/visa", opened.data.?.events[0].setup_error.visa_library.path.?);

    const not_found = Code.session_not_found;
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.write", .{ .session = 1, .data = .{ .text = "*RST" } })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.query", .{ .session = 1, .data = .{ .base64 = "KklETj8=" } })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.read", .{ .session = 1 })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.set", .{ .session = 1, .settings = .{ .timeout_ms = 100 } })).failure.code);
    try std.testing.expectEqual(not_found, (try client.call(arena, .@"session.close", .{ .session = 1 })).failure.code);
}

test "a session claims the instrument's canonical name, which resources.list gives too" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    const listed = (try client.call(arena, .@"resources.list", .{})).result.resources;
    try std.testing.expectEqualStrings(fake.resources[1], listed[1].address);
    try std.testing.expectEqualStrings("USB0::0X1234::0X5678::FAKE01::INSTR", listed[1].canonical);

    const opened = (try client.call(arena, .@"session.open", .{ .resource = "tcpip0::fake-psu::instr" })).result;
    try std.testing.expectEqualStrings("TCPIP0::FAKE-PSU::INSTR", opened.canonical);
    try std.testing.expectEqualStrings(listed[0].canonical, opened.canonical);
    // The address as VISA lists it is the same instrument.
    try std.testing.expectEqual(Code.instrument_in_use, (try client.call(arena, .@"session.open", .{ .resource = listed[0].address })).failure.code);
}

test "sessions and runs refuse the same adapters and paths" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .library = "/nonexistent/visa" };
    try t.workspace.writeFile("adapters/long.yaml",
        \\instrument:
        \\  write_termination: "\r\n\r\n\r"
        \\commands:
        \\  reset:
        \\    write: "*RST"
    );
    try t.workspace.writeFile("recipes/long.yaml",
        \\instruments:
        \\  psu:
        \\    adapter: long.yaml
        \\    resource: "GPIB0::1::INSTR"
        \\pipeline:
        \\  record: all
        \\tasks:
        \\  - name: reset
        \\    steps:
        \\      - call: psu.reset
    );
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    const adapters = try t.path(arena, "adapters");
    const recipe = try t.path(arena, "recipes/long.yaml");

    // A write termination longer than a termination can be.
    const opened = (try client.call(arena, .@"session.open", .{ .resource = "GPIB0::1::INSTR", .adapter_dir = adapters, .adapter = "long.yaml" })).failure;
    const started = (try client.call(arena, .@"run.start", .{ .adapter_dir = adapters, .recipe = recipe, .dry_run = true })).failure;
    for ([_]protocol.rpc.Error(protocol.api.ErrorData){ opened, started }) |failure| {
        try std.testing.expectEqual(Code.setup_failed, failure.code);
        const too_long = failure.data.?.events[0].diagnostic.item.message.termination_too_long;
        try std.testing.expectEqualStrings("write_termination", too_long.setting);
        try std.testing.expectEqual(@as(usize, 5), too_long.len);
    }

    // A relative adapter directory.
    const relative_session = (try client.call(arena, .@"session.open", .{ .resource = "GPIB0::1::INSTR", .adapter_dir = "adapters", .adapter = "long.yaml" })).failure;
    const relative_run = (try client.call(arena, .@"run.start", .{ .adapter_dir = "adapters", .recipe = recipe })).failure;
    try std.testing.expectEqual(Code.invalid_params, relative_session.code);
    try std.testing.expectEqual(relative_run.code, relative_session.code);
    try std.testing.expectEqualStrings(relative_run.message, relative_session.message);
}

test "a session opened with an adapter calls the adapter's commands" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.workspace.writeFile("adapters/psu.yaml",
        \\metadata: {}
        \\instrument:
        \\  read_termination: "\n"
        \\  write_termination: "\n"
        \\  bool_format: { "true": "ON", "false": "OFF" }
        \\commands:
        \\  set_voltage:
        \\    write: "VOLT {voltage:float}"
        \\  get_voltage:
        \\    write: "VOLT?"
        \\    read: float
        \\  set_output:
        \\    write: "OUTP {state:bool}"
        \\  get_output:
        \\    write: "OUTP?"
        \\    read: bool
        \\  set_mode:
        \\    write: "MODE {mode:option}"
        \\    args:
        \\      mode:
        \\        options: { fixed: FIX, list: LIST }
        \\  get_mode:
        \\    write: "MODE?"
        \\    read: string
        \\  set_channels:
        \\    write: "CHAN {channels:list}"
        \\    args:
        \\      channels:
        \\        separator: ","
        \\  get_channels:
        \\    write: "CHAN?"
        \\    read: { split: ",", type: int }
        \\  get_error:
        \\    write: "SYST:ERR?"
        \\    read: "{code:int},{message:string}"
    );
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    const adapters = try t.path(arena, "adapters");
    const resource = fake.resources[0];
    const session = (try client.call(arena, .@"session.open", .{ .resource = resource, .adapter_dir = adapters, .adapter = "psu.yaml" })).result.session;

    // The arguments are formatted as a recipe formats them, and the
    // responses parsed as `read` says.
    for ([_]protocol.api.CallArg{
        .{ .name = "voltage", .value = .{ .scalar = .{ .float = 2.5 } } },
        .{ .name = "state", .value = .{ .scalar = .{ .bool = true } } },
        .{ .name = "mode", .value = .{ .scalar = .{ .string = "list" } } },
        .{ .name = "channels", .value = .{ .list = &.{ .{ .int = 1 }, .{ .int = 3 } } } },
    }, [_][]const u8{ "set_voltage", "set_output", "set_mode", "set_channels" }) |arg, command| {
        const reply = (try client.call(arena, .@"session.call", .{ .session = session, .command = command, .args = &.{arg} })).result;
        try std.testing.expect(reply.value == null);
    }
    const get = struct {
        fn value(c: *protocol.Client, a: std.mem.Allocator, s: u64, command: []const u8) !protocol.api.ReadValue {
            return (try c.call(a, .@"session.call", .{ .session = s, .command = command })).result.value.?;
        }
    };
    try std.testing.expectApproxEqAbs(@as(f64, 2.5), (try get.value(&client, arena, session, "get_voltage")).scalar.float, 1e-9);
    try std.testing.expect((try get.value(&client, arena, session, "get_output")).scalar.bool);
    try std.testing.expectEqualStrings("LIST", (try get.value(&client, arena, session, "get_mode")).scalar.string.text);
    const channels = (try get.value(&client, arena, session, "get_channels")).list;
    try std.testing.expectEqual(@as(i64, 3), channels[1].int);
    const no_error = (try get.value(&client, arena, session, "get_error")).object;
    try std.testing.expectEqualStrings("message", no_error[1].name);
    try std.testing.expectEqualStrings("No error", no_error[1].value.string.text);
    // Raw commands have the adapter's terminations too.
    try std.testing.expectEqualStrings("2.5", (try client.call(arena, .@"session.query", .{ .session = session, .data = .{ .text = "VOLT?" } })).result.data.text);

    // Arguments that do not fit come back with the diagnostics a recipe's would get.
    const missing = (try client.call(arena, .@"session.call", .{ .session = session, .command = "set_voltage" })).failure;
    try std.testing.expectEqual(Code.invalid_params, missing.code);
    try std.testing.expect(missing.data.?.events[0].diagnostic.item.message == .missing_command_argument);
    const variable = (try client.call(arena, .@"session.call", .{ .session = session, .command = "set_voltage", .args = &.{.{ .name = "voltage", .value = .{ .scalar = .{ .string = "${v}" } } }} })).failure;
    try std.testing.expectEqual(Code.invalid_params, variable.code);
    try std.testing.expectEqual(Code.invalid_params, (try client.call(arena, .@"session.call", .{ .session = session, .command = "reset" })).failure.code);
    _ = (try client.call(arena, .@"session.write", .{ .session = session, .data = .{ .text = "VOLT high" } })).result;
    const mismatch = (try client.call(arena, .@"session.call", .{ .session = session, .command = "get_voltage" })).failure;
    try std.testing.expectEqual(Code.response_mismatch, mismatch.code);
    try std.testing.expect(std.mem.indexOf(u8, mismatch.message, "\"high\"") != null);

    // The session holds the instrument; a session without an adapter has no commands.
    var other = try t.connect();
    defer other.deinit();
    try std.testing.expectEqual(Code.instrument_in_use, (try other.call(arena, .@"session.open", .{ .resource = resource })).failure.code);
    const plain = (try other.call(arena, .@"session.open", .{ .resource = fake.resources[1] })).result.session;
    try std.testing.expectEqual(Code.invalid_params, (try other.call(arena, .@"session.call", .{ .session = plain, .command = "get_voltage" })).failure.code);
    const unknown = (try other.call(arena, .@"session.open", .{ .resource = fake.resources[1], .adapter_dir = adapters, .adapter = "dmm.yaml" })).failure;
    try std.testing.expectEqual(Code.setup_failed, unknown.code);
    try std.testing.expect(unknown.data.?.events[0].diagnostic.item.message == .adapter_not_found);
}

test "sessions apply serial settings on ASRL resources and reject them on non-serial ones" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    fake.reset();
    defer fake.reset();
    var t: TestServer = undefined;
    try t.init();
    defer t.deinit();
    t.visa = .{ .functions = &fake.vtable };
    try t.workspace.writeFile("adapters/serial.yaml",
        \\instrument:
        \\  read_termination: "\n"
        \\  write_termination: "\n"
        \\  serial:
        \\    baud_rate: 115200
        \\    data_bits: 8
        \\    parity: none
        \\commands:
        \\  idn:
        \\    write: "*IDN?"
        \\    read: string
    );
    try t.start(null);
    defer t.stop() catch |err| std.debug.panic("server failed: {s}", .{@errorName(err)});

    var client = try t.connect();
    defer client.deinit();
    const adapters = try t.path(arena, "adapters");

    // Opening a serial resource applies adapter defaults and explicit overrides, and `session.set` updates them.
    const serial_session = (try client.call(arena, .@"session.open", .{
        .resource = "ASRL1::FAKE::INSTR",
        .adapter_dir = adapters,
        .adapter = "serial.yaml",
        .settings = .{ .baud_rate = 57600, .parity = .even },
    })).result.session;
    _ = (try client.call(arena, .@"session.set", .{
        .session = serial_session,
        .settings = .{ .baud_rate = 115200, .data_bits = 7, .stop_bits = .@"2", .flow_control = .rts_cts },
    })).result;
    const idn = (try client.call(arena, .@"session.call", .{ .session = serial_session, .command = "idn" })).result.value.?;
    try std.testing.expectEqualStrings(fake.identity, idn.scalar.string.text);

    // An adapter with serial defaults still opens a non-serial resource, and non-serial `session.set` works.
    const tcp_session = (try client.call(arena, .@"session.open", .{
        .resource = fake.resources[0],
        .adapter_dir = adapters,
        .adapter = "serial.yaml",
    })).result.session;
    _ = (try client.call(arena, .@"session.set", .{
        .session = tcp_session,
        .settings = .{ .timeout_ms = 2000 },
    })).result;

    // Explicitly setting a serial option on a non-serial session fails cleanly.
    const rejected = (try client.call(arena, .@"session.set", .{
        .session = tcp_session,
        .settings = .{ .baud_rate = 115200 },
    })).failure;
    try std.testing.expectEqual(Code.instrument_error, rejected.code);
    try std.testing.expect(std.mem.indexOf(u8, rejected.message, "ASRL") != null);
}
