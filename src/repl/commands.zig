//! The REPL's commands: what each one does with the open instruments, and
//! the help that lists them.
const std = @import("std");
const protocol = @import("protocol");
const tty = @import("../tty.zig");
const repl_parser = @import("parser.zig");
const loop = @import("loop.zig");

const repl_whitespace = repl_parser.whitespace;
const State = repl_parser.State;
const Open = repl_parser.Open;
const Command = repl_parser.Command;
const isValidName = repl_parser.isValidName;
const Settings = protocol.api.SessionSettings;
const err_label = loop.err_label;
const Input = loop.Input;

/// Executes one parsed command and returns whether the REPL should continue running.
pub fn executeCommand(
    arena: std.mem.Allocator,
    repl: anytype,
    command: Command,
    input: Input,
    out: *std.Io.Writer,
) !bool {
    switch (command) {
        .help => try printHelp(out, repl.state()),
        .quit => return false,
        .list => try handleList(arena, repl, out),
        .open => |o| try handleOpen(arena, repl, o, input, out),
        .close => |name| try handleClose(repl, name, out),
        .select => |name| try handleSelect(repl, name, out),
        .write => |w| try handleWrite(arena, repl, w.target, w.payload, out),
        .read => |target| try handleRead(arena, repl, target, out),
        .query => |q| try handleQuery(arena, repl, q.target, q.payload, out),
        .set => |s| try handleSet(arena, repl, s.target, s.payload, out),
    }
    return true;
}

fn handleOpen(
    arena: std.mem.Allocator,
    repl: anytype,
    args: Open,
    input: Input,
    out: *std.Io.Writer,
) !void {
    if (args.name) |n| {
        if (!isValidName(n)) {
            try out.print(err_label ++ " invalid name '{s}'; " ++ repl_parser.valid_name_hint ++ "\n", .{n});
            return;
        }
        if (repl.find(n) != null) {
            try out.print(err_label ++ " name '{s}' is already in use\n", .{n});
            return;
        }
    }
    const resource = args.addr orelse try pickResource(arena, repl, input, out) orelse return;
    if (repl.findResource(resource)) |index| {
        try out.print(err_label ++ " already connected to {s} ({s})\n", .{ resource, repl.connections.items[index].name });
        return;
    }
    const name = try repl.open(arena, resource, args.name);
    try out.print(comptime tty.styledText("Connected to {s} ({s})", .{.green}) ++ "\n", .{ resource, name });
}

/// Lists the instruments that are not connected, numbered, and asks for the
/// number of the one to open. Returns null when there is nothing to open or
/// the answer is not a number on the list, which it says.
fn pickResource(arena: std.mem.Allocator, repl: anytype, input: Input, out: *std.Io.Writer) !?[]const u8 {
    const resources = try repl.backend.list(arena);
    if (resources.len == 0) {
        try out.writeAll("No instruments found.\n");
        return null;
    }
    var candidates: std.ArrayList([]const u8) = .empty;
    for (resources) |resource| {
        if (repl.findResource(resource.canonical) != null) continue;
        try candidates.append(arena, resource.address);
        try out.print("  {d}) {s}\n", .{ candidates.items.len, resource.address });
    }
    if (candidates.items.len == 0) {
        try out.writeAll("All instruments already connected.\n");
        return null;
    }

    const answer = try input.readLine(out, "Enter index: ") orelse return null;
    const line = std.mem.trim(u8, answer, repl_whitespace);
    // Nothing typed, e.g. after Ctrl+C, opens nothing.
    if (line.len == 0) return null;
    const index = std.fmt.parseInt(usize, line, 10) catch {
        try out.writeAll(err_label ++ " invalid index\n");
        return null;
    };
    if (index == 0 or index > candidates.items.len) {
        try out.writeAll(err_label ++ " index out of range\n");
        return null;
    }
    return candidates.items[index - 1];
}

fn handleClose(repl: anytype, target: ?[]const u8, out: *std.Io.Writer) !void {
    const index = if (target) |name| repl.find(name) orelse {
        try out.print(err_label ++ " unknown connection '{s}'\n", .{name});
        return;
    } else repl.selected orelse {
        try out.writeAll(err_label ++ " no instrument selected; use 'close <name>'\n");
        return;
    };
    try out.print("Disconnected from {s}.\n", .{repl.connections.items[index].name});
    repl.close(index);
}

fn handleSelect(repl: anytype, target: ?[]const u8, out: *std.Io.Writer) !void {
    const name = target orelse {
        repl.selected = null;
        try out.writeAll("Deselected.\n");
        return;
    };
    repl.selected = repl.find(name) orelse {
        try out.print(err_label ++ " unknown connection '{s}'\n", .{name});
        return;
    };
    try out.print("Selected {s}.\n", .{name});
}

const no_target_msg = err_label ++ " no instrument selected; use 'select <name>' or '<name>.command ...'\n";

fn resolveTarget(repl: anytype, target: ?[]const u8, out: *std.Io.Writer) !?usize {
    if (target) |name| {
        return repl.find(name) orelse {
            try out.print(err_label ++ " unknown connection '{s}'\n", .{name});
            return null;
        };
    }
    return repl.selected orelse {
        try out.writeAll(no_target_msg);
        return null;
    };
}

fn handleWrite(arena: std.mem.Allocator, repl: anytype, target: ?[]const u8, payload: []const u8, out: *std.Io.Writer) !void {
    const index = try resolveTarget(repl, target, out) orelse return;
    try repl.backend.write(arena, repl.handle(index), payload);
    try out.writeAll("ok\n");
}

fn handleRead(arena: std.mem.Allocator, repl: anytype, target: ?[]const u8, out: *std.Io.Writer) !void {
    const index = try resolveTarget(repl, target, out) orelse return;
    try printResponse(out, try repl.backend.read(arena, repl.handle(index)));
}

fn handleQuery(arena: std.mem.Allocator, repl: anytype, target: ?[]const u8, payload: []const u8, out: *std.Io.Writer) !void {
    const index = try resolveTarget(repl, target, out) orelse return;
    try printResponse(out, try repl.backend.query(arena, repl.handle(index), payload));
}

fn handleSet(arena: std.mem.Allocator, repl: anytype, target: ?[]const u8, payload: []const u8, out: *std.Io.Writer) !void {
    const index = try resolveTarget(repl, target, out) orelse return;
    const space = std.mem.findAny(u8, payload, repl_whitespace) orelse {
        try out.writeAll(err_label ++ " usage: set <key> <value>\n");
        return;
    };
    const key = payload[0..space];
    const raw_value = std.mem.trimStart(u8, payload[space..], repl_whitespace);
    if (raw_value.len == 0) {
        try out.writeAll(err_label ++ " usage: set <key> <value>\n");
        return;
    }
    const setting = std.meta.stringToEnum(std.meta.FieldEnum(Settings), key) orelse {
        try out.print(err_label ++ " unknown setting '{s}'\n", .{key});
        return;
    };
    var settings: Settings = .{};
    switch (setting) {
        inline else => |field| {
            const Value = @typeInfo(@FieldType(Settings, @tagName(field))).optional.child;
            @field(settings, @tagName(field)) = switch (@typeInfo(Value)) {
                .int => std.fmt.parseInt(Value, raw_value, 10) catch {
                    try out.print(err_label ++ " invalid integer '{s}'\n", .{raw_value});
                    return;
                },
                .@"enum" => std.meta.stringToEnum(Value, raw_value) orelse {
                    try out.print(err_label ++ " invalid " ++ @tagName(field) ++ " '{s}' (expected " ++ comptime enumChoices(Value) ++ ")\n", .{raw_value});
                    return;
                },
                else => if (Value == []const u8) termination: {
                    // How long a termination may be is the session's rule.
                    break :termination unescape(arena, raw_value) catch |err| switch (err) {
                        error.InvalidEscape => {
                            try out.print(err_label ++ " invalid escape sequence: '{s}'\n", .{raw_value});
                            return;
                        },
                        error.OutOfMemory => |e| return e,
                    };
                } else @compileError("no parser for setting " ++ @tagName(field)),
            };
        },
    }
    try repl.backend.set(arena, repl.handle(index), settings);
    try out.writeAll("ok\n");
}

fn enumChoices(comptime E: type) []const u8 {
    const names = @typeInfo(E).@"enum".field_names;
    comptime var out: []const u8 = "";
    inline for (names, 0..) |name, i| {
        if (i > 0) out = out ++ (if (i + 1 == names.len) ", or " else ", ");
        out = out ++ name;
    }
    return out;
}

fn unescape(arena: std.mem.Allocator, input: []const u8) error{ InvalidEscape, OutOfMemory }![]const u8 {
    var out: std.ArrayList(u8) = try .initCapacity(arena, input.len);
    var i: usize = 0;
    while (i < input.len) {
        if (input[i] == '\\' and i + 1 < input.len) {
            out.appendAssumeCapacity(switch (input[i + 1]) {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '\\' => '\\',
                else => return error.InvalidEscape,
            });
            i += 2;
        } else {
            out.appendAssumeCapacity(input[i]);
            i += 1;
        }
    }
    return out.items;
}

/// Handles the `list` command: shows all resources without numbering.
/// Connected resources display their name; selected one is highlighted.
fn handleList(arena: std.mem.Allocator, repl: anytype, out: *std.Io.Writer) !void {
    const resources = try repl.backend.list(arena);
    if (resources.len == 0) {
        try out.writeAll("No instruments found.\n");
        return;
    }
    for (resources) |resource| {
        const index = repl.findResource(resource.canonical) orelse {
            try out.print("  {s}\n", .{resource.address});
            continue;
        };
        const name = repl.connections.items[index].name;
        if (repl.selected == index) {
            try out.print("  " ++ comptime tty.styledText("{s}) {s}", .{ .bold, .green }) ++ "\n", .{ name, resource.address });
        } else {
            try out.print("  " ++ comptime tty.styledText("{s}) {s}", .{.yellow}) ++ "\n", .{ name, resource.address });
        }
    }
}

/// Prints the list of supported REPL commands based on connection state.
pub fn printHelp(out: *std.Io.Writer, current_state: State) !void {
    switch (current_state) {
        .disconnected => try out.writeAll(
            \\Commands:
            \\  list               List current connections.
            \\  open [<addr>]      Connect by address, or scan interactively.
            \\                     Use 'open <addr> as <name>' to assign a name.
            \\  help               Show this help text.
            \\  quit               Leave the REPL.
            \\
        ),
        .connected => try out.writeAll(
            \\Commands:
            \\  <name>.write <cmd> Send a command to a named instrument.
            \\  <name>.read        Read a response from a named instrument.
            \\  <name>.query <cmd> Send a command and read the response.
            \\  <name>.set <k> <v> Set an instrument option (e.g. write_termination \n).
            \\  select <name>      Select an instrument for direct commands.
            \\  list               List current connections.
            \\  open [<addr>]      Connect to another instrument.
            \\  close <name>       Disconnect a named instrument.
            \\  help               Show this help text.
            \\  quit               Leave the REPL.
            \\
        ),
        .selected => try out.writeAll(
            \\Commands:
            \\  write <command>    Send a command to the selected instrument.
            \\  read               Read a response from the selected instrument.
            \\  query <command>    Send a command and read the response.
            \\  set <key> <value>  Set an instrument option (e.g. write_termination \n).
            \\  <name>.write <cmd> Send a command to a named instrument.
            \\  <name>.read        Read a response from a named instrument.
            \\  <name>.query <cmd> Send a command and read the response.
            \\  <name>.set <k> <v> Set an instrument option on a named instrument.
            \\  select [<name>]    Switch or deselect the active instrument.
            \\  list               List current connections.
            \\  open [<addr>]      Connect to another instrument.
            \\  close [<name>]     Disconnect (default: selected).
            \\  help               Show this help text.
            \\  quit               Leave the REPL.
            \\
        ),
    }
}

/// Writes a response to the terminal, preserving existing trailing newlines when present.
fn printResponse(out: *std.Io.Writer, response: []const u8) !void {
    if (response.len == 0) {
        try out.writeAll("(empty)\n");
        return;
    }

    try out.writeAll(response);
    if (response[response.len - 1] != '\n') {
        try out.writeAll("\n");
    }
}

test "unescape termination literals" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try std.testing.expectEqualStrings("\n", try unescape(arena, "\\n"));
    try std.testing.expectEqualStrings("\r\n", try unescape(arena, "\\r\\n"));
    try std.testing.expectEqualStrings("\\", try unescape(arena, "\\\\"));
    try std.testing.expectError(error.InvalidEscape, unescape(arena, "\\x"));
    // The session decides how long a termination may be.
    try std.testing.expectEqualStrings("abcde", try unescape(arena, "abcde"));
}
