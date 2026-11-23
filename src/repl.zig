//! `operor repl`: a prompt for sending commands to instruments by hand. The
//! instruments are reached through a backend: `LocalBackend` opens them in
//! this process, and `RemoteBackend` has operord open them as interactive
//! sessions, so that no run of operord uses them at the same time.
const std = @import("std");
const protocol = @import("protocol");
const tty = @import("tty.zig");
const TextRenderer = @import("executor/TextRenderer.zig");
const repl_parser = @import("repl/parser.zig");
const LineEditor = @import("repl/LineEditor.zig");

pub const LocalBackend = @import("repl/LocalBackend.zig");
pub const RemoteBackend = @import("repl/RemoteBackend.zig");

const repl_prompt = tty.styledText("repl> ", .{.aqua});
const err_label = tty.styledText("error:", .{.red});
const repl_whitespace = repl_parser.whitespace;
const State = repl_parser.State;
const Open = repl_parser.Open;
const Command = repl_parser.Command;
const ParseError = repl_parser.ParseError;
const parseCommand = repl_parser.parseCommand;
const isValidName = repl_parser.isValidName;
const Settings = protocol.api.SessionSettings;

/// Recommended stdin buffer size for line-oriented REPL input.
pub const stdin_buffer_bytes: usize = LineEditor.repl_max_line_bytes + 1;

/// Why an operation of a backend failed.
///
/// A backend reaches the instruments for the REPL. It has a `Handle` type
/// for an open instrument, a `failure` field of this type, and these
/// methods, which allocate what they return in `arena`:
///
///     list(backend, arena) ![]const []const u8
///     open(backend, arena, resource) !Handle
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

/// Reads commands from `reader` until `quit` or the end of the input, and
/// runs them on the instruments that `backend` reaches. Opens `resource`
/// first when it is given; when that fails, says why and returns
/// `error.Diagnosed`.
pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    backend: anytype,
    resource: ?[]const u8,
    reader: *std.Io.Reader,
    out: *std.Io.Writer,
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
    if (std.Io.File.stdin().isTty(io) catch false) {
        var editor = LineEditor.init(gpa, std.Io.File.stdin(), out);
        defer editor.deinit();
        try runLoop(gpa, reader, out, &repl, &editor);
    } else {
        try runLoop(gpa, reader, out, &repl, null);
    }
}

/// The REPL's open instruments, each under a name, and the selected one.
fn Repl(comptime Backend: type) type {
    return struct {
        const Self = @This();

        gpa: std.mem.Allocator,
        backend: *Backend,
        connections: std.ArrayList(Connection) = .empty,
        selected: ?usize = null,
        /// Number of the next automatic name, `d<n>`.
        next_id: usize = 1,

        const Connection = struct {
            name: []u8,
            resource: []u8,
            handle: Backend.Handle,
        };

        fn deinit(self: *Self) void {
            for (self.connections.items) |*connection| self.free(connection);
            self.connections.deinit(self.gpa);
            self.* = undefined;
        }

        fn state(self: *const Self) State {
            if (self.selected != null) return .selected;
            if (self.connections.items.len > 0) return .connected;
            return .disconnected;
        }

        fn selectedName(self: *const Self) ?[]const u8 {
            const index = self.selected orelse return null;
            return self.connections.items[index].name;
        }

        fn handle(self: *Self, index: usize) *Backend.Handle {
            return &self.connections.items[index].handle;
        }

        /// Opens `resource` under `name`, or else under the next free name
        /// `d<n>`, and selects it when nothing is selected. Returns the name.
        fn open(self: *Self, arena: std.mem.Allocator, resource: []const u8, name: ?[]const u8) ![]const u8 {
            try self.connections.ensureUnusedCapacity(self.gpa, 1);
            const owned_resource = try self.gpa.dupe(u8, resource);
            errdefer self.gpa.free(owned_resource);
            var opened = try self.backend.open(arena, resource);
            errdefer self.backend.close(&opened);
            const owned_name = if (name) |n| try self.gpa.dupe(u8, n) else try self.automaticName();
            self.connections.appendAssumeCapacity(.{ .name = owned_name, .resource = owned_resource, .handle = opened });
            if (self.selected == null) self.selected = self.connections.items.len - 1;
            return owned_name;
        }

        /// The next name `d<n>` that no connection has.
        fn automaticName(self: *Self) ![]u8 {
            while (true) {
                const name = try self.gpa.print("d{d}", .{self.next_id});
                self.next_id += 1;
                if (self.find(name) == null) return name;
                self.gpa.free(name);
            }
        }

        fn close(self: *Self, index: usize) void {
            if (self.selected) |selected| {
                if (selected == index) {
                    self.selected = null;
                } else if (selected > index) {
                    self.selected = selected - 1;
                }
            }
            var connection = self.connections.orderedRemove(index);
            self.free(&connection);
        }

        fn free(self: *Self, connection: *Connection) void {
            self.backend.close(&connection.handle);
            self.gpa.free(connection.name);
            self.gpa.free(connection.resource);
        }

        fn find(self: *const Self, name: []const u8) ?usize {
            for (self.connections.items, 0..) |connection, i| {
                if (std.mem.eql(u8, connection.name, name)) return i;
            }
            return null;
        }

        fn findResource(self: *const Self, resource: []const u8) ?usize {
            for (self.connections.items, 0..) |connection, i| {
                if (std.mem.eql(u8, connection.resource, resource)) return i;
            }
            return null;
        }
    };
}

/// Runs the command prompt loop until EOF or a quit command is received.
/// When `editor` is non-null, uses interactive line editing via tty;
/// otherwise falls back to plain line-oriented reading from `reader`.
fn runLoop(
    gpa: std.mem.Allocator,
    reader: *std.Io.Reader,
    out: *std.Io.Writer,
    repl: anytype,
    editor: ?*LineEditor,
) !void {
    // Holds what one command allocates.
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var running = true;
    while (running) {
        _ = arena.reset(.retain_capacity);
        var prompt_buf: [128]u8 = undefined;
        const prompt = buildPrompt(repl, &prompt_buf);

        const line: ?[]const u8 = if (editor) |ed|
            try ed.editLine(prompt)
        else blk: {
            try out.writeAll(prompt);
            try out.flush();
            break :blk readLine(reader) catch |err| switch (err) {
                error.ReadFailed => return error.ReadFailed,
                error.StreamTooLong => {
                    try out.print(err_label ++ " input line exceeds {d} bytes\n", .{LineEditor.repl_max_line_bytes});
                    continue;
                },
            };
        };

        const input = line orelse {
            if (editor == null) try out.writeAll("\n");
            break;
        };

        const trimmed = std.mem.trim(u8, input, repl_whitespace);
        if (trimmed.len == 0) continue;

        const command = parseCommand(trimmed) catch |err| {
            try printParseError(out, err);
            continue;
        };

        running = executeCommand(arena.allocator(), repl, command, reader, out) catch |err| switch (err) {
            error.Failed => {
                try printFailure(out, repl.backend.failure);
                continue;
            },
            else => |e| return e,
        };
    }
}

fn buildPrompt(repl: anytype, buf: []u8) []const u8 {
    if (repl.selectedName()) |name| {
        return std.mem.print(buf, comptime tty.styledText("repl[{s}]> ", .{.aqua}), .{
            name,
        }) catch repl_prompt;
    }
    return repl_prompt;
}

/// Executes one parsed command and returns whether the REPL should continue running.
fn executeCommand(
    arena: std.mem.Allocator,
    repl: anytype,
    command: Command,
    reader: *std.Io.Reader,
    out: *std.Io.Writer,
) !bool {
    switch (command) {
        .help => try printHelp(out, repl.state()),
        .quit => return false,
        .list => try handleList(arena, repl, out),
        .open => |o| try handleOpen(arena, repl, o, reader, out),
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
    reader: *std.Io.Reader,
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
    const resource = args.addr orelse try pickResource(arena, repl, reader, out) orelse return;
    if (repl.findResource(resource) != null) {
        try out.print(err_label ++ " already connected to {s}\n", .{resource});
        return;
    }
    const name = try repl.open(arena, resource, args.name);
    try out.print(comptime tty.styledText("Connected to {s} ({s})", .{.green}) ++ "\n", .{ resource, name });
}

/// Lists the instruments that are not connected, numbered, and asks for the
/// number of the one to open. Returns null when there is nothing to open or
/// the answer is not a number on the list, which it says.
fn pickResource(arena: std.mem.Allocator, repl: anytype, reader: *std.Io.Reader, out: *std.Io.Writer) !?[]const u8 {
    const resources = try repl.backend.list(arena);
    if (resources.len == 0) {
        try out.writeAll("No instruments found.\n");
        return null;
    }
    var candidates: std.ArrayList([]const u8) = .empty;
    for (resources) |resource| {
        if (repl.findResource(resource) != null) continue;
        try candidates.append(arena, resource);
        try out.print("  {d}) {s}\n", .{ candidates.items.len, resource });
    }
    if (candidates.items.len == 0) {
        try out.writeAll("All instruments already connected.\n");
        return null;
    }

    try out.writeAll("Enter index: ");
    try out.flush();
    const line = readLine(reader) catch |err| switch (err) {
        error.ReadFailed => return error.ReadFailed,
        error.StreamTooLong => {
            try out.writeAll(err_label ++ " input too long\n");
            return null;
        },
    } orelse return null;
    const index = std.fmt.parseInt(usize, std.mem.trim(u8, line, repl_whitespace), 10) catch {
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
    const space = std.mem.indexOfAny(u8, payload, repl_whitespace) orelse {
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
            @field(settings, @tagName(field)) = switch (Value) {
                u32 => std.fmt.parseInt(u32, raw_value, 10) catch {
                    try out.print(err_label ++ " invalid integer '{s}'\n", .{raw_value});
                    return;
                },
                []const u8 => termination: {
                    // How long a termination may be is the session's rule.
                    break :termination unescape(arena, raw_value) catch |err| switch (err) {
                        error.InvalidEscape => {
                            try out.print(err_label ++ " invalid escape sequence: '{s}'\n", .{raw_value});
                            return;
                        },
                        error.OutOfMemory => |e| return e,
                    };
                },
                else => @compileError("no parser for setting " ++ @tagName(field)),
            };
        },
    }
    try repl.backend.set(arena, repl.handle(index), settings);
    try out.writeAll("ok\n");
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
        const index = repl.findResource(resource) orelse {
            try out.print("  {s}\n", .{resource});
            continue;
        };
        const name = repl.connections.items[index].name;
        if (repl.selected == index) {
            try out.print("  " ++ comptime tty.styledText("{s}) {s}", .{ .bold, .green }) ++ "\n", .{ name, resource });
        } else {
            try out.print("  " ++ comptime tty.styledText("{s}) {s}", .{.yellow}) ++ "\n", .{ name, resource });
        }
    }
}

/// Reads one newline-delimited command line from the REPL input stream.
fn readLine(reader: *std.Io.Reader) error{ ReadFailed, StreamTooLong }!?[]const u8 {
    return reader.takeDelimiter('\n') catch |err| switch (err) {
        error.ReadFailed => error.ReadFailed,
        error.StreamTooLong => {
            _ = reader.discardDelimiterInclusive('\n') catch |discard_err| switch (discard_err) {
                error.EndOfStream => {},
                error.ReadFailed => return error.ReadFailed,
            };
            return error.StreamTooLong;
        },
    };
}

fn printFailure(out: *std.Io.Writer, failure: Failure) !void {
    switch (failure) {
        .message => |message| try out.print(err_label ++ " {s}\n", .{message}),
        .events => |events| for (events) |ev| try TextRenderer.write(out, ev),
    }
}

/// Prints the list of supported REPL commands based on connection state.
fn printHelp(out: *std.Io.Writer, current_state: State) !void {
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

/// Prints a friendly parse error followed by a usage hint.
fn printParseError(out: *std.Io.Writer, err: ParseError) !void {
    const message = switch (err) {
        error.UnknownCommand => "unknown command",
        error.MissingCommandPayload => "missing command payload",
        error.UnexpectedCommandPayload => "read does not accept a payload",
    };
    try out.print(err_label ++ " {s}; type 'help' for usage\n", .{message});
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

/// A backend that records what the REPL sends, answers reads from a list,
/// and fails to open the resources it is told to.
const MockBackend = struct {
    gpa: std.mem.Allocator,
    resources: []const []const u8 = &.{},
    responses: []const []const u8 = &.{},
    next_response: usize = 0,
    /// Resources that cannot be opened, with the failure.
    unavailable: []const []const u8 = &.{},
    writes: std.ArrayList(Write) = .empty,
    /// Settings that were set, each with its strings owned.
    settings: std.ArrayList(Settings) = .empty,
    open_count: usize = 0,
    failure: Failure = undefined,

    /// The resource, owned.
    const Handle = []u8;
    const Write = struct { resource: []u8, data: []u8 };

    fn deinit(backend: *MockBackend) void {
        for (backend.writes.items) |w| {
            backend.gpa.free(w.resource);
            backend.gpa.free(w.data);
        }
        backend.writes.deinit(backend.gpa);
        for (backend.settings.items) |settings| {
            if (settings.read_termination) |t| backend.gpa.free(t);
            if (settings.write_termination) |t| backend.gpa.free(t);
        }
        backend.settings.deinit(backend.gpa);
    }

    fn list(backend: *MockBackend, _: std.mem.Allocator) ![]const []const u8 {
        return backend.resources;
    }

    fn open(backend: *MockBackend, _: std.mem.Allocator, resource: []const u8) !Handle {
        for (backend.unavailable) |unavailable| {
            if (std.mem.eql(u8, unavailable, resource)) {
                backend.failure = .{ .message = "cannot open it: run 1 is using it" };
                return error.Failed;
            }
        }
        backend.open_count += 1;
        return backend.gpa.dupe(u8, resource);
    }

    fn close(backend: *MockBackend, handle: *Handle) void {
        backend.open_count -= 1;
        backend.gpa.free(handle.*);
    }

    fn write(backend: *MockBackend, _: std.mem.Allocator, handle: *Handle, data: []const u8) !void {
        try backend.writes.ensureUnusedCapacity(backend.gpa, 1);
        const resource = try backend.gpa.dupe(u8, handle.*);
        errdefer backend.gpa.free(resource);
        backend.writes.appendAssumeCapacity(.{ .resource = resource, .data = try backend.gpa.dupe(u8, data) });
    }

    fn read(backend: *MockBackend, _: std.mem.Allocator, _: *Handle) ![]const u8 {
        if (backend.next_response == backend.responses.len) {
            backend.failure = .{ .message = "the instrument did not answer in time" };
            return error.Failed;
        }
        defer backend.next_response += 1;
        return backend.responses[backend.next_response];
    }

    fn query(backend: *MockBackend, arena: std.mem.Allocator, handle: *Handle, data: []const u8) ![]const u8 {
        try backend.write(arena, handle, data);
        return backend.read(arena, handle);
    }

    fn set(backend: *MockBackend, _: std.mem.Allocator, _: *Handle, settings: Settings) !void {
        var owned = settings;
        if (settings.read_termination) |t| owned.read_termination = try backend.gpa.dupe(u8, t);
        if (settings.write_termination) |t| owned.write_termination = try backend.gpa.dupe(u8, t);
        try backend.settings.append(backend.gpa, owned);
    }
};

/// Runs the REPL on `input` with `backend` and returns what it printed.
fn testRun(backend: *MockBackend, input: []const u8) ![]u8 {
    const gpa = std.testing.allocator;
    var reader: std.Io.Reader = .fixed(input);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    {
        var repl: Repl(MockBackend) = .{ .gpa = gpa, .backend = backend };
        defer repl.deinit();
        try runLoop(gpa, &reader, &out.writer, &repl, null);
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
        \\open USB0::INSTR as dmm
        \\set timeout_ms 5000
        \\set query_delay_ms 100
        \\set chunk_size 2048
        \\set write_termination \n
        \\set read_termination \r\n
        \\quit
        \\
    );
    defer gpa.free(output);

    // All five set commands should succeed.
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 5, "ok\n"));
    const settings = backend.settings.items;
    try std.testing.expectEqual(@as(usize, 5), settings.len);
    try std.testing.expectEqual(@as(?u32, 5000), settings[0].timeout_ms);
    try std.testing.expectEqual(@as(?u32, 100), settings[1].query_delay_ms);
    try std.testing.expectEqual(@as(?u32, 2048), settings[2].chunk_size);
    try std.testing.expectEqualStrings("\n", settings[3].write_termination.?);
    try std.testing.expectEqualStrings("\r\n", settings[4].read_termination.?);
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

test "repl set rejects unknown key" {
    const gpa = std.testing.allocator;
    var backend: MockBackend = .{ .gpa = gpa };
    defer backend.deinit();
    const output = try testRun(&backend,
        \\open USB0::INSTR as dmm
        \\set baud_rate 9600
        \\quit
        \\
    );
    defer gpa.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "unknown setting"));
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
