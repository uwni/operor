//! The REPL's open instruments, each under a name, and the loop that reads
//! commands and runs them.
const std = @import("std");
const tty = @import("../tty.zig");
const TextRenderer = @import("../executor/TextRenderer.zig");
const repl_parser = @import("parser.zig");
const LineEditor = @import("LineEditor.zig");
const commands = @import("commands.zig");
const Failure = @import("../repl.zig").Failure;

const repl_whitespace = repl_parser.whitespace;
const State = repl_parser.State;
const ParseError = repl_parser.ParseError;
const parseCommand = repl_parser.parseCommand;
const executeCommand = commands.executeCommand;

const repl_prompt = tty.styledText("repl> ", .{.aqua});

/// Starts each error the REPL prints.
pub const err_label = tty.styledText("error:", .{.red});

/// The REPL's open instruments, each under a name, and the selected one.
pub fn Repl(comptime Backend: type) type {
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
            /// The address as it was typed.
            resource: []u8,
            /// The instrument's canonical name, which every address of it has.
            canonical: []u8,
            handle: Backend.Handle,
        };

        pub fn deinit(self: *Self) void {
            for (self.connections.items) |*connection| self.free(connection);
            self.connections.deinit(self.gpa);
            self.* = undefined;
        }

        pub fn state(self: *const Self) State {
            if (self.selected != null) return .selected;
            if (self.connections.items.len > 0) return .connected;
            return .disconnected;
        }

        fn selectedName(self: *const Self) ?[]const u8 {
            const index = self.selected orelse return null;
            return self.connections.items[index].name;
        }

        pub fn handle(self: *Self, index: usize) *Backend.Handle {
            return &self.connections.items[index].handle;
        }

        /// Opens `resource` under `name`, or else under the next free name
        /// `d<n>`, and selects it when nothing is selected. Returns the name.
        pub fn open(self: *Self, arena: std.mem.Allocator, resource: []const u8, name: ?[]const u8) ![]const u8 {
            try self.connections.ensureUnusedCapacity(self.gpa, 1);
            const owned_resource = try self.gpa.dupe(u8, resource);
            errdefer self.gpa.free(owned_resource);
            var opened = try self.backend.open(arena, resource);
            errdefer self.backend.close(&opened.handle);
            const canonical = try self.gpa.dupe(u8, opened.canonical);
            errdefer self.gpa.free(canonical);
            const owned_name = if (name) |n| try self.gpa.dupe(u8, n) else try self.automaticName();
            self.connections.appendAssumeCapacity(.{ .name = owned_name, .resource = owned_resource, .canonical = canonical, .handle = opened.handle });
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

        pub fn close(self: *Self, index: usize) void {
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
            self.gpa.free(connection.canonical);
        }

        pub fn find(self: *const Self, name: []const u8) ?usize {
            for (self.connections.items, 0..) |connection, i| {
                if (std.mem.eql(u8, connection.name, name)) return i;
            }
            return null;
        }

        /// The connection to the instrument at `resource`, an address or a
        /// canonical name: one whose canonical name or address as typed is
        /// `resource`, whatever the case, which VISA ignores.
        pub fn findResource(self: *const Self, resource: []const u8) ?usize {
            for (self.connections.items, 0..) |connection, i| {
                if (std.ascii.eqlIgnoreCase(connection.canonical, resource) or
                    std.ascii.eqlIgnoreCase(connection.resource, resource)) return i;
            }
            return null;
        }
    };
}

/// Where the REPL reads lines: edited on a terminal when there is an
/// editor, else from `reader`, after the prompt it prints.
pub const Input = struct {
    reader: *std.Io.Reader,
    editor: ?*LineEditor = null,

    /// Reads the next line after `prompt`. Returns null at the end of the
    /// input. A line longer than the REPL takes is said so and read as empty.
    pub fn readLine(input: Input, out: *std.Io.Writer, prompt: []const u8) !?[]const u8 {
        if (input.editor) |editor| return editor.editLine(prompt);
        try out.writeAll(prompt);
        try out.flush();
        const line = input.reader.takeDelimiter('\n') catch |err| switch (err) {
            error.ReadFailed => return error.ReadFailed,
            error.StreamTooLong => {
                _ = input.reader.discardDelimiterInclusive('\n') catch |discard_err| switch (discard_err) {
                    error.EndOfStream => {},
                    error.ReadFailed => return error.ReadFailed,
                };
                try out.print(err_label ++ " input line exceeds {d} bytes\n", .{LineEditor.repl_max_line_bytes});
                return "";
            },
        };
        return line orelse {
            // The end of the input ends the prompt's line.
            try out.writeAll("\n");
            return null;
        };
    }
};

/// Runs commands from `input` until its end or `quit`.
pub fn runLoop(gpa: std.mem.Allocator, input: Input, out: *std.Io.Writer, repl: anytype) !void {
    // Holds what one command allocates.
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var running = true;
    while (running) {
        _ = arena.reset(.retain_capacity);
        var prompt_buf: [128]u8 = undefined;
        const line = try input.readLine(out, buildPrompt(repl, &prompt_buf)) orelse break;
        const trimmed = std.mem.trim(u8, line, repl_whitespace);
        if (trimmed.len == 0) continue;

        // A copy, because reading another line, as `open` does to ask for
        // an index, reuses the memory the line was read into.
        const command = parseCommand(try arena.allocator().dupe(u8, trimmed)) catch |err| {
            try printParseError(out, err);
            continue;
        };

        running = executeCommand(arena.allocator(), repl, command, input, out) catch |err| switch (err) {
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

/// Prints why an operation of the backend failed.
pub fn printFailure(out: *std.Io.Writer, failure: Failure) !void {
    switch (failure) {
        .message => |message| try out.print(err_label ++ " {s}\n", .{message}),
        .events => |events| for (events) |ev| try TextRenderer.write(out, ev),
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
