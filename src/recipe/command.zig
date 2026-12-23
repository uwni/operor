//! A command as precompile leaves it for a run: the adapter's template as
//! literal and placeholder segments, how each placeholder is formatted, and
//! how the command renders with a step's argument values.
const std = @import("std");
const expr = @import("../expr.zig");
const recipe_ir = @import("compiled.zig");

const ResponseSpec = @import("../instrument.zig").ResponseSpec;
const ArgType = @import("../adapter/template.zig").ArgType;
const Value = recipe_ir.Value;

/// Borrowed-or-owned bytes produced by rendering a precompiled command.
pub const RenderedCommand = struct {
    /// Rendered bytes that can be sent directly to the instrument.
    bytes: []const u8,
    /// Heap allocation to free when the stack buffer was too small.
    owned: ?[]u8 = null,

    /// Releases the owned render buffer when one was allocated.
    pub fn deinit(self: *RenderedCommand, allocator: std.mem.Allocator) void {
        if (self.owned) |buffer| allocator.free(buffer);
        self.* = undefined;
    }
};

/// Arena-owned command template segment after placeholder names have been resolved to indices.
pub const CompiledSegment = union(enum) {
    /// Literal bytes copied directly into the rendered command.
    literal: []const u8,
    /// Index into `PrecompiledCommand.args` and the per-step resolved argument array.
    arg: usize,
    /// Nested segment list rendered only when at least one contained argument is non-empty.
    optional: []CompiledSegment,
};

/// Precompiled step argument expression aligned to one command placeholder.
pub const StepArg = union(enum) {
    /// Single expression evaluated to one runtime value immediately before rendering.
    scalar: expr.Expression,
    /// Expressions evaluated independently, then rendered with the placeholder's list separator.
    list: []expr.Expression,

    fn deinit(self: *StepArg, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .scalar => |*expr_value| expr_value.deinit(allocator),
            .list => |items| {
                for (items) |*expr_value| expr_value.deinit(allocator);
                allocator.free(items);
            },
        }
        self.* = undefined;
    }
};

/// Optional text mapping for boolean values.
pub const BoolTextMap = struct {
    true_text: []const u8,
    false_text: []const u8,
};

/// Key-value pair for an option arg: `key` is what the recipe specifies, `value` is the rendered SCPI string.
pub const OptionEntry = struct {
    key: []const u8,
    value: []const u8,
};

/// Per-placeholder formatting rules resolved from adapter defaults and command arg specs.
pub const ArgFormat = struct {
    bool_map: ?BoolTextMap = null,
    list_separator: ?[]const u8 = null,
    float_precision: ?u8 = null,
    option_entries: ?[]const OptionEntry = null,

    pub fn deinit(self: *ArgFormat, allocator: std.mem.Allocator) void {
        if (self.bool_map) |map| {
            allocator.free(map.true_text);
            allocator.free(map.false_text);
        }
        if (self.list_separator) |text| allocator.free(text);
        if (self.option_entries) |entries| {
            for (entries) |entry| {
                allocator.free(entry.key);
                allocator.free(entry.value);
            }
            allocator.free(entries);
        }
        self.* = undefined;
    }
};

/// Metadata for one unique placeholder in a precompiled command.
pub const CommandArg = struct {
    name: []const u8,
    type: ArgType,
    is_optional: bool,
    default: ?StepArg = null,
    format: ArgFormat = .{},
};

/// An adapter's command, precompiled. It does not depend on an instrument: a
/// run's step sends it to the step's instrument, an interactive session to
/// its own.
pub const PrecompiledCommand = struct {
    /// Borrows the key in the instrument's command table. Standalone
    /// templates used by interactive sessions have no table entry.
    name: []const u8 = "",
    /// Response parsing spec declared by the source adapter command.
    response: ?ResponseSpec,
    /// Allocator-owned compiled render segments used at execution time.
    segments: []CompiledSegment,
    /// Placeholder metadata used for validation, defaults, and rendering.
    args: []CommandArg,
    /// Errors that can occur while rendering the precompiled template.
    pub const RenderError = error{
        BufferTooSmall,
        OutOfMemory,
        InvalidOptionValue,
        MissingListSeparator,
    };

    /// Releases heap-owned template and placeholder data.
    pub fn deinit(self: *PrecompiledCommand, allocator: std.mem.Allocator) void {
        for (self.args) |*arg| {
            allocator.free(arg.name);
            if (arg.default) |*default_arg| default_arg.deinit(allocator);
            arg.format.deinit(allocator);
        }
        allocator.free(self.args);
        if (self.response) |response| response.deinit(allocator);
        freeCompiledSegments(allocator, self.segments);
        self.* = undefined;
    }

    /// Returns whether the compiled template expects a given placeholder.
    pub fn hasPlaceholder(self: *const PrecompiledCommand, name: []const u8) bool {
        return self.argIndex(name) != null;
    }

    /// Returns the stable placeholder index assigned during template compilation.
    pub fn argIndex(self: *const PrecompiledCommand, name: []const u8) ?usize {
        return for (self.args, 0..) |arg, idx| {
            if (std.mem.eql(u8, arg.name, name)) break idx;
        } else null;
    }

    /// Renders the command plus optional suffix using a stack buffer with automatic heap fallback.
    pub fn render(
        self: *const PrecompiledCommand,
        allocator: std.mem.Allocator,
        stack_buffer: []u8,
        args: []const Value,
        suffix: []const u8,
        float_precision: ?u8,
    ) RenderError!RenderedCommand {
        if (stack_buffer.len >= suffix.len) {
            const render_buffer = stack_buffer[0 .. stack_buffer.len - suffix.len];
            var w: std.Io.Writer = .fixed(render_buffer);
            renderInternal(&w, self.segments, args, self.args, float_precision) catch |err| switch (err) {
                error.WriteFailed => {
                    const owned = try renderAllocWithSuffix(allocator, self.segments, args, self.args, suffix, float_precision);
                    return .{ .bytes = owned, .owned = owned };
                },
                error.InvalidOptionValue => return error.InvalidOptionValue,
                error.MissingListSeparator => return error.MissingListSeparator,
                else => unreachable,
            };

            const rendered = w.buffered();
            const combined_len = rendered.len + suffix.len;
            @memcpy(stack_buffer[rendered.len..combined_len], suffix);
            return .{ .bytes = stack_buffer[0..combined_len] };
        }

        const owned = try renderAllocWithSuffix(allocator, self.segments, args, self.args, suffix, float_precision);
        return .{ .bytes = owned, .owned = owned };
    }
};

fn writeValueWithFormat(writer: anytype, value: Value, fmt: ArgFormat, float_precision: ?u8) !void {
    switch (value) {
        .bool => |b| {
            if (fmt.option_entries != null) return error.InvalidOptionValue;
            if (fmt.bool_map) |map| {
                try writer.writeAll(if (b) map.true_text else map.false_text);
                return;
            }
            try writer.writeAll(if (b) "true" else "false");
        },
        .float => |f| {
            if (fmt.option_entries != null) return error.InvalidOptionValue;
            if (fmt.float_precision orelse float_precision) |precision| {
                try writeFloatFixed(writer, f, precision);
            } else {
                try writer.print("{d}", .{f});
            }
        },
        .int => |i| {
            if (fmt.option_entries != null) return error.InvalidOptionValue;
            try writer.print("{d}", .{i});
        },
        .string => |s| {
            const text = s.items();
            if (fmt.option_entries) |entries| {
                for (entries) |entry| {
                    if (std.mem.eql(u8, entry.key, text)) {
                        try writer.writeAll(entry.value);
                        return;
                    }
                }
                return error.InvalidOptionValue;
            }
            try writer.writeAll(text);
        },
        .list => |items| {
            const sep = fmt.list_separator orelse return error.MissingListSeparator;
            for (items.items(), 0..) |item, idx| {
                if (idx > 0) try writer.writeAll(sep);
                // List elements inherit the same placeholder formatting rules.
                try writeValueWithFormat(writer, item, fmt, float_precision);
            }
        },
    }
}

/// Writes a float with exactly `decimal_places` digits after the decimal point,
/// using the standard library's Ryu-based decimal formatter.
fn writeFloatFixed(writer: anytype, value: f64, decimal_places: u8) !void {
    var buf: [std.fmt.float.bufferSize(.decimal, f64)]u8 = undefined;
    const formatted = std.fmt.float.render(&buf, value, .{
        .mode = .decimal,
        .precision = decimal_places,
    }) catch unreachable; // buffer is statically sized to fit any f64
    try writer.writeAll(formatted);
}

fn renderInternal(
    writer: anytype,
    segments: []const CompiledSegment,
    args: []const Value,
    arg_meta: []const CommandArg,
    float_precision: ?u8,
) !void {
    for (segments) |segment| {
        switch (segment) {
            .literal => |literal| try writer.writeAll(literal),
            .arg => |arg_idx| {
                const fmt = arg_meta[arg_idx].format;
                try writeValueWithFormat(writer, args[arg_idx], fmt, float_precision);
            },
            .optional => |inner| {
                // Optional groups are present only when at least one inner argument has content.
                const has_value = for (inner) |s| {
                    if (s == .arg and args[s.arg].isEmpty()) continue;
                    if (s == .arg) break true;
                } else false;
                if (has_value) try renderInternal(writer, inner, args, arg_meta, float_precision);
            },
        }
    }
}

fn freeCompiledSegments(allocator: std.mem.Allocator, segments: []CompiledSegment) void {
    for (segments) |segment| switch (segment) {
        .literal => |literal| allocator.free(literal),
        .arg => {},
        .optional => |inner| freeCompiledSegments(allocator, inner),
    };
    allocator.free(segments);
}

fn renderAllocWithSuffix(
    allocator: std.mem.Allocator,
    segments: []const CompiledSegment,
    args: []const Value,
    arg_meta: []const CommandArg,
    suffix: []const u8,
    float_precision: ?u8,
) PrecompiledCommand.RenderError![]u8 {
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();

    renderInternal(&out.writer, segments, args, arg_meta, float_precision) catch |err| switch (err) {
        error.WriteFailed => return error.OutOfMemory,
        error.InvalidOptionValue => return error.InvalidOptionValue,
        error.MissingListSeparator => return error.MissingListSeparator,
    };

    out.writer.writeAll(suffix) catch return error.OutOfMemory;
    return out.toOwnedSlice() catch error.OutOfMemory;
}
