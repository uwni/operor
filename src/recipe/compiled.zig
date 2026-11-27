const std = @import("std");
const instrument = @import("../instrument.zig");
const expr = @import("../expr.zig");
const command_mod = @import("command.zig");
const database_mod = @import("database.zig");

pub const ResponseSpec = instrument.ResponseSpec;
pub const DatabaseConfig = database_mod.DatabaseConfig;

/// Column type inferred for a recorded variable from its initial value in
/// `vars` (or fixed integer type for built-ins like `$ITER`).
pub const ColumnType = enum {
    int,
    float,
    bool,
    string,
    /// Numeric list (both int and float items bind cleanly to `double precision[]`).
    float_list,
    bool_list,
    string_list,

    pub fn fromValue(val: Value) ColumnType {
        return switch (val) {
            .int => .int,
            .float => .float,
            .bool => .bool,
            .string => .string,
            .list => |list| blk: {
                const items = list.items();
                if (items.len == 0) break :blk .string_list;
                var all_num = true;
                var all_bool = true;
                for (items) |item| {
                    switch (item) {
                        .int, .float => all_bool = false,
                        .bool => all_num = false,
                        .string, .list => {
                            all_num = false;
                            all_bool = false;
                        },
                    }
                }
                if (all_num) break :blk .float_list;
                if (all_bool) break :blk .bool_list;
                break :blk .string_list;
            },
        };
    }
};

pub const Value = union(enum) {
    /// Runtime string value that either borrows arena/static bytes or owns a mutable buffer.
    pub const String = union(enum) {
        /// Caller-owned bytes; lifetime must outlive the consumer of this `Value`.
        borrowed: []const u8,
        /// Allocator-owned buffer with a logical length that may be shorter than capacity.
        owned: struct { items: []u8, len: usize },

        pub fn borrow(items_: []const u8) String {
            return .{ .borrowed = items_ };
        }

        pub fn deinit(self: *String, allocator: std.mem.Allocator) void {
            switch (self.*) {
                .borrowed => {},
                .owned => |buffer| allocator.free(buffer.items),
            }
            self.* = undefined;
        }

        pub fn items(self: String) []const u8 {
            return switch (self) {
                .borrowed => |v| v,
                .owned => |b| b.items[0..b.len],
            };
        }
    };

    /// Runtime list value that either borrows immutable items or owns a mutable backing buffer.
    pub const List = union(enum) {
        /// Caller-owned items; lifetime must outlive the consumer of this `Value`.
        borrowed: []const Value,
        /// Allocator-owned item buffer with a logical length that may be shorter than capacity.
        owned: struct { items: []Value, len: usize },

        pub fn borrow(items_: []const Value) List {
            return .{ .borrowed = items_ };
        }

        pub fn deinit(self: *List, allocator: std.mem.Allocator) void {
            switch (self.*) {
                .borrowed => {},
                .owned => |buffer| allocator.free(buffer.items),
            }
            self.* = undefined;
        }

        pub fn len(self: List) usize {
            return self.items().len;
        }

        pub fn items(self: List) []const Value {
            return switch (self) {
                .borrowed => |v| v,
                .owned => |b| b.items[0..b.len],
            };
        }

        pub fn mutItems(self: *List) []Value {
            return switch (self.*) {
                .borrowed => unreachable,
                .owned => |*b| b.items[0..b.len],
            };
        }

        pub fn ensureOwnedCapacity(self: *List, allocator: std.mem.Allocator, capacity: usize) !void {
            if (self.* == .owned and self.owned.items.len >= capacity) return;
            const old_items = self.items();
            const replacement = try allocator.alloc(Value, @max(capacity, old_items.len));
            @memcpy(replacement[0..old_items.len], old_items);
            switch (self.*) {
                .borrowed => {},
                .owned => |buffer| allocator.free(buffer.items),
            }
            self.* = .{ .owned = .{ .items = replacement, .len = old_items.len } };
        }

        pub fn setLen(self: *List, length: usize) void {
            switch (self.*) {
                .borrowed => unreachable,
                .owned => |*buffer| {
                    std.debug.assert(length <= buffer.items.len);
                    buffer.len = length;
                },
            }
        }
    };

    /// Floating-point scalar used by expressions and command rendering.
    float: f64,
    /// Integer scalar used by expressions and command rendering.
    int: i64,
    /// Boolean scalar, optionally mapped to adapter-specific text at render/parse boundaries.
    bool: bool,
    /// UTF-8/text payload; ownership is carried by the nested `String` tag.
    string: String,
    /// Ordered scalar values; nested lists are intentionally not supported by runtime slots.
    list: List,

    pub fn toResolvedValue(self: Value) expr.ResolvedValue {
        return switch (self) {
            .float => |f| .{ .float = f },
            .int => |i| .{ .int = i },
            .bool => |b| .{ .bool = b },
            .string => |s| .{ .string = s.items() },
            .list => unreachable, // lists are resolved by Context directly
        };
    }

    pub fn isEmpty(self: Value) bool {
        return switch (self) {
            .string => |s| s.items().len == 0,
            .list => |items| items.len() == 0,
            else => false,
        };
    }

    pub fn format(self: Value, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        switch (self) {
            .float => |f| try writer.print("{d}", .{f}),
            .int => |i| try writer.print("{d}", .{i}),
            .bool => |b| try writer.writeAll(if (b) "true" else "false"),
            .string => |s| try writer.writeAll(s.items()),
            .list => |list| {
                for (list.items(), 0..) |item, idx| {
                    if (idx > 0) try writer.writeAll(", ");
                    try item.format(writer);
                }
            },
        }
    }

    /// Returns a deep copy whose strings and lists are owned by `allocator`.
    pub fn dupe(self: Value, allocator: std.mem.Allocator) std.mem.Allocator.Error!Value {
        return switch (self) {
            .float, .int, .bool => self,
            .string => |s| blk: {
                const copy = try allocator.dupe(u8, s.items());
                break :blk .{ .string = .{ .owned = .{ .items = copy, .len = copy.len } } };
            },
            .list => |list| blk: {
                const src = list.items();
                const items = try allocator.alloc(Value, src.len);
                var cloned: usize = 0;
                errdefer {
                    for (items[0..cloned]) |*item| item.free(allocator);
                    allocator.free(items);
                }
                for (src, items) |item, *dst| {
                    dst.* = try item.dupe(allocator);
                    cloned += 1;
                }
                break :blk .{ .list = .{ .owned = .{ .items = items, .len = items.len } } };
            },
        };
    }

    /// Releases any memory owned by this value (from `dupe`).
    pub fn free(self: *Value, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .float, .int, .bool => {},
            .string => |*s| s.deinit(allocator),
            .list => |*list| {
                if (list.* == .owned) {
                    for (list.mutItems()) |*item| item.free(allocator);
                }
                list.deinit(allocator);
            },
        }
        self.* = undefined;
    }
};

/// Recipe instrument bound to a adapter and the subset of commands it actually uses.
pub const PrecompiledInstrument = struct {
    /// Adapter name resolved during precompile.
    adapter_name: []const u8,
    /// VISA resource address for opening the instrument.
    resource: []const u8,
    /// Stable store of precompiled command pointers referenced by this recipe instrument.
    commands: std.StringHashMap(*const command_mod.PrecompiledCommand),
    /// Suffix appended to every write command (e.g. "\n", "\r\n"); empty for
    /// none.
    write_termination: instrument.Termination,
    /// Optional adapter-level bool read/write mappings.
    bool_map: ?command_mod.BoolTextMap = null,
    /// Session options applied when the runtime opens the instrument.
    options: instrument.InstrumentOptions,
};

/// Parsed and validated recipe step ready for execution.
pub const Step = struct {
    /// Step payload: either an instrument call or a local compute expression.
    action: Action,
    /// Optional guard expression; when present, the step is skipped if the expression evaluates to 0.0.
    @"if": ?expr.Expression = null,

    pub const Action = union(enum) {
        /// Send a command to an instrument and optionally save the response.
        instrument_call: InstrumentCall,
        /// Evaluate an arithmetic expression and store the result.
        compute: Compute,
        /// Pause execution for a fixed duration.
        sleep: Sleep,
        /// A group of independent steps that may be executed in parallel.
        parallel: Parallel,
    };

    /// Where a parsed instrument response is stored after execution.
    pub const SaveResult = union(enum) {
        /// Single scalar or list slot index.
        scalar: usize,
        /// One slot index per object field, aligned to `ResponseSpec.object.fields`.
        object: []const usize,
    };

    pub const InstrumentCall = struct {
        /// Adapter command name preserved for preview and diagnostics.
        call: []const u8,
        /// Recipe instrument name preserved for preview and diagnostics.
        instrument: []const u8,
        /// Zero-based position into the executor runtime array.
        instrument_idx: usize,
        /// The instrument the command goes to: the write termination, bool
        /// texts and name of its adapter.
        target: *const PrecompiledInstrument,
        /// Precompiled command resolved during recipe precompile.
        command: *const command_mod.PrecompiledCommand,
        /// Compiled argument values aligned to `command.args`.
        args: []const command_mod.StepArg,
        /// Where to store the parsed response, if the recipe requests it.
        save_result: ?SaveResult = null,
    };

    pub const Compute = struct {
        /// Expression to evaluate (pre-parsed AST).
        expression: expr.Expression,
        /// Slot that receives the computed result.
        save_slot: usize,
    };

    pub const Sleep = struct {
        /// Duration to sleep in milliseconds.
        duration_ms: u64,
    };

    pub const Parallel = struct {
        /// Inner steps declared as independent by the user.
        steps: []Step,
    };
};

/// Task variant describing when and how steps are executed.
pub const Task = struct {
    /// Default value of `iter` when a task omits it.
    pub const default_iter = true;

    /// Display name shown in plan and log output.
    name: []const u8,
    /// When false, this task does not increment $ITER and produces no pipeline frame.
    /// Defaults to `default_iter`.
    iter: bool = default_iter,
    kind: Kind,

    pub const Kind = union(enum) {
        /// Runs steps in a loop while the condition is truthy.
        loop: LoopTask,
        /// Runs steps exactly once in order.
        sequential: SequentialTask,
        /// Runs steps once if the condition is truthy.
        conditional: ConditionalTask,
        /// Runs steps once for every combination of the values of variables.
        cross_join: CrossJoinTask,
    };

    pub fn steps(self: *const Task) []Step {
        return switch (self.kind) {
            inline else => |t| t.steps,
        };
    }
};

/// Loop task: re-executes steps while the condition remains truthy.
pub const LoopTask = struct {
    condition: expr.Expression,
    steps: []Step,
};

/// Sequential task: runs steps exactly once in declaration order.
pub const SequentialTask = struct {
    steps: []Step,
};

/// Conditional task: runs steps once when the guard expression is truthy.
pub const ConditionalTask = struct {
    @"if": expr.Expression,
    steps: []Step,
};

/// Cross join task: runs steps once for every combination of the values of
/// its variables, the last variable changing fastest, as nested loops in the
/// recipe's order would.
pub const CrossJoinTask = struct {
    axes: []const Axis,
    /// Checked before each combination, which is skipped when falsy.
    @"if": ?expr.Expression,
    steps: []Step,

    /// A variable and the values it takes.
    pub const Axis = struct {
        name: []const u8,
        /// The variable's runtime slot.
        slot: usize,
        values: []const Value,
    };

    /// Multiplies an axis size into a running combination count, saturating on overflow.
    pub fn combineCounts(count: u64, axis_len: usize) u64 {
        return count *| axis_len;
    }

    /// How many combinations there are.
    pub fn combinations(task: CrossJoinTask) u64 {
        var count: u64 = 1;
        for (task.axes) |axis| count = combineCounts(count, axis.values.len);
        return count;
    }
};

/// Runtime mode presets for the sampling pipeline.
pub const PipelineMode = enum {
    safe,
    realtime,
};

/// Optional pipeline configuration attached to a recipe.
pub const PipelineConfig = struct {
    /// Requested ring buffer size; `resolve` normalizes it to a power of two.
    buffer_size: ?usize = null,
    /// Warning threshold for current buffer usage.
    warn_usage_percent: ?u8 = null,
    /// Optional preset that changes defaults such as buffer sizing and console logging.
    mode: ?PipelineMode = null,
    /// Optional CSV file sink written by the consumer thread.
    file_path: ?[]const u8 = null,
    /// Optional PostgreSQL storage (`true`, `false`, or `{ schema, prefix }`).
    database: ?DatabaseConfig = null,
    /// Optional port for the HTTP/WebSocket API server.
    api_port: ?u16 = null,
    /// Declares which runtime variables to record as frame columns.
    /// Use `"all"` to record every recipe var plus built-ins, or list names explicitly.
    record: ?ColumnConfig = null,
    /// Optional live echo: displays these variables on a single overwriting CLI line.
    echo: ?ColumnConfig = null,

    /// Settings that take precedence over the recipe's.
    pub const Overrides = struct {
        mode: ?PipelineMode = null,
        buffer_size: ?usize = null,
        warn_usage_percent: ?u8 = null,
    };

    /// The settings a run uses: the overrides, else the recipe's, else the
    /// defaults, within their limits.
    pub const Resolved = struct {
        mode: PipelineMode,
        buffer_size: usize,
        warn_usage_percent: u8,
    };

    pub fn resolve(cfg: *const PipelineConfig, overrides: Overrides) Resolved {
        const mode = overrides.mode orelse cfg.mode orelse .safe;
        const buffer_size: usize = overrides.buffer_size orelse cfg.buffer_size orelse switch (mode) {
            .safe => 4096,
            .realtime => 8192,
        };
        const warn_usage_percent = overrides.warn_usage_percent orelse cfg.warn_usage_percent orelse 85;
        return .{
            .mode = mode,
            .buffer_size = std.math.ceilPowerOfTwo(usize, @max(buffer_size, 64)) catch @max(buffer_size, 64),
            .warn_usage_percent = if (warn_usage_percent == 0) 85 else @min(warn_usage_percent, 100),
        };
    }

    pub fn clone(
        cfg: *const PipelineConfig,
        allocator: std.mem.Allocator,
    ) !PipelineConfig {
        return .{
            .buffer_size = cfg.buffer_size,
            .warn_usage_percent = cfg.warn_usage_percent,
            .mode = cfg.mode,
            .file_path = if (cfg.file_path) |path| try allocator.dupe(u8, path) else null,
            .database = if (cfg.database) |db| try db.clone(allocator) else null,
            .api_port = cfg.api_port,
            .record = if (cfg.record) |r| try r.clone(allocator) else null,
            .echo = if (cfg.echo) |r| try r.clone(allocator) else null,
        };
    }
};

const serde_lib = @import("serde");

/// Controls which runtime variables are persisted by pipeline sinks.
pub const ColumnConfig = union(enum) {
    /// Record every recipe var and built-in variable.
    all: []const u8,
    /// Record only the listed recipe var or built-in names.
    explicit: []const []const u8,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };

    pub fn clone(self: *const ColumnConfig, allocator: std.mem.Allocator) !ColumnConfig {
        return switch (self.*) {
            .all => |value| .{ .all = try allocator.dupe(u8, value) },
            .explicit => |columns| blk: {
                const items = try allocator.alloc([]const u8, columns.len);
                for (columns, 0..) |name, idx| {
                    items[idx] = try allocator.dupe(u8, name);
                }
                break :blk .{ .explicit = items };
            },
        };
    }
};

/// Fully validated recipe ready for preview or execution.
/// Owns arena-backed data and should have a single logical owner until `deinit`.
pub const PrecompiledRecipe = struct {
    arena: std.heap.ArenaAllocator,
    /// The recipe's text, as it was compiled.
    source: []const u8,
    instruments: std.StringArrayHashMapUnmanaged(PrecompiledInstrument),
    /// The text of each adapter the instruments use, as it was compiled, by
    /// adapter name, in the order of the first instrument that uses it.
    adapter_sources: std.StringArrayHashMapUnmanaged([]const u8),
    tasks: []Task,
    /// Steps that run after the tasks, however they ended.
    teardown: []Step,
    pipeline: PipelineConfig,
    /// Runtime variable sources for pipeline columns, aligned with `pipeline.record.explicit`.
    /// `.slot` values are Context slot indices, not record column indices.
    record_bindings: []const expr.VariableBinding,
    /// Inferred column types aligned with `pipeline.record.explicit` / `record_bindings`.
    record_types: []const ColumnType = &.{},
    /// Variable bindings for the CLI echo display, aligned with `pipeline.echo.explicit`.
    echo_bindings: []const expr.VariableBinding,
    /// Optional stop condition expression; scheduler stops when this evaluates to truthy.
    stop_when: ?expr.Expression,
    /// Estimated total number of task iterations across all tasks.
    /// Null when the recipe runs indefinitely or stop conditions are dynamic.
    expected_iterations: ?u64,
    /// Maximum decimal places for float-to-string conversion in command templates.
    /// Null preserves the full f64 shortest representation.
    float_precision: ?u8,
    /// Default values for slot-based context variables at execution startup.
    initial_values: []const Value,
    /// Runtime var slot aligned list backing capacities used by `Context`.
    list_slot_capacities: []const usize,

    /// Releases all arena-owned precompiled recipe data.
    pub fn deinit(self: *PrecompiledRecipe) void {
        self.arena.deinit();
    }
};
