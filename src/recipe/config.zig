const std = @import("std");
const serde_lib = @import("serde");
const doc_parse = @import("../doc_parse.zig");
const instrument = @import("../instrument.zig");
const recipe_ir = @import("compiled.zig");

/// Scalar document value accepted in recipe argument objects.
pub const ArgScalarDoc = union(enum) {
    /// String literal preserved as-is.
    string: []const u8,
    /// Integer literal formatted back to decimal text for runtime rendering.
    int: i64,
    /// Floating-point literal formatted back to decimal text for runtime rendering.
    float: f64,
    /// Boolean literal formatted as `true` or `false`.
    bool: bool,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };
};

/// Recipe argument document value that may be a scalar or a list of scalars.
pub const ArgValueDoc = union(enum) {
    /// Single scalar argument value.
    scalar: ArgScalarDoc,
    /// Ordered list argument value.
    list: []const ArgScalarDoc,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };
};

/// Parsed instrument object straight from the recipe document.
pub const InstrumentConfig = struct {
    /// Adapter document name resolved from the configured adapter directory.
    adapter: []const u8,
    /// VISA resource address used when opening the instrument.
    resource: []const u8,
    /// Optional serial port (ASRL) overrides taking precedence over the adapter's defaults.
    serial: ?instrument.SerialSpec = null,
};

/// Boolean expression source that accepts a YAML string or bool.
///
/// Allows writing `while: true` instead of `while: "true"` in YAML.
pub const BooleanExpr = union(enum) {
    string: []const u8,
    bool: bool,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };

    /// Returns the expression string, or a fixed literal for booleans.
    pub fn source(self: BooleanExpr) []const u8 {
        return switch (self) {
            .string => |s| s,
            .bool => |b| if (b) "1" else "0",
        };
    }
};

/// Parsed step object before precompile validation.
///
/// A step is either an instrument `call`, a local `compute` expression, a `sleep_ms` pause,
/// or a `parallel` group of independent steps.
/// Both call and compute variants support an optional `if` guard expression.
pub const StepConfig = union(enum) {
    call: CallStepConfig,
    compute: ComputeStepConfig,
    sleep_ms: SleepStepConfig,
    parallel: ParallelStepConfig,

    pub const serde = .{
        .tag = serde_lib.UnionTag.untagged,
    };
};

pub const CallStepConfig = struct {
    /// Qualified command reference in `instrument.command` format.
    call: []const u8,
    /// Arguments forwarded to the adapter command template.
    args: ?std.array_hash_map.String(ArgValueDoc) = null,
    /// Context key that receives the step result (response or computed value).
    assign: ?[]const u8 = null,
    /// Guard expression; step is skipped when the result is false, zero or an empty string.
    @"if": ?BooleanExpr = null,
};

pub const ComputeStepConfig = struct {
    /// Expression to evaluate locally.
    compute: []const u8,
    /// Context key that receives the step result.
    assign: []const u8,
    /// Guard expression; step is skipped when the result is false, zero or an empty string.
    @"if": ?BooleanExpr = null,
};

pub const SleepStepConfig = struct {
    /// Duration in milliseconds.
    sleep_ms: u64,
    /// Guard expression; step is skipped when the result is false, zero or an empty string.
    @"if": ?BooleanExpr = null,
};

/// A group of steps declared as independent, enabling parallel execution.
/// Nesting parallel steps is not allowed.
pub const ParallelStepConfig = struct {
    /// Steps that may be executed concurrently.
    parallel: []StepConfig,
    /// Guard expression; the entire group is skipped when the result is false, zero or an empty string.
    @"if": ?BooleanExpr = null,
};

/// Parsed task object supporting sequential, `while`, `if` or `cross_join` variants.
pub const TaskConfig = struct {
    /// Display name for this task.
    name: []const u8,
    /// When false, this task does not increment $ITER and produces no pipeline frame.
    iter: ?bool = null,
    /// Steps to execute.
    steps: []StepConfig,
    /// When present, task loops while this expression is truthy.
    @"while": ?BooleanExpr = null,
    /// Guard expression; task steps execute only when truthy.
    @"if": ?BooleanExpr = null,
    /// Values of variables declared in `vars`: the steps run once for every
    /// combination of them, the last variable changing fastest. Not with
    /// `while`.
    cross_join: ?std.array_hash_map.String([]const ArgScalarDoc) = null,
};

/// Parsed pipeline configuration before execution-time normalization.
pub const PipelineConfig = recipe_ir.PipelineConfig;

/// Parsed top-level recipe document.
pub const RecipeConfig = struct {
    /// Named instruments available to task steps.
    instruments: std.array_hash_map.String(InstrumentConfig),
    /// Ordered task list executed by the scheduler.
    tasks: []TaskConfig,
    /// Steps that run after the tasks however they ended, also when the run
    /// failed or was cancelled, for example to switch outputs off. They do
    /// not run when the run could not be prepared.
    teardown: ?[]StepConfig = null,
    /// Optional sampling pipeline configuration.
    pipeline: ?PipelineConfig = null,
    /// Optional global stop condition checked between task iterations.
    stop_when: ?BooleanExpr = null,
    /// Immutable values available to expression compilation and constant folding.
    consts: ?std.array_hash_map.String(ArgValueDoc) = null,
    /// Mutable runtime variables stored in executor context slots.
    vars: ?std.array_hash_map.String(ArgValueDoc) = null,
    /// User-provided finite iteration estimate used for progress reporting.
    expected_iterations: ?u64 = null,
    /// Optional global decimal precision for float command rendering.
    float_precision: ?u8 = null,
};

test "parse recipe arg object values" {
    const Parsed = struct {
        args: std.array_hash_map.String(ArgValueDoc),
    };

    const gpa = std.testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();

    const content =
        \\args:
        \\  voltage: "5"
        \\  channels:
        \\    - 1
        \\    - 2
        \\  gain: 1.25
        \\  enabled: true
    ;

    const parsed = try doc_parse.parseByFormat(Parsed, .yaml, arena.allocator(), content);

    const voltage = parsed.args.get("voltage") orelse return error.TestUnexpectedResult;
    switch (voltage) {
        .scalar => |scalar| switch (scalar) {
            .string => |value| try std.testing.expectEqualStrings("5", value),
            else => return error.TestUnexpectedResult,
        },
        .list => return error.TestUnexpectedResult,
    }

    const channels = parsed.args.get("channels") orelse return error.TestUnexpectedResult;
    switch (channels) {
        .scalar => return error.TestUnexpectedResult,
        .list => |items| {
            try std.testing.expectEqual(@as(usize, 2), items.len);
            switch (items[0]) {
                .int => |value| try std.testing.expectEqual(@as(i64, 1), value),
                else => return error.TestUnexpectedResult,
            }
            switch (items[1]) {
                .int => |value| try std.testing.expectEqual(@as(i64, 2), value),
                else => return error.TestUnexpectedResult,
            }
        },
    }

    const gain = parsed.args.get("gain") orelse return error.TestUnexpectedResult;
    switch (gain) {
        .scalar => |scalar| switch (scalar) {
            .float => |value| try std.testing.expectApproxEqAbs(@as(f64, 1.25), value, 1e-9),
            else => return error.TestUnexpectedResult,
        },
        .list => return error.TestUnexpectedResult,
    }

    const enabled = parsed.args.get("enabled") orelse return error.TestUnexpectedResult;
    switch (enabled) {
        .scalar => |scalar| switch (scalar) {
            .bool => |value| try std.testing.expect(value),
            else => return error.TestUnexpectedResult,
        },
        .list => return error.TestUnexpectedResult,
    }
}
