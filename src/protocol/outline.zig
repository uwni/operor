//! A recipe's structure as precompile sees it, returned by `recipe.preview`.
//! The web UI's flowchart editor uses this instead of duplicating precompile's
//! rules: how `call` splits into instrument and command, which variables a step
//! assigns (including `<assign>.<field>` for object results) and reads
//! (`${name}` expressions), whether parallel groups can nest, a task's `iter`
//! default and a `cross_join`'s combination count.
const std = @import("std");
const serde = @import("serde");

pub const RecipeOutline = struct {
    /// Default value of a task's `iter` when the recipe omits it.
    default_iter: bool,
    /// Whether a `parallel` step may contain another `parallel` step.
    allows_nested_parallel: bool,
    /// Whether a `parallel` step may be placed in `teardown`.
    teardown_allows_parallel: bool,
    /// Expression hints for every declared variable, constant and built-in,
    /// formatted as expressions write them (`${name}`, `$ITER`, ...).
    variables: []const []const u8,
    /// Each declared instrument and the `call` strings of its adapter's commands.
    instruments: []const InstrumentOutline,
    /// Tasks in the recipe's order.
    tasks: []const TaskOutline,
    /// Every step in the recipe (tasks, parallel groups, and teardown), in order.
    steps: []const StepOutline,
};

pub const InstrumentOutline = struct {
    name: []const u8,
    commands: []const CommandCall,
};

pub const CommandCall = struct {
    name: []const u8,
    /// What a `call` step writes to invoke `name` on this instrument (`instrument.command`).
    call: []const u8,
};

pub const TaskOutline = struct {
    /// Zero-based index in `tasks`, matching `diagnostic.Context.task_idx`.
    index: usize,
    /// Whether this task counts as an iteration, with precompile's default applied.
    iter: bool,
    /// Whether a `parallel` step may be placed directly in this task's steps.
    allows_parallel: bool,
    /// Cross join summary when the task has `cross_join`; null otherwise.
    cross_join: ?CrossJoinOutline,
};

pub const CrossJoinOutline = struct {
    axes: []const CrossJoinAxisOutline,
    /// Total number of combinations, as `CrossJoinTask.combinations` computes it.
    combinations: u64,
};

pub const CrossJoinAxisOutline = struct {
    name: []const u8,
    count: usize,
    /// Expression referencing `name` (`${<name>}`).
    reference: []const u8,
};

/// Where a step sits in the recipe, using the same 0-based indices as
/// `diagnostic.Context` (`diagnosticNode` in web/src/lib/recipe/model.ts).
pub const StepPath = struct {
    task_idx: ?usize = null,
    step_idx: usize,
    group_idx: ?usize = null,
    teardown: bool = false,
};

pub const StepKind = enum {
    call,
    compute,
    sleep,
    parallel,
};

pub const StepOutline = struct {
    path: StepPath,
    kind: StepKind,
    /// For a `call` step whose `call` splits into `instrument.command`: the instrument name.
    instrument: ?[]const u8,
    /// For a `call` step whose `call` splits into `instrument.command`: the command name.
    command: ?[]const u8,
    /// For a `parallel` step: whether another `parallel` step may be placed inside it.
    allows_parallel: bool,
    /// Variables this step assigns right now (when `assign` is set): one entry for
    /// a non-object call or compute step, or one per field (`<assign>.<field>`) for
    /// a call whose command reads an object.
    assigns: []const StepOutput,
    /// What connecting this step's result (or one of its object fields) writes to
    /// the recipe: its `assign` name (current, or a unique default) and outputs.
    /// Null when the step produces no connectable result.
    connect: ?ConnectOutline,
    /// Variables this step reads, in order of appearance, as expressions parse them
    /// (call arguments, `compute`, and `if`).
    reads: []const VariableRead,
};

pub const StepOutput = struct {
    /// Object field name, or null for a whole (non-object) result.
    field: ?[]const u8,
    /// Variable name precompile binds (`<assign>` or `<assign>.<field>`).
    variable: []const u8,
    /// Expression referencing `variable` (`${<variable>}`).
    reference: []const u8,
};

pub const ConnectOutline = struct {
    /// The step's current `assign`, or a unique default chosen when unassigned.
    assign: []const u8,
    /// Every variable that must be declared in `vars` for `assign`.
    outputs: []const StepOutput,
};

pub const VariableRead = struct {
    /// Call argument name when read in an argument expression, or null when read
    /// in `compute` or `if`.
    arg: ?[]const u8,
    /// Variable name referenced in the expression.
    variable: []const u8,
};

test "recipe outline round-trips through JSON" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const sample: RecipeOutline = .{
        .default_iter = true,
        .allows_nested_parallel = false,
        .teardown_allows_parallel = true,
        .variables = &.{ "${v}", "$ITER" },
        .instruments = &.{.{
            .name = "psu",
            .commands = &.{.{ .name = "meas.volt", .call = "psu.meas.volt" }},
        }},
        .tasks = &.{.{
            .index = 0,
            .iter = true,
            .allows_parallel = true,
            .cross_join = .{
                .axes = &.{.{ .name = "v", .count = 2, .reference = "${v}" }},
                .combinations = 2,
            },
        }},
        .steps = &.{.{
            .path = .{ .task_idx = 0, .step_idx = 0 },
            .kind = .call,
            .instrument = "psu",
            .command = "meas.volt",
            .allows_parallel = false,
            .assigns = &.{.{ .field = null, .variable = "v", .reference = "${v}" }},
            .connect = .{ .assign = "v", .outputs = &.{.{ .field = null, .variable = "v", .reference = "${v}" }} },
            .reads = &.{.{ .arg = "ch", .variable = "v" }},
        }},
    };

    const json = try serde.json.toSlice(arena, sample);
    const parsed = try serde.json.fromSlice(RecipeOutline, arena, json);
    try std.testing.expectEqualDeep(sample, parsed);
}
