//! Problems found in a recipe or adapter while it is precompiled. operord
//! sends them to clients inside `diagnostic` events; operor renders them with
//! `diagnostic.write` in the operor module.

pub const Span = struct {
    /// Byte offsets into `Diagnostic.source`.
    start: usize,
    end: usize,

    pub fn at(pos: usize) Span {
        return .{ .start = pos, .end = pos };
    }

    pub fn cover(lhs: Span, rhs: Span) Span {
        return .{ .start = lhs.start, .end = rhs.end };
    }
};

/// Where in the recipe the problem is. The indices count from 0; text shows
/// them counted from 1 (`ordinal` in root.zig).
pub const Context = struct {
    task_idx: ?usize = null,
    /// The step among the task's or the teardown's steps, or among the steps
    /// of the parallel step `group_idx`.
    step_idx: ?usize = null,
    /// Set when the step is inside a parallel step: that step's index among
    /// the task's or the teardown's steps.
    group_idx: ?usize = null,
    /// The problem is in the recipe's `teardown`; `step_idx` counts its steps.
    teardown: bool = false,
    instrument_name: ?[]const u8 = null,
    adapter_name: ?[]const u8 = null,
    command_name: ?[]const u8 = null,
    argument_name: ?[]const u8 = null,
    variable_name: ?[]const u8 = null,
};

pub const Severity = enum {
    warning,
    fatal,
};

/// What kind of text `Diagnostic.source` is.
pub const SourceKind = enum {
    recipe_document,
    adapter_document,
    expression,
    argument_expression,
    adapter_write_template,
    adapter_read_type,
};

/// The problem itself. In JSON the tag is the `kind` field, next to the
/// payload's fields: `{"kind":"unknown_variable","variable":"v"}`.
pub const Message = union(enum) {
    file_not_found,
    syntax_error,
    unsupported_format,
    wrong_type,
    partial_bool_map,
    missing_pipeline,
    missing_record_config,
    invalid_pipeline_config,
    /// `pipeline.file_path` has a name in braces other than `{run}` and
    /// `{recipe}`; `placeholder` is it with its braces.
    unknown_file_path_placeholder: struct { placeholder: []const u8 },
    /// `pipeline.database.schema` is not a valid PostgreSQL identifier.
    invalid_database_schema: struct { schema: []const u8 },
    /// `pipeline.database.prefix` cannot be sanitized into a valid table prefix.
    invalid_database_prefix: struct { prefix: []const u8 },
    /// A recorded variable name exceeds PostgreSQL's 63-byte column limit.
    database_column_too_long: struct { column: []const u8 },
    /// A recorded variable name conflicts with a reserved database column (`seq`, `recorded_at`).
    database_column_reserved: struct { column: []const u8 },
    nested_parallel_step,
    duplicate_parallel_instrument: struct { instrument: []const u8 },
    adapter_not_found,
    /// The adapter's `read_termination` or `write_termination`, `setting`,
    /// has `len` bytes, more than the `max_len` a termination can have.
    termination_too_long: struct {
        setting: []const u8,
        len: usize,
        max_len: usize,
    },
    /// A serial setting in an adapter or recipe has a value that is not valid.
    invalid_serial_setting: struct {
        setting: []const u8,
        value: []const u8,
        expected: []const u8,
    },
    instrument_not_found: struct { instrument: []const u8 },
    command_not_found: struct {
        instrument: []const u8,
        command: []const u8,
    },
    invalid_call_format: struct { call: []const u8 },
    missing_command_argument: struct { argument: []const u8 },
    unexpected_command_argument: struct { argument: []const u8 },
    record_const_not_recordable: struct { variable: []const u8 },
    unknown_variable: struct { variable: []const u8 },
    assign_to_const: struct { variable: []const u8 },
    object_assign_to_var: struct { variable: []const u8 },
    builtin_variable_conflict: struct { variable: []const u8 },
    duplicate_variable: struct { variable: []const u8 },
    duplicate_record_column: struct { column: []const u8 },
    cross_join_with_while,
    empty_cross_join: struct { variable: []const u8 },
    cross_join_value_type: struct { variable: []const u8 },
    cross_join_expression: struct { variable: []const u8 },
    invalid_expression,
    division_by_zero,

    expected_expression,
    expected_variable,
    expected_token: struct { token: []const u8 },
    unexpected_token,
    invalid_number: struct { number: []const u8 },
    unknown_function: struct { name: []const u8 },
    unterminated_string,
    unbound_variable,
    const_runtime_value,
    negative_list_index: struct { index: i64 },
    list_index_out_of_bounds: struct {
        index: i64,
        len: usize,
    },
    nested_list_value,
    invalid_stack_shape,
    stack_too_deep,

    missing_closing_brace,
    missing_closing_bracket,
    nested_optional_group,
    empty_argument,
    missing_argument_type,
    invalid_identifier: struct { identifier: []const u8 },
    invalid_argument_type: struct { arg_type: []const u8 },
    invalid_read_type: struct { read_type: []const u8 },
    missing_list_separator,
    missing_option_values,
    invalid_option_value,
    conflicting_argument_type,

    pub const serde = .{ .tag = .internal, .tag_field = "kind" };
};

pub const Diagnostic = struct {
    severity: Severity,
    context: Context = .{},
    source_kind: ?SourceKind = null,
    /// The text the problem was found in, such as an expression.
    source: ?[]const u8 = null,
    span: ?Span = null,
    message: Message,
};
