const std = @import("std");
const zlinter = @import("zlinter");

pub fn add(b: *std.Build) void {
    const lint_cmd = b.step("lint", "Lint source code.");
    lint_cmd.dependOn(step: {
        var builder = zlinter.builder(b, .{});
        builder.addPaths(.{
            .include_files = &.{
                b.path("build.zig"),
                b.path("build/web.zig"),
                b.path("build/lint.zig"),
            },
            .include_dirs = &.{b.path("src")},
        });

        builder.addRule(.{ .builtin = .field_naming }, .{
            .error_field_min_len = .off,
            .error_field_max_len = .off,
            .enum_field_min_len = .off,
            .enum_field_max_len = .off,
            .struct_field_min_len = .off,
            .struct_field_max_len = .off,
            .union_field_min_len = .off,
            .union_field_max_len = .off,
        });
        builder.addRule(.{ .builtin = .declaration_naming }, .{
            .exclude_export = true,
            // zlinter classifies fieldless structs (including zero-sized HashMap
            // contexts and local callback helpers) as namespaces (#149), falls
            // back to const_decl whenever a cross-module, C, or comptime
            // type/function cannot be resolved, and misclassifies `[]const type`
            // slices as `type`.
            .const_decl = .off,
            .decl_that_is_namespace = .off,
            .decl_that_is_type = .off,
            .decl_name_min_len = .off,
            .decl_name_max_len = .off,
        });
        builder.addRule(.{ .builtin = .function_naming }, .{
            .exclude_export = true,
            // zlinter misclassifies `[]const type` parameters and return types as `type`.
            .function_that_returns_type = .off,
            .function_arg_that_is_type = .off,
        });
        builder.addRule(.{ .builtin = .file_naming }, .{});
        builder.addRule(.{ .builtin = .switch_case_ordering }, .{});
        builder.addRule(.{ .builtin = .no_unused }, .{});
        builder.addRule(.{ .builtin = .no_deprecated }, .{});
        builder.addRule(.{ .builtin = .no_orelse_unreachable }, .{});
        break :step builder.build();
    });
}
