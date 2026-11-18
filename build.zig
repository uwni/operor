const std = @import("std");
const Translator = @import("translate_c").Translator;
const pkg = @import("build.zig.zon");

pub fn build(b: *std.Build) !void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const strip = b.option(bool, "strip", "Strip debug information from the binary");

    const test_filters = b.option([]const []const u8, "test-filter", "Skip tests that do not match filters") orelse &.{};

    const operor_mod = b.addModule("operor", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .link_libc = true,
    });
    operor_mod.addIncludePath(b.path("include/"));

    const translate_c = b.dependency("translate_c", .{});
    const visa_c: Translator = .init(translate_c, .{
        .c_source_file = b.path("src/visa/visa_c.h"),
        .target = target,
        .optimize = optimize,
    });
    visa_c.addIncludePath(b.path("include/"));
    operor_mod.addImport("visa_c", visa_c.mod);

    const serde_dep = b.dependency("serde", .{
        .target = target,
        .optimize = optimize,
    });

    operor_mod.addImport("serde", serde_dep.module("serde"));

    const ws_dep = b.dependency("websocket", .{
        .target = target,
        .optimize = optimize,
    });
    operor_mod.addImport("websocket", ws_dep.module("websocket"));

    const semver = std.SemanticVersion.parse(pkg.version) catch unreachable;

    // Create the executable
    const exe = b.addExecutable(.{
        .name = "operor",
        .version = semver,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .strip = strip,
            .imports = &.{
                .{ .name = "operor", .module = operor_mod },
            },
            .link_libc = true,
        }),
    });

    // Inject build-time constants (exe name, version, etc.) into the CLI module.
    const build_options = b.addOptions();
    build_options.addOption([]const u8, "exe_name", exe.name);

    build_options.addOption([]const u8, "version", pkg.version);
    exe.root_module.addOptions("build_options", build_options);

    b.installArtifact(exe);

    const clap = b.dependency("clap", .{
        .target = target,
        .optimize = optimize,
    });
    exe.root_module.addImport("clap", clap.module("clap"));

    const run_step = b.step("run", "Run operor");
    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);
    run_cmd.step.dependOn(b.getInstallStep());
    // Forward `zig build run -- <args>` to the executable.
    run_cmd.addPassthruArgs();

    // Tests for the operor module
    const mod_tests = b.addTest(.{
        .root_module = operor_mod,
        .filters = test_filters,
    });

    const run_mod_tests = b.addRunArtifact(mod_tests);

    // Tests for the executable
    const exe_tests = b.addTest(.{
        .root_module = exe.root_module,
        .filters = test_filters,
    });

    const run_exe_tests = b.addRunArtifact(exe_tests);

    const test_step = b.step("test", "Run tests");
    test_step.dependOn(&run_mod_tests.step);
    test_step.dependOn(&run_exe_tests.step);
}
