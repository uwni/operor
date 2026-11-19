const std = @import("std");
const Translator = @import("translate_c").Translator;
const pkg = @import("build.zig.zon");

pub fn build(b: *std.Build) !void {
    var target_query = b.standardTargetOptionsQueryOnly(.{});
    // operord listens on a Unix domain socket. Windows supports them since
    // Windows 10 1803, but Zig's default minimum Windows version is 1507.
    if (target_query.os_tag == .windows and target_query.os_version_min == null) {
        target_query.os_version_min = .{ .windows = .win10_rs4 };
    }
    const target = b.resolveTargetQuery(target_query);
    const optimize = b.standardOptimizeOption(.{});
    const strip = b.option(bool, "strip", "Strip debug information from the binary");

    const test_filters = b.option([]const []const u8, "test-filter", "Skip tests that do not match filters") orelse &.{};

    const serde = b.dependency("serde", .{
        .target = target,
        .optimize = optimize,
    }).module("serde");
    const known_folders = b.dependency("known_folders", .{
        .target = target,
        .optimize = optimize,
    }).module("known-folders");
    const clap = b.dependency("clap", .{
        .target = target,
        .optimize = optimize,
    }).module("clap");

    // What operord and its clients exchange. Clients such as a GUI can use
    // this module without pulling in the execution engine.
    const protocol_mod = b.addModule("protocol", .{
        .root_source_file = b.path("src/protocol/root.zig"),
        .target = target,
        .imports = &.{
            .{ .name = "serde", .module = serde },
            .{ .name = "known_folders", .module = known_folders },
        },
    });

    const operor_mod = b.addModule("operor", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .link_libc = true,
        .imports = &.{
            .{ .name = "serde", .module = serde },
            .{ .name = "protocol", .module = protocol_mod },
        },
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

    const ws_dep = b.dependency("websocket", .{
        .target = target,
        .optimize = optimize,
    });
    operor_mod.addImport("websocket", ws_dep.module("websocket"));

    const semver = std.SemanticVersion.parse(pkg.version) catch unreachable;

    // Build-time constants shared by both executables.
    const build_options = b.addOptions();
    build_options.addOption([]const u8, "exe_name", "operor");
    build_options.addOption([]const u8, "daemon_exe_name", "operord");
    build_options.addOption([]const u8, "version", pkg.version);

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
                .{ .name = "protocol", .module = protocol_mod },
                .{ .name = "clap", .module = clap },
                // Where `operor daemon install` puts the service definitions.
                .{ .name = "known_folders", .module = known_folders },
            },
            .link_libc = true,
        }),
    });
    exe.root_module.addOptions("build_options", build_options);
    b.installArtifact(exe);

    const daemon_exe = b.addExecutable(.{
        .name = "operord",
        .version = semver,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/operord/main.zig"),
            .target = target,
            .optimize = optimize,
            .strip = strip,
            .imports = &.{
                .{ .name = "operor", .module = operor_mod },
                .{ .name = "protocol", .module = protocol_mod },
                .{ .name = "clap", .module = clap },
            },
            .link_libc = true,
        }),
    });
    daemon_exe.root_module.addOptions("build_options", build_options);
    b.installArtifact(daemon_exe);

    const run_step = b.step("run", "Run operor");
    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);
    run_cmd.step.dependOn(b.getInstallStep());
    // Forward `zig build run -- <args>` to the executable.
    run_cmd.addPassthruArgs();

    const test_step = b.step("test", "Run tests");
    for ([_]*std.Build.Module{ protocol_mod, operor_mod, exe.root_module, daemon_exe.root_module }) |module| {
        const tests = b.addTest(.{
            .root_module = module,
            .filters = test_filters,
        });
        test_step.dependOn(&b.addRunArtifact(tests).step);
    }
}
