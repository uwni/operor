const std = @import("std");
const Translator = @import("translate_c").Translator;
const pkg = @import("build.zig.zon");
const web = @import("build/web.zig");
const lint = @import("build/lint.zig");

const BuildConfig = struct {
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    strip: ?bool,
    enable_pg: bool,
    web_ui: bool,
    test_filters: []const []const u8,
    version: std.SemanticVersion,
    build_options: *std.Build.Step.Options,
};

const Modules = struct {
    protocol: *std.Build.Module,
    messages: *std.Build.Module,
    operor: *std.Build.Module,
    store_pg: *std.Build.Module,
    settings: *std.Build.Module,
    clap: *std.Build.Module,
    known_folders: *std.Build.Module,
    visa_c: *std.Build.Module,
};

pub fn build(b: *std.Build) void {
    const cfg = readConfig(b);
    const mods = addModules(b, cfg);
    const web_types = web.addTypes(b, cfg.build_options);

    const exe = addCli(b, cfg, mods, web_types);
    const daemon_exe = addDaemon(b, cfg, mods);
    addFakeVisa(b, cfg, mods.visa_c);
    addRunStep(b, exe);
    addTests(b, cfg, mods, daemon_exe.root_module);
    lint.add(b);
}

/// Resolves target, build flags, version and shared `build_options`.
fn readConfig(b: *std.Build) BuildConfig {
    var target_query = b.standardTargetOptionsQueryOnly(.{});
    // operord listens on a Unix domain socket. Windows supports them since
    // Windows 10 1803, but Zig's default minimum Windows version is 1507.
    if (target_query.os_tag == .windows and target_query.os_version_min == null) {
        target_query.os_version_min = .{ .windows = .win10_rs4 };
    }
    const enable_pg = b.option(bool, "pg", "Build optional PostgreSQL storage backend (default: true)") orelse true;
    // The web UI (docs/daemon/web-ui.md): a Svelte app in web/, built
    // with npm and embedded in operor, which serves it with `operor web`.
    const web_ui = b.option(bool, "web", "Build the web UI into operor; needs Node.js and npm (default: true)") orelse true;

    // Build-time constants shared by both executables.
    const build_options = b.addOptions();
    build_options.addOption([]const u8, "exe_name", "operor");
    build_options.addOption([]const u8, "daemon_exe_name", "operord");
    build_options.addOption([]const u8, "version", pkg.version);
    build_options.addOption(bool, "enable_pg", enable_pg);

    return .{
        .target = b.resolveTargetQuery(target_query),
        .optimize = b.standardOptimizeOption(.{}),
        .strip = b.option(bool, "strip", "Strip debug information from the binary"),
        .enable_pg = enable_pg,
        .web_ui = web_ui,
        .test_filters = b.option([]const []const u8, "test-filter", "Skip tests that do not match filters") orelse &.{},
        .version = std.SemanticVersion.parse(pkg.version) catch unreachable,
        .build_options = build_options,
    };
}

/// Wires external dependencies and internal library modules.
fn addModules(b: *std.Build, cfg: BuildConfig) Modules {
    const serde = b.dependency("serde", .{
        .target = cfg.target,
        .optimize = cfg.optimize,
    }).module("serde");
    const known_folders = b.dependency("known_folders", .{
        .target = cfg.target,
        .optimize = cfg.optimize,
    }).module("known-folders");
    const clap = b.dependency("clap", .{
        .target = cfg.target,
        .optimize = cfg.optimize,
    }).module("clap");

    // What operord and its clients exchange, without the execution engine.
    const protocol_mod = b.addModule("protocol", .{
        .root_source_file = b.path("src/protocol/root.zig"),
        .target = cfg.target,
        .imports = &.{
            .{ .name = "serde", .module = serde },
            .{ .name = "known_folders", .module = known_folders },
        },
    });

    // Wording tables, placeholder validation and log line levels shared by the
    // CLI and the web UI.
    const messages_mod = b.addModule("messages", .{
        .root_source_file = b.path("src/messages.zig"),
        .target = cfg.target,
    });

    const operor_mod = b.addModule("operor", .{
        .root_source_file = b.path("src/root.zig"),
        .target = cfg.target,
        .link_libc = true,
        .imports = &.{
            .{ .name = "serde", .module = serde },
            .{ .name = "protocol", .module = protocol_mod },
            .{ .name = "messages", .module = messages_mod },
        },
    });
    operor_mod.addIncludePath(b.path("include/"));
    if (cfg.target.result.os.tag == .macos) {
        operor_mod.linkFramework("IOKit", .{});
        operor_mod.linkFramework("CoreFoundation", .{});
    }

    const translate_c = b.dependency("translate_c", .{});
    const visa_c: Translator = .init(translate_c, .{
        .c_source_file = b.path("src/visa/visa_c.h"),
        .target = cfg.target,
        .optimize = cfg.optimize,
    });
    visa_c.addIncludePath(b.path("include/"));
    operor_mod.addImport("visa_c", visa_c.mod);

    const ws_dep = b.dependency("websocket", .{
        .target = cfg.target,
        .optimize = cfg.optimize,
    });
    operor_mod.addImport("websocket", ws_dep.module("websocket"));

    const store_pg_mod = addStorePgModule(b, cfg, operor_mod, protocol_mod);

    // Settings loader and Env factory shared by `operor` and `operord`.
    const settings_mod = b.createModule(.{
        .root_source_file = b.path("src/settings.zig"),
        .target = cfg.target,
        .optimize = cfg.optimize,
        .imports = &.{
            .{ .name = "operor", .module = operor_mod },
            .{ .name = "protocol", .module = protocol_mod },
            .{ .name = "store_pg", .module = store_pg_mod },
        },
    });
    settings_mod.addOptions("build_options", cfg.build_options);

    return .{
        .protocol = protocol_mod,
        .messages = messages_mod,
        .operor = operor_mod,
        .store_pg = store_pg_mod,
        .settings = settings_mod,
        .clap = clap,
        .known_folders = known_folders,
        .visa_c = visa_c.mod,
    };
}

/// Optional PostgreSQL RunStore backend, isolated from the core `operor`
/// module. When `-Dpg=false`, a tiny stub is compiled instead and `pg` is
/// never imported.
fn addStorePgModule(
    b: *std.Build,
    cfg: BuildConfig,
    operor_mod: *std.Build.Module,
    protocol_mod: *std.Build.Module,
) *std.Build.Module {
    if (!cfg.enable_pg) {
        return b.createModule(.{
            .root_source_file = b.path("src/store/disabled.zig"),
            .target = cfg.target,
            .optimize = cfg.optimize,
            .imports = &.{
                .{ .name = "operor", .module = operor_mod },
                .{ .name = "protocol", .module = protocol_mod },
            },
        });
    }
    const pg = b.dependency("pg", .{
        .target = cfg.target,
        .optimize = cfg.optimize,
    }).module("pg");
    return b.createModule(.{
        .root_source_file = b.path("src/store/postgres/root.zig"),
        .target = cfg.target,
        .optimize = cfg.optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "operor", .module = operor_mod },
            .{ .name = "protocol", .module = protocol_mod },
            .{ .name = "pg", .module = pg },
        },
    });
}

/// Builds and installs the `operor` CLI executable.
fn addCli(b: *std.Build, cfg: BuildConfig, mods: Modules, web_types: *std.Build.Step) *std.Build.Step.Compile {
    const dist = if (cfg.web_ui) web.buildUi(b, web_types) else null;
    const exe = b.addExecutable(.{
        .name = "operor",
        .version = cfg.version,
        .root_module = exeModule(b, cfg, mods, web.assets(b, mods.operor, dist)),
    });
    b.installArtifact(exe);
    return exe;
}

/// Builds and installs the `operord` daemon executable.
fn addDaemon(b: *std.Build, cfg: BuildConfig, mods: Modules) *std.Build.Step.Compile {
    const daemon_exe = b.addExecutable(.{
        .name = "operord",
        .version = cfg.version,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/operord/main.zig"),
            .target = cfg.target,
            .optimize = cfg.optimize,
            .strip = cfg.strip,
            .imports = &.{
                .{ .name = "operor", .module = mods.operor },
                .{ .name = "protocol", .module = mods.protocol },
                .{ .name = "settings", .module = mods.settings },
                .{ .name = "clap", .module = mods.clap },
            },
            .link_libc = true,
        }),
    });
    daemon_exe.root_module.addOptions("build_options", cfg.build_options);
    b.installArtifact(daemon_exe);
    return daemon_exe;
}

/// Registers the `fake-visa` step: a stand-in for VISA (src/visa/fake.zig).
fn addFakeVisa(b: *std.Build, cfg: BuildConfig, visa_c: *std.Build.Module) void {
    const fake_visa = b.addLibrary(.{
        .name = "fakevisa",
        .linkage = .dynamic,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/fake_visa.zig"),
            .target = cfg.target,
            .optimize = cfg.optimize,
            .imports = &.{.{ .name = "visa_c", .module = visa_c }},
        }),
    });
    b.step("fake-visa", "Build a fake VISA library to try operor without instruments").dependOn(&b.addInstallArtifact(fake_visa, .{}).step);
}

/// Registers the `run` step forwarding `zig build run -- <args>` to `operor`.
fn addRunStep(b: *std.Build, exe: *std.Build.Step.Compile) void {
    const run_step = b.step("run", "Run operor");
    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);
    run_cmd.step.dependOn(b.getInstallStep());
    run_cmd.addPassthruArgs();
}

/// Registers the `test` step covering all library, CLI and daemon modules.
fn addTests(b: *std.Build, cfg: BuildConfig, mods: Modules, daemon_mod: *std.Build.Module) void {
    // The CLI's tests do not need the page, so they run without Node.js.
    const exe_test_module = exeModule(b, cfg, mods, web.assets(b, mods.operor, null));
    const test_modules = [_]*std.Build.Module{
        mods.protocol,
        mods.messages,
        mods.operor,
        mods.store_pg,
        mods.settings,
        exe_test_module,
        daemon_mod,
    };
    // src/reach_test.zig checks that these modules' root files reach every
    // file with tests under src/. It is one of the CLI's tests, whose module
    // only the tests build.
    exe_test_module.addOptions("test_roots", testRoots(b, &test_modules, cfg.enable_pg));
    const test_step = b.step("test", "Run tests");
    for (test_modules) |module| {
        const tests = b.addTest(.{
            .root_module = module,
            .filters = cfg.test_filters,
        });
        const run_tests = b.addRunArtifact(tests);
        // reach_test.zig reads the files under src/: a new or changed one
        // runs it again, even when the tests' binary stays the same.
        if (module == exe_test_module) addTreeInputs(b, run_tests, "src") catch |err| std.debug.panic("cannot list src: {t}", .{err});
        test_step.dependOn(&run_tests.step);
    }
}

/// The `test_roots` module of src/reach_test.zig: `src_dir`, the path of
/// src/, and `paths`, the root files of `modules` relative to it.
fn testRoots(b: *std.Build, modules: []const *std.Build.Module, enable_pg: bool) *std.Build.Step.Options {
    const options = b.addOptions();
    options.addOptionPathUntracked("src_dir", b.path("src"));
    options.addOption(bool, "enable_pg", enable_pg);
    const paths = b.allocator.alloc([]const u8, modules.len) catch @panic("OOM");
    for (modules, paths) |module, *path| {
        const root = module.root_source_file.?.src_path.sub_path;
        path.* = std.mem.cutPrefix(u8, root, "src/") orelse std.debug.panic("test root {s} is not under src/", .{root});
    }
    options.addOption([]const []const u8, "paths", paths);
    return options;
}

/// The root module of the `operor` executable.
fn exeModule(b: *std.Build, cfg: BuildConfig, mods: Modules, web_assets: *std.Build.Module) *std.Build.Module {
    const module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = cfg.target,
        .optimize = cfg.optimize,
        .strip = cfg.strip,
        .imports = &.{
            .{ .name = "operor", .module = mods.operor },
            .{ .name = "protocol", .module = mods.protocol },
            .{ .name = "settings", .module = mods.settings },
            .{ .name = "clap", .module = mods.clap },
            // Where `operor daemon install` puts the service definitions.
            .{ .name = "known_folders", .module = mods.known_folders },
            .{ .name = "web_assets", .module = web_assets },
        },
        .link_libc = true,
    });
    module.addOptions("build_options", cfg.build_options);
    return module;
}

/// Adds every file under `sub_path` of the build root as an input of `run`.
pub fn addTreeInputs(b: *std.Build, run: *std.Build.Step.Run, sub_path: []const u8) !void {
    const io = b.graph.io;
    var dir = try b.root.root_dir.handle.openDir(io, b.pathJoin(&.{ b.root.sub_path, sub_path }), .{ .iterate = true });
    defer dir.close(io);
    // The files are listed while configuring, and Zig caches the
    // configuration: each directory is a dependency of it, so that adding,
    // removing or renaming a file lists them again.
    b.dependOnDirectoryContents(b.path(sub_path));
    var walker = try dir.walk(b.allocator);
    defer walker.deinit();
    while (try walker.next(io)) |entry| switch (entry.kind) {
        .file => run.addFileInput(b.path(b.pathJoin(&.{ sub_path, entry.path }))),
        .directory => b.dependOnDirectoryContents(b.path(b.pathJoin(&.{ sub_path, entry.path }))),
        else => {},
    };
}
