const std = @import("std");
const Translator = @import("translate_c").Translator;
const pkg = @import("build.zig.zon");
const zlinter = @import("zlinter");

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

    // What operord and its clients exchange, without the execution engine.
    const protocol_mod = b.addModule("protocol", .{
        .root_source_file = b.path("src/protocol/root.zig"),
        .target = target,
        .imports = &.{
            .{ .name = "serde", .module = serde },
            .{ .name = "known_folders", .module = known_folders },
        },
    });

    // Wording tables, placeholder validation and log line levels shared by the
    // CLI and the web UI.
    const messages_mod = b.addModule("messages", .{
        .root_source_file = b.path("src/messages.zig"),
        .target = target,
    });

    const operor_mod = b.addModule("operor", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .link_libc = true,
        .imports = &.{
            .{ .name = "serde", .module = serde },
            .{ .name = "protocol", .module = protocol_mod },
            .{ .name = "messages", .module = messages_mod },
        },
    });
    operor_mod.addIncludePath(b.path("include/"));
    if (target.result.os.tag == .macos) {
        operor_mod.linkFramework("IOKit", .{});
        operor_mod.linkFramework("CoreFoundation", .{});
    }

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
    const enable_pg = b.option(bool, "pg", "Build optional PostgreSQL storage backend (default: true)") orelse true;
    const build_options = b.addOptions();
    build_options.addOption([]const u8, "exe_name", "operor");
    build_options.addOption([]const u8, "daemon_exe_name", "operord");
    build_options.addOption([]const u8, "version", pkg.version);
    build_options.addOption(bool, "enable_pg", enable_pg);

    // Optional PostgreSQL RunStore backend, isolated from the core `operor`
    // module. When `-Dpg=false`, a tiny stub is compiled instead and `pg` is
    // never imported.
    const store_pg_mod = if (enable_pg) blk: {
        const pg = b.dependency("pg", .{
            .target = target,
            .optimize = optimize,
        }).module("pg");
        break :blk b.createModule(.{
            .root_source_file = b.path("src/store/postgres/root.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "operor", .module = operor_mod },
                .{ .name = "protocol", .module = protocol_mod },
                .{ .name = "pg", .module = pg },
            },
        });
    } else b.createModule(.{
        .root_source_file = b.path("src/store/disabled.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "operor", .module = operor_mod },
            .{ .name = "protocol", .module = protocol_mod },
        },
    });

    // Settings loader and Env factory shared by `operor` and `operord`.
    const settings_mod = b.createModule(.{
        .root_source_file = b.path("src/settings.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "operor", .module = operor_mod },
            .{ .name = "protocol", .module = protocol_mod },
            .{ .name = "store_pg", .module = store_pg_mod },
        },
    });
    settings_mod.addOptions("build_options", build_options);

    // The web UI (docs/daemon/web-ui.md): a Svelte app in web/, built
    // with npm and embedded in operor, which serves it with `operor web`.
    const web_ui = b.option(bool, "web", "Build the web UI into operor; needs Node.js and npm (default: true)") orelse true;

    // The protocol and gateway types for the page, generated from src/protocol/,
    // src/web/api.zig and src/messages.zig. They stay in the source tree, where
    // editors and `npm run dev` see them.
    const host_protocol_mod = b.createModule(.{
        .root_source_file = b.path("src/protocol/root.zig"),
        .target = b.graph.host,
        .imports = &.{
            .{ .name = "serde", .module = b.dependency("serde", .{ .target = b.graph.host }).module("serde") },
            .{ .name = "known_folders", .module = b.dependency("known_folders", .{ .target = b.graph.host }).module("known-folders") },
        },
    });
    const host_messages_mod = b.createModule(.{
        .root_source_file = b.path("src/messages.zig"),
        .target = b.graph.host,
    });
    const protocol_ts = b.addExecutable(.{
        .name = "protocol-ts",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/web/protocol_ts.zig"),
            .target = b.graph.host,
            .imports = &.{.{ .name = "protocol", .module = host_protocol_mod }},
        }),
    });
    const gateway_ts_mod = b.createModule(.{
        .root_source_file = b.path("src/web/gateway_ts.zig"),
        .target = b.graph.host,
        .imports = &.{
            .{ .name = "messages", .module = host_messages_mod },
            .{ .name = "protocol", .module = host_protocol_mod },
        },
    });
    gateway_ts_mod.addOptions("build_options", build_options);
    const gateway_ts = b.addExecutable(.{
        .name = "gateway-ts",
        .root_module = gateway_ts_mod,
    });
    const update_web_types = b.addUpdateSourceFiles();
    update_web_types.addCopyFileToSource(b.addRunArtifact(protocol_ts).captureStdOut(.{}), "web/src/lib/protocol.gen.ts");
    update_web_types.addCopyFileToSource(b.addRunArtifact(gateway_ts).captureStdOut(.{}), "web/src/lib/gateway.gen.ts");
    b.step("web-types", "Generate web/src/lib/protocol.gen.ts and gateway.gen.ts").dependOn(&update_web_types.step);

    const exe_options: ExeModuleOptions = .{
        .target = target,
        .optimize = optimize,
        .strip = strip,
        .operor = operor_mod,
        .protocol = protocol_mod,
        .settings = settings_mod,
        .clap = clap,
        .known_folders = known_folders,
        .build_options = build_options,
    };
    const exe = b.addExecutable(.{
        .name = "operor",
        .version = semver,
        .root_module = exeModule(b, exe_options, webAssets(b, operor_mod, if (web_ui) buildWebUi(b, &update_web_types.step) else null)),
    });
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
                .{ .name = "settings", .module = settings_mod },
                .{ .name = "clap", .module = clap },
            },
            .link_libc = true,
        }),
    });
    daemon_exe.root_module.addOptions("build_options", build_options);
    b.installArtifact(daemon_exe);

    // A stand-in for VISA, to try operor without instruments (src/visa/fake.zig).
    const fake_visa = b.addLibrary(.{
        .name = "fakevisa",
        .linkage = .dynamic,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/fake_visa.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "visa_c", .module = visa_c.mod }},
        }),
    });
    b.step("fake-visa", "Build a fake VISA library to try operor without instruments").dependOn(&b.addInstallArtifact(fake_visa, .{}).step);

    const run_step = b.step("run", "Run operor");
    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);
    run_cmd.step.dependOn(b.getInstallStep());
    // Forward `zig build run -- <args>` to the executable.
    run_cmd.addPassthruArgs();

    // The CLI's tests do not need the page, so they run without Node.js.
    const exe_test_module = exeModule(b, exe_options, webAssets(b, operor_mod, null));
    const test_modules = [_]*std.Build.Module{ protocol_mod, messages_mod, operor_mod, store_pg_mod, settings_mod, exe_test_module, daemon_exe.root_module };
    // src/reach_test.zig checks that these modules' root files reach every
    // file with tests under src/. It is one of the CLI's tests, whose module
    // only the tests build.
    exe_test_module.addOptions("test_roots", testRoots(b, &test_modules, enable_pg));
    const test_step = b.step("test", "Run tests");
    for (test_modules) |module| {
        const tests = b.addTest(.{
            .root_module = module,
            .filters = test_filters,
        });
        const run_tests = b.addRunArtifact(tests);
        // reach_test.zig reads the files under src/: a new or changed one
        // runs it again, even when the tests' binary stays the same.
        if (module == exe_test_module) addTreeInputs(b, run_tests, "src") catch |err| std.debug.panic("cannot list src: {t}", .{err});
        test_step.dependOn(&run_tests.step);
    }

    addLint(b);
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

const ExeModuleOptions = struct {
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    strip: ?bool,
    operor: *std.Build.Module,
    protocol: *std.Build.Module,
    settings: *std.Build.Module,
    clap: *std.Build.Module,
    known_folders: *std.Build.Module,
    build_options: *std.Build.Step.Options,
};

/// The root module of the `operor` executable.
fn exeModule(b: *std.Build, options: ExeModuleOptions, web_assets: *std.Build.Module) *std.Build.Module {
    const module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = options.target,
        .optimize = options.optimize,
        .strip = options.strip,
        .imports = &.{
            .{ .name = "operor", .module = options.operor },
            .{ .name = "protocol", .module = options.protocol },
            .{ .name = "settings", .module = options.settings },
            .{ .name = "clap", .module = options.clap },
            // Where `operor daemon install` puts the service definitions.
            .{ .name = "known_folders", .module = options.known_folders },
            .{ .name = "web_assets", .module = web_assets },
        },
        .link_libc = true,
    });
    module.addOptions("build_options", options.build_options);
    return module;
}

/// The files Vite writes for the page. web/vite.config.ts keeps their names fixed.
const web_files = [_]struct { []const u8, []const u8 }{
    .{ "index.html", "text/html; charset=utf-8" },
    .{ "assets/index.js", "text/javascript; charset=utf-8" },
    .{ "assets/index.css", "text/css; charset=utf-8" },
};

/// Builds the page with npm into a directory of `web_files`.
fn buildWebUi(b: *std.Build, web_types: *std.Build.Step) std.Build.LazyPath {
    // Installs the packages that package-lock.json lists. The captured
    // output gives the step a result to cache, so it runs again only when
    // the lock file changes.
    const install = b.addSystemCommand(&.{ "npm", "ci", "--no-audit", "--no-fund", "--loglevel=error" });
    install.setCwd(b.path("web"));
    install.addFileInput(b.path("web/package-lock.json"));
    _ = install.captureStdOut(.{});

    const vite = b.addSystemCommand(&.{ "npm", "run", "build", "--", "--emptyOutDir", "--outDir" });
    vite.setCwd(b.path("web"));
    const dist = vite.addOutputDirectoryArg("dist");
    vite.step.dependOn(&install.step);
    vite.step.dependOn(web_types);
    // A directory argument is cached by its path, not its contents, so
    // every source file is an input of its own.
    for ([_][]const u8{ "index.html", "package.json", "package-lock.json", "tsconfig.json", "svelte.config.js", "vite.config.ts" }) |name| {
        vite.addFileInput(b.path(b.pathJoin(&.{ "web", name })));
    }
    addTreeInputs(b, vite, "web/src") catch |err| std.debug.panic("cannot list web/src: {t}", .{err});
    return dist;
}

/// Adds every file under `sub_path` of the build root as an input of `run`.
fn addTreeInputs(b: *std.Build, run: *std.Build.Step.Run, sub_path: []const u8) !void {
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

/// The `web_assets` module: the page from `dist`, or, without one, a page
/// that says the web UI was left out.
fn webAssets(b: *std.Build, operor_mod: *std.Build.Module, dist: ?std.Build.LazyPath) *std.Build.Module {
    const files = b.addWriteFiles();
    var text: []const u8 = "//! The files of the web UI that `operor web` serves.\nconst Asset = @import(\"operor\").web.Gateway.Asset;\n\n";
    if (dist) |dir| {
        _ = files.addCopyDirectory(dir, "", .{});
        text = b.fmt("{s}/// False when operor was built without the web UI.\npub const complete = true;\n\npub const assets = [_]Asset{{\n", .{text});
        for (web_files) |file| {
            text = b.fmt("{s}    .{{ .path = \"{s}\", .content_type = \"{s}\", .data = @embedFile(\"{s}\") }},\n", .{ text, file[0], file[1], file[0] });
        }
        text = b.fmt("{s}}};\n", .{text});
    } else {
        _ = files.add("index.html",
            \\<!doctype html>
            \\<meta charset="utf-8">
            \\<title>operor web</title>
            \\<p>This operor was built without the web UI (zig build -Dweb=false).</p>
            \\
        );
        text = b.fmt("{s}/// False when operor was built without the web UI.\npub const complete = false;\n\npub const assets = [_]Asset{{\n" ++
            "    .{{ .path = \"index.html\", .content_type = \"text/html; charset=utf-8\", .data = @embedFile(\"index.html\") }},\n}};\n", .{text});
    }
    const root = files.add("assets.zig", text);
    return b.createModule(.{
        .root_source_file = root,
        .imports = &.{.{ .name = "operor", .module = operor_mod }},
    });
}

pub fn addLint(b: *std.Build) void {
    const lint_cmd = b.step("lint", "Lint source code.");
    lint_cmd.dependOn(step: {
        var builder = zlinter.builder(b, .{});
        builder.addPaths(.{
            .include_files = &.{b.path("build.zig")},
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
            // contexts and local callback helpers) as namespaces (#149), and
            // falls back to const_decl whenever a cross-module, C, or comptime
            // type/function cannot be resolved.
            .const_decl = .off,
            .decl_that_is_namespace = .off,
            .decl_name_min_len = .off,
            .decl_name_max_len = .off,
        });
        builder.addRule(.{ .builtin = .function_naming }, .{
            .exclude_export = true,
        });
        builder.addRule(.{ .builtin = .file_naming }, .{});
        builder.addRule(.{ .builtin = .switch_case_ordering }, .{});
        builder.addRule(.{ .builtin = .no_unused }, .{});
        builder.addRule(.{ .builtin = .no_deprecated }, .{});
        builder.addRule(.{ .builtin = .no_orelse_unreachable }, .{});
        break :step builder.build();
    });
}
