const std = @import("std");
const build_root = @import("../build.zig");

/// The files Vite writes for the page. web/vite.config.ts keeps their names fixed.
const web_files = [_][]const u8{
    "index.html",
    "assets/index.js",
    "assets/index.css",
};

/// Generates web/src/lib/protocol.gen.ts and gateway.gen.ts from Zig sources
/// and registers the `web-types` step. They stay in the source tree, where
/// editors and `npm run dev` see them.
pub fn addTypes(b: *std.Build, build_options: *std.Build.Step.Options) *std.Build.Step {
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
    return &update_web_types.step;
}

/// Builds the page with npm into a directory of `web_files`.
pub fn buildUi(b: *std.Build, web_types: *std.Build.Step) std.Build.LazyPath {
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
    build_root.addTreeInputs(b, vite, "web/src") catch |err| std.debug.panic("cannot list web/src: {t}", .{err});
    return dist;
}

/// The `web_assets` module: embeds `dist` via anonymous imports, or falls back
/// to the stub page in src/web/assets.zig when built without the web UI.
pub fn assets(b: *std.Build, operor_mod: *std.Build.Module, dist: ?std.Build.LazyPath) *std.Build.Module {
    const options = b.addOptions();
    options.addOption(bool, "complete", dist != null);

    const mod = b.createModule(.{
        .root_source_file = b.path("src/web/assets.zig"),
        .imports = &.{.{ .name = "operor", .module = operor_mod }},
    });
    mod.addOptions("options", options);
    if (dist) |dir| {
        for (web_files) |path| {
            mod.addAnonymousImport(path, .{ .root_source_file = dir.path(b, path) });
        }
    }
    return mod;
}
