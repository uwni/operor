const std = @import("std");
const build_root = @import("../build.zig");

/// The files Vite writes for the page. web/vite.config.ts keeps their names fixed.
const web_files = [_]struct { []const u8, []const u8 }{
    .{ "index.html", "text/html; charset=utf-8" },
    .{ "assets/index.js", "text/javascript; charset=utf-8" },
    .{ "assets/index.css", "text/css; charset=utf-8" },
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

/// The `web_assets` module: the page from `dist`, or, without one, a page
/// that says the web UI was left out.
pub fn assets(b: *std.Build, operor_mod: *std.Build.Module, dist: ?std.Build.LazyPath) *std.Build.Module {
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
