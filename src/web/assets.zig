//! The files of the web UI that `operor web` serves.
const Asset = @import("operor").web.Gateway.Asset;
const options = @import("options");

/// False when operor was built without the web UI.
pub const complete = options.complete;

pub const assets = if (complete) [_]Asset{
    .{ .path = "index.html", .content_type = "text/html; charset=utf-8", .data = @embedFile("index.html") },
    .{ .path = "assets/index.js", .content_type = "text/javascript; charset=utf-8", .data = @embedFile("assets/index.js") },
    .{ .path = "assets/index.css", .content_type = "text/css; charset=utf-8", .data = @embedFile("assets/index.css") },
} else [_]Asset{
    .{
        .path = "index.html",
        .content_type = "text/html; charset=utf-8",
        .data =
        \\<!doctype html>
        \\<meta charset="utf-8">
        \\<title>operor web</title>
        \\<p>This operor was built without the web UI (zig build -Dweb=false).</p>
        \\
        ,
    },
};
