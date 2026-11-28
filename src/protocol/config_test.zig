const std = @import("std");
const Config = @import("Config.zig");

fn expectProblem(text: []const u8, expected_err: anyerror, expected_message: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var problem: Config.Problem = .{ .path = "/etc/operor.toml" };
    try std.testing.expectError(expected_err, Config.parse(arena.allocator(), text, &problem));
    var out: std.Io.Writer.Allocating = .init(arena.allocator());
    try Config.writeProblem(&out.writer, problem, expected_err);
    try std.testing.expectEqualStrings(expected_message, out.written());
}

test "settings are read from TOML" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var problem: Config.Problem = .{};
    const config = try Config.parse(arena.allocator(),
        \\runtime_dir = "/tmp/op"
        \\visa_lib = 'C:\Windows\System32\visa64.dll'
        \\
        \\[operord]
        \\idle_timeout = 0
        \\
        \\[web]
        \\port = 7070
        \\trusted_user_header = "X-Auth-User"
        \\
        \\[[web.users]]
        \\user = "alice"
        \\token = "alice-secret-token-2026"
        \\role = "admin"
        \\
        \\[[web.users]]
        \\user = "bob"
        \\token = "bob-secret-token-2026"
        \\
        \\[database]
        \\url = "postgresql://operor@db.lab/measurements"
        \\meta_schema = "lab_meta"
        \\data_schema = "lab_runs"
    , &problem);
    try std.testing.expectEqualStrings("/tmp/op", config.runtime_dir.?);
    try std.testing.expectEqualStrings("C:\\Windows\\System32\\visa64.dll", config.visa_lib.?);
    try std.testing.expectEqual(@as(?u32, 0), config.operord.idle_timeout);
    try std.testing.expectEqual(@as(?u16, 7070), config.web.port);
    try std.testing.expectEqualStrings("X-Auth-User", config.web.trusted_user_header.?);
    try std.testing.expectEqual(@as(usize, 2), config.web.users.len);
    try std.testing.expectEqualStrings("alice", config.web.users[0].user);
    try std.testing.expectEqual(Config.Role.admin, config.web.users[0].role);
    try std.testing.expectEqualStrings("bob", config.web.users[1].user);
    try std.testing.expectEqual(Config.Role.user, config.web.users[1].role);
    try std.testing.expectEqualStrings("127.0.0.1", config.api.host);
    try std.testing.expectEqualStrings("postgresql://operor@db.lab/measurements", config.database.?.url);
    try std.testing.expectEqual(@as(u16, 4), config.database.?.pool_size);
    try std.testing.expectEqualStrings("lab_meta", config.database.?.meta_schema);
    try std.testing.expectEqualStrings("lab_runs", config.database.?.data_schema);
    try std.testing.expectEqual(@as(?[]const u8, null), config.state_dir);
}

test "database schemas default to operor and runs" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var problem: Config.Problem = .{};
    const config = try Config.parse(arena.allocator(),
        \\[database]
        \\url = "postgresql://operor@db.lab/measurements"
    , &problem);
    try std.testing.expectEqualStrings("operor", config.database.?.meta_schema);
    try std.testing.expectEqualStrings("runs", config.database.?.data_schema);
}

test "mistakes in the settings name the setting" {
    try expectProblem("runtime_dri = \"/tmp\"", error.UnknownSetting, "'/etc/operor.toml': unknown setting 'runtime_dri'");
    try expectProblem("[web]\nprot = 1", error.UnknownSetting, "'/etc/operor.toml': unknown setting 'web.prot'");
    try expectProblem("[web]\nport = \"7070\"", error.WrongType, "'/etc/operor.toml': 'web.port' must be a whole number");
    try expectProblem("[web]\nport = 70000", error.OutOfRange, "'/etc/operor.toml': 'web.port' is out of range");
    try expectProblem("[web]\ntrusted_user_header = \"Bad Header:\"", error.InvalidHeader, "'/etc/operor.toml': 'web.trusted_user_header' must be a valid HTTP header name");
    try expectProblem("[[web.users]]\nuser = \"alice\"\ntoken = \"short\"", error.InvalidUser, "'/etc/operor.toml': 'web.users.token' has an invalid user name or token (tokens must be at least 16 URL-safe characters)");
    try expectProblem("[[web.users]]\nuser = \"alice\"\ntoken = \"alice-secret-token-2026\"\nrole = \"superuser\"", error.WrongType, "'/etc/operor.toml': 'web.users.role' must be one of: 'user', 'admin'");
    try expectProblem("[[web.users]]\nuser = \"alice\"\ntoken = \"same-secret-token-2026\"\n[[web.users]]\nuser = \"bob\"\ntoken = \"same-secret-token-2026\"", error.DuplicateToken, "'/etc/operor.toml': 'web.users.token' has a duplicate token");
    try expectProblem("web = 1", error.WrongType, "'/etc/operor.toml': 'web' must be a section");
    try expectProblem("[database]\npool_size = 2", error.MissingSetting, "'/etc/operor.toml': 'database.url' is missing");
    try expectProblem("[database]\nurl = \"mysql://db\"", error.InvalidUrl, "'/etc/operor.toml': 'database.url' must be a URL such as postgresql://user@host/database");
    try expectProblem("[database]\nurl = \"postgresql://db/m\"\nmeta_schema = \"\"", error.InvalidIdentifier, "'/etc/operor.toml': 'database.meta_schema' must be a non-empty PostgreSQL identifier (at most 63 bytes)");
    try expectProblem("[api]\nhost = \"lab-pc\"", error.InvalidAddress, "'/etc/operor.toml': 'api.host' must be an IP address, such as 127.0.0.1");
    try expectProblem("runtime_dir = ", error.SyntaxError, "'/etc/operor.toml' is not a valid TOML file");

    // What the programs find wrong with a setting later.
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try Config.writeProblem(&out.writer, .{ .path = "/etc/operor.toml", .key = "database.url" }, error.UnsupportedConnectionParam);
    try std.testing.expectEqualStrings("'/etc/operor.toml': 'database.url' cannot be used: UnsupportedConnectionParam", out.written());
}

test "relative directories are relative to the settings file" {
    const gpa = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = Config.file_name, .data = "recipe_dir = \"recipes\"\nruntime_dir = \"/run/op\"\nvisa_lib = \"visa.so\"\n" });
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", gpa);
    defer gpa.free(dir);
    const path = try std.Io.Dir.path.join(gpa, &.{ dir, Config.file_name });
    defer gpa.free(path);

    var environ: std.process.Environ.Map = .init(gpa);
    defer environ.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var problem: Config.Problem = .{};
    const loaded = try Config.load(arena.allocator(), std.testing.io, &environ, path, &problem);
    const recipes = try std.Io.Dir.path.join(gpa, &.{ dir, "recipes" });
    defer gpa.free(recipes);
    try std.testing.expectEqualStrings(recipes, loaded.config.recipe_dir.?);
    try std.testing.expectEqualStrings("/run/op", loaded.config.runtime_dir.?);
    try std.testing.expectEqualStrings("visa.so", loaded.config.visa_lib.?);
    try std.testing.expect(loaded.given);
    try std.testing.expectEqualStrings(path, loaded.path.?);
}

test "a settings file that was given must exist" {
    const gpa = std.testing.allocator;
    var environ: std.process.Environ.Map = .init(gpa);
    defer environ.deinit();
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var problem: Config.Problem = .{};
    try std.testing.expectError(error.FileNotFound, Config.load(arena.allocator(), std.testing.io, &environ, "/nonexistent/operor.toml", &problem));
    try std.testing.expectEqualStrings("/nonexistent/operor.toml", problem.path);
}
