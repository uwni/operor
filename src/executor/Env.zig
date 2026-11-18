//! Process-wide resources that runs share: the I/O implementation and the
//! VISA library, which is loaded on first use and then stays loaded.
const Env = @This();

const std = @import("std");
const visa = @import("../visa/root.zig");

io: std.Io,
/// Path of the VISA shared library; null searches the platform defaults.
visa_lib: ?[]const u8,
visa_vtable: visa.loader.Vtable = undefined,
/// Open once VISA has been loaded.
resource_manager: ?visa.ResourceManager = null,

pub fn init(io: std.Io, visa_lib: ?[]const u8) Env {
    return .{ .io = io, .visa_lib = visa_lib };
}

/// Closes the VISA resource manager. Runs using it must be gone.
pub fn deinit(env: *Env) void {
    if (env.resource_manager) |*resource_manager| resource_manager.deinit();
    env.* = undefined;
}

/// Loads VISA and opens the default resource manager on the first call.
/// `env` must not move afterwards, because the resource manager points into
/// it. Not thread-safe.
pub fn resourceManager(env: *Env, diag: *visa.loader.LoadDiagnostic) !*visa.ResourceManager {
    if (env.resource_manager) |*resource_manager| return resource_manager;
    env.visa_vtable = try visa.loader.load(env.visa_lib, diag);
    env.resource_manager = try visa.ResourceManager.init(&env.visa_vtable);
    return &env.resource_manager.?;
}
