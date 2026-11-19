//! Process-wide resources that runs and interactive sessions share: the I/O
//! implementation, the VISA library, which is loaded on first use and then
//! stays loaded, and the registry of the instruments in use.
const Env = @This();

const std = @import("std");
const visa = @import("../visa/root.zig");
const InstrumentRegistry = @import("InstrumentRegistry.zig");

io: std.Io,
/// Which runs and sessions use which instruments. Thread-safe.
registry: InstrumentRegistry,
/// Path of the VISA shared library; null searches the platform defaults.
visa_lib: ?[]const u8,
visa_vtable: visa.loader.Vtable = undefined,
/// Open once VISA has been loaded.
resource_manager: ?visa.ResourceManager = null,

pub fn init(allocator: std.mem.Allocator, io: std.Io, visa_lib: ?[]const u8) Env {
    return .{ .io = io, .registry = .init(allocator, io), .visa_lib = visa_lib };
}

/// Closes the VISA resource manager. Runs and sessions using it must be gone.
pub fn deinit(env: *Env) void {
    if (env.resource_manager) |*resource_manager| resource_manager.deinit();
    env.registry.deinit();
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
