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
/// Where the VISA functions come from.
visa_source: VisaSource,
visa_vtable: visa.loader.Vtable = undefined,
/// Open once VISA has been loaded.
resource_manager: ?visa.ResourceManager = null,

/// Where the VISA functions come from.
pub const VisaSource = union(enum) {
    /// A shared library: at this path, or with null, the platform's.
    library: ?[]const u8,
    /// Functions that stand in for a library, such as the fake that tests
    /// use (src/visa/fake.zig).
    functions: *const visa.loader.Vtable,
};

pub fn init(allocator: std.mem.Allocator, io: std.Io, visa_source: VisaSource) Env {
    return .{ .io = io, .registry = .init(allocator, io), .visa_source = visa_source };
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
    env.visa_vtable = switch (env.visa_source) {
        .library => |path| try visa.loader.load(path, diag),
        .functions => |functions| functions.*,
    };
    env.resource_manager = try visa.ResourceManager.init(&env.visa_vtable);
    return &env.resource_manager.?;
}
