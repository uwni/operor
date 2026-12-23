//! Process-wide resources that runs and interactive sessions share: the I/O
//! implementation, the VISA library (loaded on first use), the registry of
//! instruments in use, the API bind address, and the optional `RunStore`.
const Env = @This();

const std = @import("std");
const visa = @import("../visa/root.zig");
const RunStore = @import("../store/RunStore.zig");
const InstrumentRegistry = @import("InstrumentRegistry.zig");

allocator: std.mem.Allocator,
io: std.Io,
/// Which runs and sessions use which instruments. Thread-safe.
registry: InstrumentRegistry,
/// Where the VISA functions come from.
visa_source: VisaSource,
visa_vtable: visa.loader.Vtable = undefined,
/// Open once VISA has been loaded.
resource_manager: ?visa.ResourceManager = null,
/// IP address the `pipeline.api_port` frame server binds to. Owned.
api_host: []u8,
/// Optional run-storage backend (e.g. SQLite). Owned and deinited by `Env`.
store: ?RunStore = null,
storage: @import("protocol").Config.Storage = .{},

/// Where the VISA functions come from.
pub const VisaSource = union(enum) {
    /// A shared library: at this path, or with null, the platform's.
    library: ?[]const u8,
    /// Functions that stand in for a library, such as the fake that tests
    /// use (src/visa/fake.zig).
    functions: *const visa.loader.Vtable,
};

pub const Options = struct {
    visa: VisaSource,
    api_host: []const u8 = "127.0.0.1",
    store: ?RunStore = null,
    storage: @import("protocol").Config.Storage = .{},
};

pub fn init(allocator: std.mem.Allocator, io: std.Io, options: Options) std.mem.Allocator.Error!Env {
    const api_host = try allocator.dupe(u8, options.api_host);
    return .{
        .allocator = allocator,
        .io = io,
        .registry = .init(allocator, io),
        .visa_source = options.visa,
        .api_host = api_host,
        .store = options.store,
        .storage = options.storage,
    };
}

/// Closes the VISA resource manager and any configured store. Runs and
/// sessions using them must be gone.
pub fn deinit(env: *Env) void {
    if (env.store) |store| store.deinit();
    if (env.resource_manager) |*resource_manager| resource_manager.deinit();
    env.registry.deinit();
    env.allocator.free(env.api_host);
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
