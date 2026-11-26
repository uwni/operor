const std = @import("std");
const bindings = @import("bindings.zig");
const loader = @import("loader.zig");

const c = bindings.c;
/// Default VISA resource manager session and discovery helpers.
const ResourceManager = @This();
const ViSession = bindings.ViSession;
const ViUInt32 = bindings.ViUInt32;
const ViFindList = bindings.ViFindList;
const default_resource_query = "?*INSTR";

/// Arena-owned list of VISA resources.
/// This struct owns an arena and should have a single logical owner until `deinit`.
pub const ResourceList = struct {
    arena: std.heap.ArenaAllocator,
    /// Owned by `arena`.
    items: []const Resource,

    /// Releases the arena holding all resource names.
    pub fn deinit(self: *ResourceList) void {
        self.arena.deinit();
    }
};

/// A resource that VISA lists.
pub const Resource = struct {
    /// The name as VISA lists it.
    name: []const u8,
    /// Its `canonicalName`, which every name of the instrument has.
    canonical: []const u8,
};

session: ViSession,
vtable: *const loader.Vtable,

/// Opens the default VISA resource manager using the provided vtable.
pub fn init(vtable: *const loader.Vtable) bindings.Error!ResourceManager {
    var session: ViSession = undefined;
    try bindings.checkStatus(vtable.viOpenDefaultRM(&session));
    return .{ .session = session, .vtable = vtable };
}

/// Closes the resource manager session.
pub fn deinit(self: *ResourceManager) void {
    bindings.checkStatus(self.vtable.viClose(self.session)) catch {};
}

/// Enumerates VISA instrument resources that match the default query, each
/// with its canonical name.
pub fn listResources(self: *ResourceManager, allocator: std.mem.Allocator) bindings.Error!ResourceList {
    var arena: std.heap.ArenaAllocator = .init(allocator);
    errdefer arena.deinit();
    const alloc = arena.allocator();

    const query_z = try alloc.dupeSentinel(u8, default_resource_query, 0);

    var find_list: ViFindList = undefined;
    var count: ViUInt32 = 0;
    var buffer: [c.VI_FIND_BUFLEN]u8 = undefined;

    bindings.checkStatus(self.vtable.viFindRsrc(
        self.session,
        query_z.ptr,
        &find_list,
        &count,
        @ptrCast(&buffer),
    )) catch |err| {
        if (err == error.ResourceNotFound) return .{ .arena = arena, .items = &.{} };
        return err;
    };
    defer bindings.checkStatus(self.vtable.viClose(find_list)) catch {};

    const resources = try alloc.alloc(Resource, count);
    for (resources, 0..) |*resource, index| {
        if (index > 0) try bindings.checkStatus(self.vtable.viFindNext(find_list, @ptrCast(&buffer)));
        const name = try copyBufferString(alloc, buffer[0..]);
        resource.* = .{ .name = name, .canonical = try self.canonicalName(alloc, name) };
    }
    return .{ .arena = arena, .items = resources };
}

/// Returns the name VISA resolves `resource` to: aliases replaced,
/// abbreviations expanded (`GPIB::1` becomes `GPIB0::1::INSTR`) and in upper
/// case, so that two names for one instrument are equal. A name VISA cannot
/// parse is returned in upper case as it is; opening it fails later.
pub fn canonicalName(self: *const ResourceManager, allocator: std.mem.Allocator, resource: []const u8) ![]u8 {
    const resource_z = try allocator.dupeSentinel(u8, resource, 0);
    defer allocator.free(resource_z);
    var interface_type: c.ViUInt16 = undefined;
    var interface_number: c.ViUInt16 = undefined;
    var class: [c.VI_FIND_BUFLEN]u8 = undefined;
    var expanded: [c.VI_FIND_BUFLEN]u8 = undefined;
    var alias: [c.VI_FIND_BUFLEN]u8 = undefined;
    const status = self.vtable.viParseRsrcEx(self.session, resource_z.ptr, &interface_type, &interface_number, &class, &expanded, &alias);
    const name = if (status < c.VI_SUCCESS) resource else expanded[0 .. std.mem.indexOfScalar(u8, &expanded, 0) orelse expanded.len];
    const canonical = try allocator.alloc(u8, name.len);
    _ = std.ascii.upperString(canonical, name);
    return canonical;
}

/// Copies one NUL-terminated VISA buffer into allocator-owned memory.
fn copyBufferString(allocator: std.mem.Allocator, buffer: []const u8) ![]const u8 {
    const end = std.mem.indexOfScalar(u8, buffer, 0) orelse buffer.len;
    return try allocator.dupe(u8, buffer[0..end]);
}
