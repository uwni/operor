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

/// Arena-owned list of VISA resource names.
/// This struct owns an arena and should have a single logical owner until `deinit`.
pub const ResourceList = struct {
    arena: std.heap.ArenaAllocator,
    /// Resource names owned by `arena`.
    items: []const []const u8,

    /// Releases the arena holding all resource names.
    pub fn deinit(self: *ResourceList) void {
        self.arena.deinit();
    }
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

/// Enumerates VISA instrument resources that match the default query.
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
        if (err == error.ResourceNotFound) {
            const empty = try alloc.alloc([]const u8, 0);
            return .{ .arena = arena, .items = empty };
        }
        return err;
    };
    defer bindings.checkStatus(self.vtable.viClose(find_list)) catch {};

    var resources: std.ArrayList([]const u8) = .empty;

    try resources.append(alloc, try copyBufferString(alloc, buffer[0..]));
    var index: usize = 1;
    while (index < count) : (index += 1) {
        try bindings.checkStatus(self.vtable.viFindNext(find_list, @ptrCast(&buffer)));
        try resources.append(alloc, try copyBufferString(alloc, buffer[0..]));
    }

    return .{ .arena = arena, .items = try resources.toOwnedSlice(alloc) };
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
