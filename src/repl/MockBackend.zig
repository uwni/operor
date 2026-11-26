//! A backend that records what the REPL sends, answers reads from a list,
//! and fails to open the resources it is told to.
const MockBackend = @This();

const std = @import("std");
const protocol = @import("protocol");
const Failure = @import("../repl.zig").Failure;
const Opened = @import("../repl.zig").Opened;

const Settings = protocol.api.SessionSettings;

gpa: std.mem.Allocator,
/// What `list` finds.
resources: []const []const u8 = &.{},
/// The canonical names of addresses, which `list` and `open` give; other
/// addresses are their own.
canonical: []const struct { []const u8, []const u8 } = &.{},
responses: []const []const u8 = &.{},
next_response: usize = 0,
/// Resources that cannot be opened, with the failure.
unavailable: []const []const u8 = &.{},
writes: std.ArrayList(Write) = .empty,
/// Settings that were set, each with its strings owned.
settings: std.ArrayList(Settings) = .empty,
open_count: usize = 0,
failure: Failure = undefined,

/// The resource, owned.
pub const Handle = []u8;
const Write = struct { resource: []u8, data: []u8 };

pub fn deinit(backend: *MockBackend) void {
    for (backend.writes.items) |w| {
        backend.gpa.free(w.resource);
        backend.gpa.free(w.data);
    }
    backend.writes.deinit(backend.gpa);
    for (backend.settings.items) |settings| {
        if (settings.read_termination) |t| backend.gpa.free(t);
        if (settings.write_termination) |t| backend.gpa.free(t);
    }
    backend.settings.deinit(backend.gpa);
}

pub fn list(backend: *MockBackend, arena: std.mem.Allocator) ![]const protocol.api.Resource {
    const resources = try arena.alloc(protocol.api.Resource, backend.resources.len);
    for (backend.resources, resources) |address, *resource| resource.* = .{ .address = address, .canonical = backend.canonicalName(address) };
    return resources;
}

pub fn open(backend: *MockBackend, _: std.mem.Allocator, resource: []const u8) !Opened(Handle) {
    for (backend.unavailable) |unavailable| {
        if (std.mem.eql(u8, unavailable, resource)) {
            backend.failure = .{ .message = "cannot open it: run 1 is using it" };
            return error.Failed;
        }
    }
    const handle = try backend.gpa.dupe(u8, resource);
    backend.open_count += 1;
    return .{ .handle = handle, .canonical = backend.canonicalName(resource) };
}

fn canonicalName(backend: *const MockBackend, address: []const u8) []const u8 {
    for (backend.canonical) |entry| {
        if (std.mem.eql(u8, entry[0], address)) return entry[1];
    }
    return address;
}

pub fn close(backend: *MockBackend, handle: *Handle) void {
    backend.open_count -= 1;
    backend.gpa.free(handle.*);
}

pub fn write(backend: *MockBackend, _: std.mem.Allocator, handle: *Handle, data: []const u8) !void {
    try backend.writes.ensureUnusedCapacity(backend.gpa, 1);
    const resource = try backend.gpa.dupe(u8, handle.*);
    errdefer backend.gpa.free(resource);
    backend.writes.appendAssumeCapacity(.{ .resource = resource, .data = try backend.gpa.dupe(u8, data) });
}

pub fn read(backend: *MockBackend, _: std.mem.Allocator, _: *Handle) ![]const u8 {
    if (backend.next_response == backend.responses.len) {
        backend.failure = .{ .message = "the instrument did not answer in time" };
        return error.Failed;
    }
    defer backend.next_response += 1;
    return backend.responses[backend.next_response];
}

pub fn query(backend: *MockBackend, arena: std.mem.Allocator, handle: *Handle, data: []const u8) ![]const u8 {
    try backend.write(arena, handle, data);
    return backend.read(arena, handle);
}

pub fn set(backend: *MockBackend, _: std.mem.Allocator, _: *Handle, settings: Settings) !void {
    var owned = settings;
    if (settings.read_termination) |t| owned.read_termination = try backend.gpa.dupe(u8, t);
    if (settings.write_termination) |t| owned.write_termination = try backend.gpa.dupe(u8, t);
    try backend.settings.append(backend.gpa, owned);
}
