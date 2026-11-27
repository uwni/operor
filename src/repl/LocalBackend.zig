//! The REPL's instruments, opened by this process, for when operord is not
//! running. Instruments that other programs use, operord among them, are
//! caught by their VISA lock.
const LocalBackend = @This();

const std = @import("std");
const protocol = @import("protocol");
const visa = @import("../visa/root.zig");
const Env = @import("../executor/Env.zig");
const Run = @import("../executor/Run.zig");
const InstrumentRegistry = @import("../executor/InstrumentRegistry.zig");
const InstrumentSession = @import("../executor/InstrumentSession.zig");
const event = @import("../executor/event.zig");
const Failure = @import("../repl.zig").Failure;
const Opened = @import("../repl.zig").Opened;

gpa: std.mem.Allocator,
env: *Env,
resource_manager: *visa.ResourceManager,
failure: Failure = undefined,

pub const Handle = InstrumentSession;
pub const Error = error{ Failed, OutOfMemory };

/// How the REPL's sessions are named to each other, when one wants an
/// instrument that another has under a different spelling of its address.
const owner = "this REPL";

/// Loads VISA. Problems are reported to `sink`, followed by `error.Diagnosed`.
pub fn init(gpa: std.mem.Allocator, env: *Env, sink: event.EventSink) !LocalBackend {
    return .{ .gpa = gpa, .env = env, .resource_manager = try Run.loadVisa(env, sink) };
}

pub fn list(backend: *LocalBackend, arena: std.mem.Allocator) Error![]const protocol.api.Resource {
    return InstrumentSession.listResources(arena, backend.resource_manager, &backend.env.registry) catch |err| backend.fail(err);
}

/// The canonical name is the one the session claimed, as operord's sessions
/// do (`InstrumentSession.open`).
pub fn open(backend: *LocalBackend, arena: std.mem.Allocator, resource: []const u8) Error!Opened(Handle) {
    var conflict: InstrumentRegistry.Conflict = undefined;
    const session = InstrumentSession.open(backend.gpa, backend.resource_manager, &backend.env.registry, resource, owner, null, null, arena, &conflict) catch |err| switch (err) {
        error.OutOfMemory => |e| return e,
        else => {
            backend.failure = .{ .message = try InstrumentSession.describeOpenError(arena, resource, err, conflict) };
            return error.Failed;
        },
    };
    return .{ .handle = session, .canonical = session.claim };
}

pub fn close(_: *LocalBackend, handle: *Handle) void {
    handle.close();
}

pub fn write(backend: *LocalBackend, _: std.mem.Allocator, handle: *Handle, data: []const u8) Error!void {
    handle.write(data) catch |err| return backend.fail(err);
}

pub fn read(backend: *LocalBackend, arena: std.mem.Allocator, handle: *Handle) Error![]const u8 {
    return handle.read(arena) catch |err| backend.fail(err);
}

pub fn query(backend: *LocalBackend, arena: std.mem.Allocator, handle: *Handle, data: []const u8) Error![]const u8 {
    return handle.query(arena, data) catch |err| backend.fail(err);
}

pub fn set(backend: *LocalBackend, _: std.mem.Allocator, handle: *Handle, settings: InstrumentSession.Settings) Error!void {
    handle.set(settings) catch |err| return backend.fail(err);
}

fn fail(backend: *LocalBackend, err: anyerror) Error {
    if (err == error.OutOfMemory) return error.OutOfMemory;
    backend.failure = .{ .message = InstrumentSession.describeError(err) };
    return error.Failed;
}
