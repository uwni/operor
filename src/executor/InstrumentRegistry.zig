//! The instruments that the runs and interactive sessions of this process
//! use, by resource (docs/daemon/instruments.md). Each claims its
//! instruments before it opens them, so that an instrument already in use is
//! reported with who uses it. Instruments that other programs use are caught
//! by the instrument's VISA lock instead (see `visa.Instrument.open`).
const InstrumentRegistry = @This();

const std = @import("std");

allocator: std.mem.Allocator,
io: std.Io,
mutex: std.Io.Mutex = .init,
/// The owner of each claimed resource, by canonical resource name
/// (`visa.ResourceManager.canonicalName`). Keys and values are owned.
owners: std.StringHashMapUnmanaged([]u8) = .empty,

/// Says which resource could not be claimed and who has it.
pub const Conflict = struct {
    /// Index into the resources that were to be claimed.
    index: usize,
    owner: []const u8,
};

pub fn init(allocator: std.mem.Allocator, io: std.Io) InstrumentRegistry {
    return .{ .allocator = allocator, .io = io };
}

pub fn deinit(registry: *InstrumentRegistry) void {
    var it = registry.owners.iterator();
    while (it.next()) |entry| {
        registry.allocator.free(entry.key_ptr.*);
        registry.allocator.free(entry.value_ptr.*);
    }
    registry.owners.deinit(registry.allocator);
    registry.* = undefined;
}

/// Claims all `resources` for `owner`, which names the claimant to others,
/// or none of them. When one is claimed already, fails with `error.InUse`
/// and describes it in `conflict`, with the owner copied into `arena`.
pub fn claim(
    registry: *InstrumentRegistry,
    resources: []const []const u8,
    owner: []const u8,
    arena: std.mem.Allocator,
    conflict: *Conflict,
) !void {
    registry.mutex.lockUncancelable(registry.io);
    defer registry.mutex.unlock(registry.io);
    for (resources, 0..) |resource, index| {
        // The same resource twice in one claim is in use by the claimant.
        const held_by = registry.owners.get(resource) orelse
            for (resources[0..index]) |earlier| {
                if (std.mem.eql(u8, earlier, resource)) break owner;
            } else continue;
        conflict.* = .{ .index = index, .owner = try arena.dupe(u8, held_by) };
        return error.InUse;
    }

    try registry.owners.ensureUnusedCapacity(registry.allocator, @intCast(resources.len));
    var claimed: usize = 0;
    errdefer registry.releaseLocked(resources[0..claimed]);
    for (resources) |resource| {
        const key = try registry.allocator.dupe(u8, resource);
        errdefer registry.allocator.free(key);
        registry.owners.putAssumeCapacityNoClobber(key, try registry.allocator.dupe(u8, owner));
        claimed += 1;
    }
}

/// Gives back resources that `claim` claimed.
pub fn release(registry: *InstrumentRegistry, resources: []const []const u8) void {
    registry.mutex.lockUncancelable(registry.io);
    defer registry.mutex.unlock(registry.io);
    registry.releaseLocked(resources);
}

/// Returns a copy (allocated in `arena`) of the owner holding `canonical`,
/// or null when the resource is free.
pub fn ownerOf(registry: *InstrumentRegistry, arena: std.mem.Allocator, canonical: []const u8) !?[]const u8 {
    registry.mutex.lockUncancelable(registry.io);
    defer registry.mutex.unlock(registry.io);
    const owner = registry.owners.get(canonical) orelse return null;
    return try arena.dupe(u8, owner);
}

fn releaseLocked(registry: *InstrumentRegistry, resources: []const []const u8) void {
    for (resources) |resource| {
        const entry = registry.owners.fetchRemove(resource) orelse continue;
        registry.allocator.free(entry.key);
        registry.allocator.free(entry.value);
    }
}

test "instruments are claimed all at once, and a conflict names the owner" {
    const gpa = std.testing.allocator;
    var registry: InstrumentRegistry = .init(gpa, std.testing.io);
    defer registry.deinit();
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var conflict: Conflict = undefined;

    try registry.claim(&.{ "GPIB0::1::INSTR", "GPIB0::2::INSTR" }, "run 1", arena, &conflict);
    // The second run wants a free instrument and one of the first run's.
    try std.testing.expectError(error.InUse, registry.claim(&.{ "GPIB0::3::INSTR", "GPIB0::2::INSTR" }, "run 2", arena, &conflict));
    try std.testing.expectEqual(@as(usize, 1), conflict.index);
    try std.testing.expectEqualStrings("run 1", conflict.owner);
    // Nothing of the failed claim stayed claimed.
    try registry.claim(&.{"GPIB0::3::INSTR"}, "session 1", arena, &conflict);

    // One instrument twice in a claim is in use by the claimant.
    try std.testing.expectError(error.InUse, registry.claim(&.{ "GPIB0::4::INSTR", "GPIB0::4::INSTR" }, "run 3", arena, &conflict));
    try std.testing.expectEqualStrings("run 3", conflict.owner);

    registry.release(&.{ "GPIB0::1::INSTR", "GPIB0::2::INSTR" });
    try registry.claim(&.{"GPIB0::2::INSTR"}, "run 2", arena, &conflict);
}
