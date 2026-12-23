//! Repeatable single-thread microbenchmark. No VISA, filesystem sinks or
//! subscribers in the timed section. Report queue setup separately.
const std = @import("std");
const recipe = @import("recipe/compiled.zig");
const Context = @import("executor/Context.zig");
const Buffer = @import("executor/pipeline/FrameBuffer.zig");
const Frame = @import("executor/pipeline/frame.zig").Frame;
const Batch = @import("executor/pipeline/Backlog.zig");
const Binding = @import("expr.zig").VariableBinding;
const Value = recipe.Value;
const print = std.debug.print;

const Stats = struct {
    calls: usize = 0,
    guarded: usize = 0,
    assigned: usize = 0,
    total: usize = 0,

    fn count(self: *Stats, steps: []const recipe.Step) void {
        for (steps) |step| {
            self.total += 1;
            if (step.@"if" != null) self.guarded += 1;
            switch (step.action) {
                .instrument_call => |call| {
                    self.calls += 1;
                    if (call.save_result != null) self.assigned += 1;
                },
                .parallel => |p| self.count(p.steps),
                else => {},
            }
        }
    }
};

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    inline for (.{ Value, ?Value, Frame, recipe.Step, recipe.Step.InstrumentCall, @import("expr.zig").Expression, Binding }) |T| {
        print("{s} size={d} alignment={d}\n", .{ @typeName(T), @sizeOf(T), @alignOf(T) });
    }
    const dir = try std.Io.Dir.cwd().openDir(io, "test-data/adapters", .{});
    defer dir.close(io);
    for ([_][]const u8{ "cross_join_sweep", "phase_power" }) |name| {
        var path: [256]u8 = undefined;
        var compiled = try @import("recipe/precompile/root.zig").precompilePath(init.gpa, io, try std.mem.print(&path, "test-data/recipes/{s}.yaml", .{name}), dir, null);
        defer compiled.deinit();
        var stats: Stats = .{};
        for (compiled.tasks) |*task| stats.count(task.steps());
        stats.count(compiled.teardown);
        print("{s}: {d} steps incl. teardown, {d} guarded, {d} calls, {d} assignments, record:", .{ name, stats.total, stats.guarded, stats.calls, stats.assigned });
        for (compiled.record_types) |t| print(" {t}", .{t});
        print("\n", .{});
    }
    const trace: [1024]Value = @splat(.{ .float = 1.5 });
    try run(io, "8 floats", .{ .float = 3.5 }, 8);
    try run(io, "8 strings", .{ .string = .borrow("abcdefghijklmnop") }, 8);
    try run(io, "1024 points", .{ .list = .borrow(&trace) }, 1);
}

fn now(io: std.Io) i96 {
    return std.Io.Clock.awake.now(io).nanoseconds;
}

fn run(io: std.Io, name: []const u8, v: Value, n: usize) !void {
    const a = std.heap.c_allocator;
    const inputs: [8]Value = @splat(v);
    var ctx = try Context.init(a, io, inputs[0..n], &.{});
    defer ctx.deinit();
    var bindings: [8]Binding = undefined;
    for (&bindings, 0..) |*binding, i| binding.* = .{ .slot = @intCast(i) };
    var meter = std.testing.FailingAllocator.init(a, .{});
    const alloc = meter.allocator();
    const source = @import("executor/pipeline/Row.zig").Source.record(&ctx, bindings[0..n]);
    var q = try Buffer.initRows(alloc, 4096, 128 << 20, 512 << 20, n, source.size());
    defer q.deinit();
    const setup_bytes = meter.allocated_bytes - meter.freed_bytes;
    var batch: Batch = .{ .buffer = &q, .policy = .drop_newest };
    defer batch.clear();
    var times: [10000]u64 = undefined;
    var calls: usize = 0;
    var bytes: usize = 0;
    var total_calls: usize = 0;
    var total_bytes: usize = 0;
    for (0..times.len + 1000) |i| {
        const before = meter.allocations;
        const allocated = meter.allocated_bytes;
        const t0 = now(io);
        const us = std.Io.Clock.real.now(io).toMicroseconds();
        if (!try q.capture(source, i + 1, us, .drop_newest)) return error.Overflow;
        const t1 = now(io);
        if (i >= 1000) {
            times[i - 1000] = @intCast(t1 - t0);
            calls += meter.allocations - before;
            bytes += meter.allocated_bytes - allocated;
        }
        var f: Frame = undefined;
        if (!q.pop(&f) or f.seq != i + 1) return error.LostFrame;
        defer f.deinit(alloc);
        try batch.add(&f);
        if (batch.count == 1000) batch.clear();
        if (i >= 1000) {
            total_calls += meter.allocations - before;
            total_bytes += meter.allocated_bytes - allocated;
        }
    }
    if (batch.dropped != 0) return error.LostFrame;
    std.mem.sort(u64, &times, {}, std.sort.asc(u64));
    print("{s}: queue setup {d} B, capture {d:.3} allocs/{d:.1} B, through batch {d:.3} allocs/{d:.1} B per frame; capture ns p50={d}, p99={d}, p99.9={d}, max={d}\n", .{
        name, setup_bytes, @as(f64, @floatFromInt(calls)) / times.len, @as(f64, @floatFromInt(bytes)) / times.len, @as(f64, @floatFromInt(total_calls)) / times.len, @as(f64, @floatFromInt(total_bytes)) / times.len, times[4999], times[9899], times[9989], times[9999],
    });
}
