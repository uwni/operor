//! Direct CLI runs share snapshots, event logging and bundle generation with
//! operord. A private registry never opens or repairs another CLI's run.
const LocalRun = @This();
const std = @import("std");
const Env = @import("../executor/Env.zig");
const Run = @import("../executor/Run.zig");
const Spec = @import("../executor/session.zig").RunSpec;
const event = @import("../executor/event.zig");
const Activity = @import("Activity.zig");
const Runs = @import("Runs.zig");
const Record = @import("Runs/Record.zig");
const EventLog = @import("EventLog.zig");
const Bundle = @import("../archive/Bundle.zig");
const Backup = @import("../archive/backup.zig");

activity: Activity = .{},
runs: Runs,
record: *Record,
display: event.EventSink,
log: *EventLog,

pub fn start(self: *LocalRun, env: *Env, dir: []const u8, spec: Spec, display: event.EventSink) !*Run {
    const a = env.allocator;
    const io = env.io;
    self.* = .{ .runs = .{ .gpa = a, .io = io, .dir = try std.Io.Dir.cwd().createDirPathOpen(io, dir, .{}), .activity = &self.activity, .store = env.store }, .record = undefined, .display = display, .log = undefined };
    errdefer self.runs.deinit();
    const reservation = try self.runs.reserve();
    errdefer self.runs.unreserve(reservation);
    self.log = try a.create(EventLog);
    self.log.* = .init(a, io);
    errdefer {
        self.log.deinit();
        a.destroy(self.log);
    }
    var options = spec;
    options.id = reservation.id;
    options.created_at_ms = reservation.created_at;
    const run = try Run.init(a, env, options, .{ .ptr = self, .vtable = &.{ .emit = emit } });
    errdefer run.deinit();
    self.record = try self.runs.add(reservation, run, self.log, .{ .adapter_dir = spec.adapter_dir, .recipe = spec.recipe_path, .note = spec.note }, spec.user);
    return run;
}
fn emit(ptr: *anyopaque, ev: *const event.Event) void {
    const self: *LocalRun = @ptrCast(@alignCast(ptr));
    self.display.emit(ev);
    self.log.sink().emit(ev);
}
pub fn complete(self: *LocalRun, target: ?[]const u8) !void {
    try self.record.recordEnd(self.runs.dir);
    const meta = self.record.finalResult() orelse return error.NoManifest;
    try Bundle.create(&self.runs, meta);
    if (target) |dest| {
        const name = try self.runs.gpa.print(Bundle.name_format, .{self.record.id});
        defer self.runs.gpa.free(name);
        for (0..Backup.limit) |attempt| {
            Backup.copy(&self.runs, dest, name) catch |err| {
                if (attempt + 1 == Backup.limit) return err;
                try self.runs.io.sleep(.fromSeconds(1), .awake);
                continue;
            };
            break;
        }
    }
}
pub fn deinit(self: *LocalRun) void {
    self.record.release();
    self.runs.deinit();
}
