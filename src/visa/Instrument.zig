const std = @import("std");
const bindings = @import("bindings.zig");
const loader = @import("loader.zig");

const c = bindings.c;
/// Open VISA instrument session and convenience helpers for reads and writes.
const Instrument = @This();
const ViSession = bindings.ViSession;
const ViUInt32 = bindings.ViUInt32;
const ViAttrState = bindings.ViAttrState;

const read_stack_chunk_bytes: usize = bindings.default_chunk_size;

instrument: ViSession,
rm: ViSession,
options: bindings.InstrumentOptions,
vtable: *const loader.Vtable,

/// Result of a single read operation.
pub const ReadResult = struct {
    data: []const u8,
    /// True when the buffer was filled and more data may be available.
    more: bool,
};

/// Creates an unopened instrument bound to a resource manager session.
pub fn init(rm: ViSession, vtable: *const loader.Vtable) Instrument {
    return .{
        .instrument = undefined,
        .rm = rm,
        .options = .{},
        .vtable = vtable,
    };
}

/// Opens the instrument session for the given VISA resource address and
/// takes the instrument's exclusive lock: until the session is closed, no
/// other session, of this process or of another VISA program such as NI MAX
/// or a pyvisa script, can use the instrument. Fails with
/// `error.InstrumentLocked`, without waiting, when another session holds it.
pub fn open(
    self: *Instrument,
    allocator: std.mem.Allocator,
    resource_addr: []const u8,
    options: bindings.InstrumentOptions,
) bindings.Error!void {
    const resource_addr_z = allocator.dupeSentinel(u8, resource_addr, 0) catch return bindings.Error.OutOfMemory;
    defer allocator.free(resource_addr_z);

    self.options = options;
    const locked = self.vtable.viOpen(self.rm, resource_addr_z.ptr, c.VI_EXCLUSIVE_LOCK, c.VI_TMO_IMMEDIATE, &self.instrument);
    switch (locked) {
        // A VISA implementation that cannot lock this kind of resource.
        c.VI_ERROR_NSUP_OPER => try bindings.checkStatus(self.vtable.viOpen(self.rm, resource_addr_z.ptr, c.VI_NO_LOCK, c.VI_TMO_IMMEDIATE, &self.instrument)),
        else => try bindings.checkStatus(locked),
    }
    self.applyOptions() catch |err| {
        self.close(self.instrument) catch {};
        return err;
    };
}

/// Closes the underlying VISA instrument session.
pub fn deinit(self: *Instrument) void {
    self.close(self.instrument) catch {};
}

/// Reads a complete response into a newly allocated slice.
pub fn readToOwned(self: *Instrument, allocator: std.mem.Allocator) bindings.Error![]u8 {
    const chunk_size = self.options.normalizedChunkSize();
    var stack_chunk: [read_stack_chunk_bytes]u8 = undefined;

    if (chunk_size <= stack_chunk.len) {
        return self.readToOwnedWithChunk(allocator, stack_chunk[0..chunk_size]);
    }

    const chunk_buffer = try allocator.alloc(u8, chunk_size);
    defer allocator.free(chunk_buffer);
    return self.readToOwnedWithChunk(allocator, chunk_buffer);
}

fn readToOwnedWithChunk(self: *Instrument, allocator: std.mem.Allocator, chunk_buffer: []u8) bindings.Error![]u8 {
    var out = std.ArrayList(u8).empty;
    defer out.deinit(allocator);

    while (true) {
        const result = try self.read(chunk_buffer);

        if (result.data.len > 0) {
            try out.appendSlice(allocator, result.data);
        }

        if (!result.more) break;
    }

    trimReadTermination(&out, self.options.read_termination.constSlice());
    return out.toOwnedSlice(allocator);
}

/// Waits for the configured query delay before a follow-up read.
pub fn waitQueryDelay(self: *const Instrument) !void {
    if (self.options.query_delay_ms == 0) return;
    var threaded: std.Io.Threaded = .init_single_threaded;
    const io = threaded.io();
    try io.sleep(.fromMilliseconds(@as(i64, self.options.query_delay_ms)), .awake);
}

/// Writes a command and reads the complete response using the configured query delay.
pub fn queryToOwned(self: *Instrument, allocator: std.mem.Allocator, command: []const u8) ![]u8 {
    try self.write(command);
    try self.waitQueryDelay();
    return self.readToOwned(allocator);
}

// ---------------------------------------------------------------------------
// Async I/O convenience APIs used by the parallel executor's handler loop.
// These are semantic helpers layered on top of the raw wrapper methods below.
// ---------------------------------------------------------------------------

/// Enables VI_EVENT_IO_COMPLETION handler invocation on this session.
/// Must be called before `installHandler` for handlers to fire.
pub fn enableHandlerEvents(self: *const Instrument) bindings.Error!void {
    try self.enableEvent(c.VI_EVENT_IO_COMPLETION, c.VI_HNDLR);
}

/// Disables VI_EVENT_IO_COMPLETION handler invocation on this session.
pub fn disableHandlerEvents(self: *const Instrument) bindings.Error!void {
    try self.disableEvent(c.VI_EVENT_IO_COMPLETION, c.VI_HNDLR);
}

pub fn applyOptions(self: *Instrument) bindings.Error!void {
    if (self.options.timeout_ms) |timeout_ms| {
        try self.setAttribute(c.VI_ATTR_TMO_VALUE, @as(ViAttrState, @intCast(timeout_ms)));
    }
    try self.applyReadTermination();
    try self.applySerialOptions();
}

fn applyReadTermination(self: *Instrument) bindings.Error!void {
    const read_termination = self.options.read_termination.constSlice();
    if (read_termination.len == 0) {
        return self.setAttribute(c.VI_ATTR_TERMCHAR_EN, 0);
    }

    try self.setAttribute(c.VI_ATTR_TERMCHAR, @as(ViAttrState, read_termination[read_termination.len - 1]));
    try self.setAttribute(c.VI_ATTR_TERMCHAR_EN, 1);
}

fn applySerialOptions(self: *Instrument) bindings.Error!void {
    const serial = self.options.serial;
    if (serial.isEmpty()) return;

    if (self.interfaceType()) |intf_type| {
        if (intf_type != c.VI_INTF_ASRL) {
            if (self.options.serial_required) return bindings.Error.NotSerialInstrument;
            return;
        }
    }

    if (serial.baud_rate) |rate| {
        try self.setSerialAttribute(c.VI_ATTR_ASRL_BAUD, @as(ViAttrState, @intCast(rate)));
    }
    if (serial.data_bits) |bits| {
        try self.setSerialAttribute(c.VI_ATTR_ASRL_DATA_BITS, @as(ViAttrState, @intCast(bits)));
    }
    if (serial.parity) |parity| {
        const value: ViAttrState = switch (parity) {
            .none => c.VI_ASRL_PAR_NONE,
            .odd => c.VI_ASRL_PAR_ODD,
            .even => c.VI_ASRL_PAR_EVEN,
            .mark => c.VI_ASRL_PAR_MARK,
            .space => c.VI_ASRL_PAR_SPACE,
        };
        try self.setSerialAttribute(c.VI_ATTR_ASRL_PARITY, value);
    }
    if (serial.stop_bits) |stop_bits| {
        const value: ViAttrState = switch (stop_bits) {
            .@"1" => c.VI_ASRL_STOP_ONE,
            .@"1.5" => c.VI_ASRL_STOP_ONE5,
            .@"2" => c.VI_ASRL_STOP_TWO,
        };
        try self.setSerialAttribute(c.VI_ATTR_ASRL_STOP_BITS, value);
    }
    if (serial.flow_control) |flow| {
        const value: ViAttrState = switch (flow) {
            .none => c.VI_ASRL_FLOW_NONE,
            .xon_xoff => c.VI_ASRL_FLOW_XON_XOFF,
            .rts_cts => c.VI_ASRL_FLOW_RTS_CTS,
            .dtr_dsr => c.VI_ASRL_FLOW_DTR_DSR,
        };
        try self.setSerialAttribute(c.VI_ATTR_ASRL_FLOW_CNTRL, value);
    }
}

fn interfaceType(self: *const Instrument) ?c.ViUInt16 {
    var intf_type: c.ViUInt16 = 0;
    const status = self.vtable.viGetAttribute(self.instrument, c.VI_ATTR_INTF_TYPE, @ptrCast(&intf_type));
    if (status < c.VI_SUCCESS) return null;
    return intf_type;
}

fn setSerialAttribute(self: *const Instrument, attr: c.ViAttr, value: ViAttrState) bindings.Error!void {
    const status = self.vtable.viSetAttribute(self.instrument, attr, value);
    return switch (status) {
        c.VI_ERROR_NSUP_ATTR => if (self.options.serial_required) bindings.Error.NotSerialInstrument else {},
        c.VI_ERROR_NSUP_ATTR_STATE => bindings.Error.UnsupportedSerialSetting,
        else => bindings.checkStatus(status),
    };
}

// ---------------------------------------------------------------------------
// VISA vtable wrappers — Zig-style 1:1 wrappers for each C function.
// All ViStatus return values are converted to Zig errors.
// ---------------------------------------------------------------------------

/// Closes a VISA object handle (instrument session or event).
pub fn close(self: *const Instrument, obj: c.ViObject) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viClose(obj));
}

/// Writes a command buffer to the instrument.
pub fn write(self: *const Instrument, buf: []const u8) bindings.Error!void {
    var ret_count: ViUInt32 = undefined;
    try bindings.checkStatus(self.vtable.viWrite(self.instrument, buf.ptr, @intCast(buf.len), &ret_count));
}

/// Reads one chunk of bytes into a caller-provided buffer.
pub fn read(self: *const Instrument, buf: []u8) bindings.Error!ReadResult {
    var ret_count: ViUInt32 = undefined;
    const status = self.vtable.viRead(self.instrument, buf.ptr, @intCast(buf.len), &ret_count);
    return switch (status) {
        c.VI_SUCCESS, c.VI_SUCCESS_TERM_CHAR => .{ .data = buf[0..ret_count], .more = false },
        c.VI_SUCCESS_MAX_CNT => .{ .data = buf[0..ret_count], .more = true },
        else => {
            try bindings.checkStatus(status);
            unreachable;
        },
    };
}

fn setAttribute(self: *const Instrument, attr: c.ViAttr, value: ViAttrState) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viSetAttribute(self.instrument, attr, value));
}

/// Submits an asynchronous write. Returns the job ID, which `terminate` cancels.
pub fn writeAsync(self: *const Instrument, buf: []const u8) bindings.Error!bindings.ViJobId {
    var job_id: bindings.ViJobId = undefined;
    try bindings.checkStatus(self.vtable.viWriteAsync(self.instrument, buf.ptr, @intCast(buf.len), &job_id));
    return job_id;
}

/// Submits an asynchronous read into a caller-provided buffer. Returns the job ID.
pub fn readAsync(self: *const Instrument, buf: []u8) bindings.Error!bindings.ViJobId {
    var job_id: bindings.ViJobId = undefined;
    try bindings.checkStatus(self.vtable.viReadAsync(self.instrument, buf.ptr, @intCast(buf.len), &job_id));
    return job_id;
}

/// Enables event notification for the given event type and mechanism.
pub fn enableEvent(self: *const Instrument, event_type: bindings.ViEventType, mechanism: c.ViUInt16) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viEnableEvent(self.instrument, event_type, mechanism, c.VI_NULL));
}

/// Disables event notification for the given event type and mechanism.
pub fn disableEvent(self: *const Instrument, event_type: bindings.ViEventType, mechanism: c.ViUInt16) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viDisableEvent(self.instrument, event_type, mechanism));
}

/// Installs a completion handler that fires when async I/O completes.
/// `user_handle` is passed as-is to the handler on each invocation.
pub fn installHandler(self: *const Instrument, handler: c.ViHndlr, user_handle: c.ViAddr) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viInstallHandler(self.instrument, c.VI_EVENT_IO_COMPLETION, handler, user_handle));
}

/// Uninstalls a previously installed completion handler.
pub fn uninstallHandler(self: *const Instrument, handler: c.ViHndlr, user_handle: c.ViAddr) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viUninstallHandler(self.instrument, c.VI_EVENT_IO_COMPLETION, handler, user_handle));
}

/// Cancels an in-flight async I/O job.
pub fn terminate(self: *const Instrument, job_id: bindings.ViJobId) bindings.Error!void {
    try bindings.checkStatus(self.vtable.viTerminate(self.instrument, c.VI_NULL, job_id));
}

fn trimReadTermination(out: *std.ArrayList(u8), read_termination: []const u8) void {
    if (read_termination.len == 0) return;
    if (!std.mem.endsWith(u8, out.items, read_termination)) return;
    out.items.len -= read_termination.len;
}

test "trim read termination removes configured suffix only at the end" {
    const gpa = std.testing.allocator;

    var out = std.ArrayList(u8).empty;
    defer out.deinit(gpa);
    try out.appendSlice(gpa, "TEST,MODEL,123\r\n");
    trimReadTermination(&out, "\r\n");
    try std.testing.expectEqualStrings("TEST,MODEL,123", out.items);

    out.clearRetainingCapacity();
    try out.appendSlice(gpa, "5.000\npartial");
    trimReadTermination(&out, "\n");
    try std.testing.expectEqualStrings("5.000\npartial", out.items);
}

test "serial options apply to ASRL sessions and respect serial_required on non-serial resources" {
    const ResourceManager = @import("ResourceManager.zig");
    const fake = @import("fake.zig");
    fake.reset();
    defer fake.reset();
    const gpa = std.testing.allocator;

    var rm: ResourceManager = try .init(&fake.vtable);
    defer rm.deinit();

    var serial_inst: Instrument = .init(rm.session, &fake.vtable);
    try serial_inst.open(gpa, "ASRL1::FAKE::INSTR", .{
        .serial = .{
            .baud_rate = 115200,
            .data_bits = 7,
            .parity = .even,
            .stop_bits = .@"1.5",
            .flow_control = .rts_cts,
        },
        .serial_required = true,
    });
    defer serial_inst.deinit();

    var baud: c.ViUInt32 = 0;
    var data_bits: c.ViUInt16 = 0;
    var parity: c.ViUInt16 = 0;
    var stop_bits: c.ViUInt16 = 0;
    var flow: c.ViUInt16 = 0;
    try std.testing.expectEqual(c.VI_SUCCESS, fake.viGetAttribute(serial_inst.instrument, c.VI_ATTR_ASRL_BAUD, @ptrCast(&baud)));
    try std.testing.expectEqual(c.VI_SUCCESS, fake.viGetAttribute(serial_inst.instrument, c.VI_ATTR_ASRL_DATA_BITS, @ptrCast(&data_bits)));
    try std.testing.expectEqual(c.VI_SUCCESS, fake.viGetAttribute(serial_inst.instrument, c.VI_ATTR_ASRL_PARITY, @ptrCast(&parity)));
    try std.testing.expectEqual(c.VI_SUCCESS, fake.viGetAttribute(serial_inst.instrument, c.VI_ATTR_ASRL_STOP_BITS, @ptrCast(&stop_bits)));
    try std.testing.expectEqual(c.VI_SUCCESS, fake.viGetAttribute(serial_inst.instrument, c.VI_ATTR_ASRL_FLOW_CNTRL, @ptrCast(&flow)));
    try std.testing.expectEqual(@as(c.ViUInt32, 115200), baud);
    try std.testing.expectEqual(@as(c.ViUInt16, 7), data_bits);
    try std.testing.expectEqual(@as(c.ViUInt16, c.VI_ASRL_PAR_EVEN), parity);
    try std.testing.expectEqual(@as(c.ViUInt16, c.VI_ASRL_STOP_ONE5), stop_bits);
    try std.testing.expectEqual(@as(c.ViUInt16, c.VI_ASRL_FLOW_RTS_CTS), flow);

    // Adapter serial defaults are skipped for a non-serial resource.
    var tcp_inst: Instrument = .init(rm.session, &fake.vtable);
    try tcp_inst.open(gpa, "TCPIP0::FAKE-PSU::INSTR", .{
        .serial = .{ .baud_rate = 115200 },
        .serial_required = false,
    });
    tcp_inst.deinit();

    // Explicit serial settings on a non-serial resource fail and do not keep the lock.
    var rejected: Instrument = .init(rm.session, &fake.vtable);
    try std.testing.expectError(error.NotSerialInstrument, rejected.open(gpa, "TCPIP0::FAKE-PSU::INSTR", .{
        .serial = .{ .baud_rate = 115200 },
        .serial_required = true,
    }));
    // The failed open closed the session and released the lock.
    try tcp_inst.open(gpa, "TCPIP0::FAKE-PSU::INSTR", .{});
    tcp_inst.deinit();
}
