//! A stand-in for a VISA library, for tests and for trying operor without
//! instruments: `zig build fake-visa` builds it as a library that
//! `--visa-lib` loads (src/fake_visa.zig). The resources whose names contain
//! "FAKE" are SCPI instruments that remember what they are set to:
//!
//! - `HEADER value` sets `HEADER`, and `HEADER?` answers its value, or 0.
//! - `MEAS:<setting>?` measures the setting with a little noise: `MEAS:VOLT?`
//!   answers near the value of `VOLT`, and near 5 while it is not set.
//! - `*IDN?` and `SYST:ERR?` answer as instruments do, and `*RST` forgets
//!   the settings.
//!
//! test-data/adapters/fake_psu.yaml is an adapter for these instruments.
//!
//! Commands are separated by `;`, and queries answer in one response. Each
//! `viOpen` takes the instrument's exclusive lock, and a read without an
//! answer to give times out at once. Asynchronous I/O and events are not
//! supported, so recipes with parallel steps fail.
const std = @import("std");
const c = @import("bindings.zig").c;
const loader = @import("loader.zig");

/// The functions, for code that does not load a library.
pub const vtable: loader.Vtable = functions: {
    var table: loader.Vtable = undefined;
    for (std.meta.fieldNames(loader.Vtable)) |name| @field(table, name) = &@field(@This(), name);
    break :functions table;
};

/// What `viFindRsrc` lists.
pub const resources = [_][]const u8{ "TCPIP0::FAKE-PSU::INSTR", "USB0::0x1234::0x5678::FAKE01::INSTR" };

/// Answers `*IDN?`.
pub const identity = "OPEROR,FAKE INSTRUMENT,0,1.0";

const gpa = std.heap.smp_allocator;

/// Guards everything below: clients call VISA from several threads.
var mutex: std.atomic.Mutex = .unlocked;
var handles: std.AutoArrayHashMapUnmanaged(c.ViObject, Handle) = .empty;
/// By upper-case resource name.
var instruments: std.StringArrayHashMapUnmanaged(Instrument) = .empty;
var next_handle: c.ViObject = 1;
var noise: std.Random.DefaultPrng = .init(1);

const Handle = union(enum) {
    resource_manager,
    /// The index of the resource that `viFindNext` lists next.
    find_list: usize,
    session: Session,
};

const Session = struct {
    /// The key of its instrument in `instruments`.
    resource: []const u8,
    interface_type: c.ViUInt16,
    holds_lock: bool,
    /// The answer to the last write's queries, waiting to be read.
    reply: std.ArrayList(u8) = .empty,
    /// How much of `reply` was read.
    read: usize = 0,
    term_char_enabled: bool = false,
    baud_rate: c.ViUInt32 = 9600,
    data_bits: c.ViUInt16 = 8,
    parity: c.ViUInt16 = c.VI_ASRL_PAR_NONE,
    stop_bits: c.ViUInt16 = c.VI_ASRL_STOP_ONE,
    flow_control: c.ViUInt16 = c.VI_ASRL_FLOW_NONE,
};

const Instrument = struct {
    /// Values by upper-case header. Owned.
    settings: std.StringArrayHashMapUnmanaged([]u8) = .empty,
    locked: bool = false,
};

fn lock() void {
    while (!mutex.tryLock()) std.atomic.spinLoopHint();
}

/// Forgets every instrument and handle, as if the library were loaded anew.
pub fn reset() void {
    lock();
    defer mutex.unlock();
    for (handles.values()) |*handle| switch (handle.*) {
        .session => |*session| session.reply.deinit(gpa),
        else => {},
    };
    handles.clearAndFree(gpa);
    for (instruments.keys(), instruments.values()) |name, *instrument| {
        forget(instrument);
        instrument.settings.deinit(gpa);
        gpa.free(name);
    }
    instruments.clearAndFree(gpa);
}

/// Forgets what the instrument was set to.
fn forget(instrument: *Instrument) void {
    for (instrument.settings.keys(), instrument.settings.values()) |header, value| {
        gpa.free(header);
        gpa.free(value);
    }
    instrument.settings.clearRetainingCapacity();
}

fn addHandle(handle: Handle) error{OutOfMemory}!c.ViObject {
    const id = next_handle;
    try handles.put(gpa, id, handle);
    next_handle += 1;
    return id;
}

fn sessionOf(object: c.ViObject) ?*Session {
    const handle = handles.getPtr(object) orelse return null;
    return switch (handle.*) {
        .session => |*session| session,
        else => null,
    };
}

fn isFake(resource: []const u8) bool {
    return std.ascii.findIgnoreCase(resource, "FAKE") != null;
}

fn interfaceTypeOf(resource: []const u8) c.ViUInt16 {
    if (std.ascii.startsWithIgnoreCase(resource, "ASRL")) return c.VI_INTF_ASRL;
    if (std.ascii.startsWithIgnoreCase(resource, "TCPIP")) return c.VI_INTF_TCPIP;
    if (std.ascii.startsWithIgnoreCase(resource, "USB")) return c.VI_INTF_USB;
    if (std.ascii.startsWithIgnoreCase(resource, "GPIB")) return c.VI_INTF_GPIB;
    return 0;
}

/// Writes `text` and a NUL into a buffer of VISA's, which has room for 256
/// bytes.
fn copyString(dest: [*]u8, text: []const u8) void {
    const len = @min(text.len, 255);
    @memcpy(dest[0..len], text[0..len]);
    dest[len] = 0;
}

pub fn viOpenDefaultRM(vi: c.ViPSession) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    vi.* = addHandle(.resource_manager) catch return c.VI_ERROR_ALLOC;
    return c.VI_SUCCESS;
}

pub fn viFindRsrc(_: c.ViSession, _: c.ViConstString, list: c.ViPFindList, count: c.ViPUInt32, desc: [*]u8) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    list.* = addHandle(.{ .find_list = 1 }) catch return c.VI_ERROR_ALLOC;
    count.* = resources.len;
    copyString(desc, resources[0]);
    return c.VI_SUCCESS;
}

pub fn viFindNext(list: c.ViFindList, desc: [*]u8) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    const handle = handles.getPtr(list) orelse return c.VI_ERROR_INV_OBJECT;
    const next = switch (handle.*) {
        .find_list => |*next| next,
        else => return c.VI_ERROR_INV_OBJECT,
    };
    if (next.* >= resources.len) return c.VI_ERROR_RSRC_NFOUND;
    copyString(desc, resources[next.*]);
    next.* += 1;
    return c.VI_SUCCESS;
}

pub fn viOpen(_: c.ViSession, name: c.ViConstRsrc, mode: c.ViAccessMode, _: c.ViUInt32, vi: c.ViPSession) callconv(.c) c.ViStatus {
    const resource = std.mem.span(name);
    if (!isFake(resource)) return c.VI_ERROR_RSRC_NFOUND;
    lock();
    defer mutex.unlock();
    const upper = std.ascii.allocUpperString(gpa, resource) catch return c.VI_ERROR_ALLOC;
    const entry = instruments.getOrPut(gpa, upper) catch {
        gpa.free(upper);
        return c.VI_ERROR_ALLOC;
    };
    if (entry.found_existing) gpa.free(upper) else entry.value_ptr.* = .{};

    const exclusive = mode & c.VI_EXCLUSIVE_LOCK != 0;
    if (exclusive and entry.value_ptr.locked) return c.VI_ERROR_RSRC_LOCKED;
    vi.* = addHandle(.{ .session = .{
        .resource = entry.key_ptr.*,
        .interface_type = interfaceTypeOf(resource),
        .holds_lock = exclusive,
    } }) catch return c.VI_ERROR_ALLOC;
    if (exclusive) entry.value_ptr.locked = true;
    return c.VI_SUCCESS;
}

pub fn viClose(object: c.ViObject) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    var removed = handles.fetchSwapRemove(object) orelse return c.VI_ERROR_INV_OBJECT;
    switch (removed.value) {
        .session => |*session| {
            if (session.holds_lock) instruments.getPtr(session.resource).?.locked = false;
            session.reply.deinit(gpa);
        },
        else => {},
    }
    return c.VI_SUCCESS;
}

pub fn viWrite(vi: c.ViSession, buf: c.ViConstBuf, count: c.ViUInt32, written: c.ViPUInt32) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    const session = sessionOf(vi) orelse return c.VI_ERROR_INV_OBJECT;
    // A new message discards an answer that was not read, as instruments do.
    session.reply.clearRetainingCapacity();
    session.read = 0;
    const instrument = instruments.getPtr(session.resource).?;
    var commands = std.mem.splitScalar(u8, std.mem.trimEnd(u8, buf[0..count], "\r\n"), ';');
    while (commands.next()) |command| {
        execute(instrument, &session.reply, std.mem.trim(u8, command, " \t")) catch return c.VI_ERROR_ALLOC;
    }
    if (session.reply.items.len > 0) session.reply.append(gpa, '\n') catch return c.VI_ERROR_ALLOC;
    written.* = count;
    return c.VI_SUCCESS;
}

fn execute(instrument: *Instrument, reply: *std.ArrayList(u8), command: []const u8) !void {
    if (command.len == 0) return;
    const end = std.mem.indexOfAny(u8, command, " \t") orelse command.len;
    var buffer: [64]u8 = undefined;
    if (end > buffer.len) return;
    const header = std.mem.trimStart(u8, std.ascii.upperString(&buffer, command[0..end]), ":");
    const argument = std.mem.trim(u8, command[end..], " \t");
    if (std.mem.endsWith(u8, header, "?")) {
        if (reply.items.len > 0) try reply.append(gpa, ';');
        return answer(instrument, reply, header[0 .. header.len - 1]);
    }
    if (std.mem.eql(u8, header, "*RST")) return forget(instrument);

    const value = try gpa.dupe(u8, argument);
    errdefer gpa.free(value);
    const entry = try instrument.settings.getOrPut(gpa, header);
    if (entry.found_existing) {
        gpa.free(entry.value_ptr.*);
    } else {
        entry.key_ptr.* = gpa.dupe(u8, header) catch |err| {
            instrument.settings.swapRemoveAt(entry.index);
            return err;
        };
    }
    entry.value_ptr.* = value;
}

fn answer(instrument: *Instrument, reply: *std.ArrayList(u8), header: []const u8) !void {
    if (std.mem.eql(u8, header, "*IDN")) return reply.appendSlice(gpa, identity);
    if (std.mem.eql(u8, header, "SYST:ERR") or std.mem.eql(u8, header, "SYSTEM:ERROR")) return reply.appendSlice(gpa, "0,\"No error\"");
    if (std.mem.startsWith(u8, header, "MEAS:")) {
        const setting = instrument.settings.get(header["MEAS:".len..]) orelse "5";
        const target = std.fmt.parseFloat(f64, setting) catch 5;
        return reply.print(gpa, "{d:.6}", .{target * (1 + (noise.random().float(f64) - 0.5) / 500)});
    }
    try reply.appendSlice(gpa, instrument.settings.get(header) orelse "0");
}

pub fn viRead(vi: c.ViSession, buf: c.ViPBuf, count: c.ViUInt32, read: c.ViPUInt32) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    const session = sessionOf(vi) orelse return c.VI_ERROR_INV_OBJECT;
    const pending = session.reply.items[session.read..];
    if (pending.len == 0) {
        read.* = 0;
        return c.VI_ERROR_TMO;
    }
    const len = @min(pending.len, count);
    @memcpy(buf[0..len], pending[0..len]);
    session.read += len;
    read.* = @intCast(len);
    if (session.read < session.reply.items.len) return c.VI_SUCCESS_MAX_CNT;
    session.reply.clearRetainingCapacity();
    session.read = 0;
    return if (session.term_char_enabled) c.VI_SUCCESS_TERM_CHAR else c.VI_SUCCESS;
}

pub fn viSetAttribute(object: c.ViObject, attribute: c.ViAttr, value: c.ViAttrState) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    const session = sessionOf(object) orelse return c.VI_SUCCESS;
    switch (attribute) {
        c.VI_ATTR_TERMCHAR_EN => session.term_char_enabled = value != 0,
        c.VI_ATTR_ASRL_BAUD => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            if (value == 0 or value > std.math.maxInt(c.ViUInt32)) return c.VI_ERROR_NSUP_ATTR_STATE;
            session.baud_rate = @intCast(value);
        },
        c.VI_ATTR_ASRL_DATA_BITS => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            if (value < 5 or value > 8) return c.VI_ERROR_NSUP_ATTR_STATE;
            session.data_bits = @intCast(value);
        },
        c.VI_ATTR_ASRL_PARITY => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            switch (value) {
                c.VI_ASRL_PAR_NONE, c.VI_ASRL_PAR_ODD, c.VI_ASRL_PAR_EVEN, c.VI_ASRL_PAR_MARK, c.VI_ASRL_PAR_SPACE => session.parity = @intCast(value),
                else => return c.VI_ERROR_NSUP_ATTR_STATE,
            }
        },
        c.VI_ATTR_ASRL_STOP_BITS => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            switch (value) {
                c.VI_ASRL_STOP_ONE, c.VI_ASRL_STOP_ONE5, c.VI_ASRL_STOP_TWO => session.stop_bits = @intCast(value),
                else => return c.VI_ERROR_NSUP_ATTR_STATE,
            }
        },
        c.VI_ATTR_ASRL_FLOW_CNTRL => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            switch (value) {
                c.VI_ASRL_FLOW_NONE, c.VI_ASRL_FLOW_XON_XOFF, c.VI_ASRL_FLOW_RTS_CTS, c.VI_ASRL_FLOW_DTR_DSR => session.flow_control = @intCast(value),
                else => return c.VI_ERROR_NSUP_ATTR_STATE,
            }
        },
        else => {},
    }
    return c.VI_SUCCESS;
}

pub fn viParseRsrcEx(_: c.ViSession, name: c.ViConstRsrc, interface_type: c.ViPUInt16, interface_number: c.ViPUInt16, class: [*]u8, expanded: [*]u8, alias: [*]u8) callconv(.c) c.ViStatus {
    const resource = std.mem.span(name);
    if (!isFake(resource)) return c.VI_ERROR_RSRC_NFOUND;
    var buffer: [255]u8 = undefined;
    const len = @min(resource.len, buffer.len);
    copyString(expanded, std.ascii.upperString(&buffer, resource[0..len]));
    copyString(class, "INSTR");
    copyString(alias, "");
    interface_type.* = interfaceTypeOf(resource);
    interface_number.* = 0;
    return c.VI_SUCCESS;
}

pub fn viWriteAsync(_: c.ViSession, _: c.ViConstBuf, _: c.ViUInt32, _: c.ViPJobId) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

pub fn viReadAsync(_: c.ViSession, _: c.ViPBuf, _: c.ViUInt32, _: c.ViPJobId) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

pub fn viEnableEvent(_: c.ViSession, _: c.ViEventType, _: c.ViUInt16, _: c.ViEventFilter) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

pub fn viDisableEvent(_: c.ViSession, _: c.ViEventType, _: c.ViUInt16) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

pub fn viTerminate(_: c.ViObject, _: c.ViUInt16, _: c.ViJobId) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

pub fn viGetAttribute(object: c.ViObject, attribute: c.ViAttr, value: ?*anyopaque) callconv(.c) c.ViStatus {
    lock();
    defer mutex.unlock();
    const session = sessionOf(object) orelse return c.VI_ERROR_INV_OBJECT;
    const out = value orelse return c.VI_ERROR_INV_OBJECT;
    switch (attribute) {
        c.VI_ATTR_INTF_TYPE => @as(*c.ViUInt16, @ptrCast(@alignCast(out))).* = session.interface_type,
        c.VI_ATTR_ASRL_BAUD => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            @as(*c.ViUInt32, @ptrCast(@alignCast(out))).* = session.baud_rate;
        },
        c.VI_ATTR_ASRL_DATA_BITS => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            @as(*c.ViUInt16, @ptrCast(@alignCast(out))).* = session.data_bits;
        },
        c.VI_ATTR_ASRL_PARITY => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            @as(*c.ViUInt16, @ptrCast(@alignCast(out))).* = session.parity;
        },
        c.VI_ATTR_ASRL_STOP_BITS => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            @as(*c.ViUInt16, @ptrCast(@alignCast(out))).* = session.stop_bits;
        },
        c.VI_ATTR_ASRL_FLOW_CNTRL => {
            if (session.interface_type != c.VI_INTF_ASRL) return c.VI_ERROR_NSUP_ATTR;
            @as(*c.ViUInt16, @ptrCast(@alignCast(out))).* = session.flow_control;
        },
        else => return c.VI_ERROR_NSUP_OPER,
    }
    return c.VI_SUCCESS;
}

pub fn viInstallHandler(_: c.ViSession, _: c.ViEventType, _: c.ViHndlr, _: c.ViAddr) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

pub fn viUninstallHandler(_: c.ViSession, _: c.ViEventType, _: c.ViHndlr, _: c.ViAddr) callconv(.c) c.ViStatus {
    return c.VI_ERROR_NSUP_OPER;
}

test "an instrument answers what it was set to, and takes one exclusive session" {
    const ResourceManager = @import("ResourceManager.zig");
    const VisaInstrument = @import("Instrument.zig");
    reset();
    defer reset();
    const gpa_test = std.testing.allocator;

    var rm: ResourceManager = try .init(&vtable);
    defer rm.deinit();
    var found = try rm.listResources(gpa_test);
    defer found.deinit();
    try std.testing.expectEqual(resources.len, found.items.len);
    // Each is listed with its canonical name, which is not how VISA lists it.
    try std.testing.expectEqualStrings(resources[1], found.items[1].name);
    try std.testing.expectEqualStrings("USB0::0X1234::0X5678::FAKE01::INSTR", found.items[1].canonical);

    var instrument: VisaInstrument = .init(rm.session, &vtable);
    try instrument.open(gpa_test, "tcpip0::fake-psu::INSTR", .{ .read_termination = try .init("\n") });
    defer instrument.deinit();
    try instrument.write("VOLT 2.5;OUTP ON\n");
    const answers = try instrument.queryToOwned(gpa_test, "VOLT?;OUTP?;CURR?\n");
    defer gpa_test.free(answers);
    try std.testing.expectEqualStrings("2.5;ON;0", answers);
    const measured = try instrument.queryToOwned(gpa_test, "MEAS:VOLT?\n");
    defer gpa_test.free(measured);
    try std.testing.expectApproxEqRel(@as(f64, 2.5), try std.fmt.parseFloat(f64, measured), 0.01);
    try std.testing.expectError(error.TimeoutError, instrument.readToOwned(gpa_test));
    try instrument.write("*RST\n");
    const after_reset = try instrument.queryToOwned(gpa_test, "VOLT?\n");
    defer gpa_test.free(after_reset);
    try std.testing.expectEqualStrings("0", after_reset);

    var second: VisaInstrument = .init(rm.session, &vtable);
    try std.testing.expectError(error.InstrumentLocked, second.open(gpa_test, "TCPIP0::FAKE-PSU::INSTR", .{}));
    try std.testing.expectError(error.ResourceNotFound, second.open(gpa_test, "TCPIP0::10.0.0.1::INSTR", .{}));
}
