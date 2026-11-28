const std = @import("std");
const builtin = @import("builtin");
const c = @import("bindings.zig").c;

const platform = if (builtin.os.tag == .windows)
    @import("loader/windows.zig")
else
    @import("loader/posix.zig");

// ---------------------------------------------------------------------------
// Vtable — resolved by `load()` at run time; `Env` does so on first use.
// ---------------------------------------------------------------------------

pub const Vtable = struct {
    // Required — every VISA implementation must provide these.
    viOpenDefaultRM: *const fn (c.ViPSession) callconv(.c) c.ViStatus,
    viFindRsrc: *const fn (c.ViSession, c.ViConstString, c.ViPFindList, c.ViPUInt32, [*]u8) callconv(.c) c.ViStatus,
    viFindNext: *const fn (c.ViFindList, [*]u8) callconv(.c) c.ViStatus,
    viOpen: *const fn (c.ViSession, c.ViConstRsrc, c.ViAccessMode, c.ViUInt32, c.ViPSession) callconv(.c) c.ViStatus,
    viClose: *const fn (c.ViObject) callconv(.c) c.ViStatus,
    viRead: *const fn (c.ViSession, c.ViPBuf, c.ViUInt32, c.ViPUInt32) callconv(.c) c.ViStatus,
    viWrite: *const fn (c.ViSession, c.ViConstBuf, c.ViUInt32, c.ViPUInt32) callconv(.c) c.ViStatus,
    viSetAttribute: *const fn (c.ViObject, c.ViAttr, c.ViAttrState) callconv(.c) c.ViStatus,
    viParseRsrcEx: *const fn (c.ViSession, c.ViConstRsrc, c.ViPUInt16, c.ViPUInt16, [*]u8, [*]u8, [*]u8) callconv(.c) c.ViStatus,

    // Async I/O — required; all standard VISA implementations expose these.
    viWriteAsync: *const fn (c.ViSession, c.ViConstBuf, c.ViUInt32, c.ViPJobId) callconv(.c) c.ViStatus,
    viReadAsync: *const fn (c.ViSession, c.ViPBuf, c.ViUInt32, c.ViPJobId) callconv(.c) c.ViStatus,
    viEnableEvent: *const fn (c.ViSession, c.ViEventType, c.ViUInt16, c.ViEventFilter) callconv(.c) c.ViStatus,
    viDisableEvent: *const fn (c.ViSession, c.ViEventType, c.ViUInt16) callconv(.c) c.ViStatus,
    viTerminate: *const fn (c.ViObject, c.ViUInt16, c.ViJobId) callconv(.c) c.ViStatus,
    viGetAttribute: *const fn (c.ViObject, c.ViAttr, ?*anyopaque) callconv(.c) c.ViStatus,
    viInstallHandler: *const fn (c.ViSession, c.ViEventType, c.ViHndlr, c.ViAddr) callconv(.c) c.ViStatus,
    viUninstallHandler: *const fn (c.ViSession, c.ViEventType, c.ViHndlr, c.ViAddr) callconv(.c) c.ViStatus,
};

pub const Error = error{ VisaLibraryNotFound, VisaSymbolMissing };

pub const LoadDiagnostic = struct {
    /// Explicit path that was tried (null when platform defaults were searched).
    path: ?[]const u8 = null,
    /// Name of the missing symbol (only set for `VisaSymbolMissing`).
    symbol: ?[]const u8 = null,
};

/// Platform-specific VISA shared library names tried in order when no explicit path is given.
pub const default_lib_names: []const []const u8 = switch (builtin.os.tag) {
    .macos => &.{
        "/Library/Frameworks/VISA.framework/VISA",
        "/Library/Frameworks/VISA.framework/Versions/Current/VISA",
    },
    .windows => &.{ "visa64.dll", "visa32.dll" },
    .linux => &.{ "libvisa.so", "libvisa.so.0" },
    else => &.{}, // unsupported platform — load() will always return error.VisaLibraryNotFound
};

/// Opens the VISA shared library and resolves all required symbols.
///
/// `path` — if non-null, only that path is tried; otherwise `default_lib_names`
/// are tried in order.
///
/// Returns `error.VisaLibraryNotFound` when the library cannot be opened, or
/// `error.VisaSymbolMissing` when a required symbol is not found.
///
/// The library handle is intentionally never closed: VISA must remain loaded
/// for the entire process lifetime because the returned function pointers
/// become invalid after dlclose.
pub fn load(path: ?[]const u8, diag: ?*LoadDiagnostic) Error!Vtable {
    var handle = platform.open(path, default_lib_names) orelse {
        if (diag) |d| d.* = .{ .path = path };
        return error.VisaLibraryNotFound;
    };
    return resolveVtable(&handle, diag);
}

fn resolveVtable(handle: *platform.Handle, diag: ?*LoadDiagnostic) Error!Vtable {
    var vtable: Vtable = undefined;
    const info = @typeInfo(Vtable).@"struct";
    inline for (info.field_names, info.field_types) |name, T| {
        @field(vtable, name) = platform.lookup(handle, T, name) orelse {
            if (diag) |d| d.* = .{ .symbol = name };
            return error.VisaSymbolMissing;
        };
    }
    return vtable;
}
