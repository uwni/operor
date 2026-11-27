const std = @import("std");
const bindings = @import("bindings.zig");
const instrument = @import("../instrument.zig");
/// Resource manager API for VISA discovery.
pub const ResourceManager = @import("ResourceManager.zig");
/// Instrument API for VISA reads, writes, and queries.
pub const Instrument = @import("Instrument.zig");
/// Loads the VISA library at run time; `Env` does so on first use.
pub const loader = @import("loader.zig");
/// A stand-in for a VISA library, for tests and for trying operor without
/// instruments.
pub const fake = @import("fake.zig");

pub const c = bindings.c;
pub const Error = bindings.Error;
pub const checkStatus = bindings.checkStatus;
pub const ViSession = bindings.ViSession;
pub const ViStatus = bindings.ViStatus;
pub const ViUInt32 = bindings.ViUInt32;
pub const Termination = instrument.Termination;
pub const SerialOptions = instrument.SerialOptions;
pub const ViJobId = bindings.ViJobId;

test {
    std.testing.refAllDecls(@This());
}
