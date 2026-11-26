const bindings = @import("bindings.zig");
const instrument = @import("../instrument.zig");
/// Resource manager API for VISA discovery.
pub const ResourceManager = @import("ResourceManager.zig");
/// Instrument API for VISA reads, writes, and queries.
pub const Instrument = @import("Instrument.zig");
/// Runtime VISA library loader — call `loader.load()` once at startup.
pub const loader = @import("loader.zig");
/// A stand-in for a VISA library, for tests and for trying operor without
/// instruments.
pub const fake = @import("fake.zig");

/// Re-exported raw VISA C bindings.
pub const c = bindings.c;
/// Re-exported project-level VISA error set.
pub const Error = bindings.Error;
/// Re-exported helper for converting raw VISA status codes into Zig errors.
pub const checkStatus = bindings.checkStatus;
/// Re-exported VISA session handle type.
pub const ViSession = bindings.ViSession;
/// Re-exported VISA status code type.
pub const ViStatus = bindings.ViStatus;
/// Re-exported VISA unsigned 32-bit integer type.
pub const ViUInt32 = bindings.ViUInt32;
/// Re-exported fixed-size termination buffer type.
pub const Termination = instrument.Termination;
/// Re-exported VISA async job identifier type.
pub const ViJobId = bindings.ViJobId;
