//! The fake VISA library (src/visa/fake.zig) as a shared library, which
//! `zig build fake-visa` builds for `--visa-lib`, to try operor without
//! instruments.
const fake = @import("visa/fake.zig");
const loader = @import("visa/loader.zig");

comptime {
    for (@typeInfo(loader.Vtable).@"struct".field_names) |name| @export(&@field(fake, name), .{ .name = name });
}
