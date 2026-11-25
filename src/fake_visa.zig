//! The fake VISA library (src/visa/fake.zig) as a shared library, which
//! `zig build fake-visa` builds for `--visa-lib`, to try operor without
//! instruments.
const std = @import("std");
const fake = @import("visa/fake.zig");
const loader = @import("visa/loader.zig");

comptime {
    for (std.meta.fieldNames(loader.Vtable)) |name| @export(&@field(fake, name), .{ .name = name });
}
