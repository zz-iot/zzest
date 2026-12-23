//! Schema-independent pure-Zig helpers shared by both control and worker build
//! roots. Must NEVER import `zzdds` or `zidl`.

pub const clock = @import("clock.zig");
pub const guid = @import("guid.zig");
pub const frame = @import("frame.zig");
pub const fixture = @import("fixture.zig");
pub const stats = @import("stats.zig");

test {
    _ = clock;
    _ = guid;
    _ = frame;
    _ = fixture;
    _ = stats;
}
