//! Portable OS IPC and child process backends (spec §3, §7.3, §10).
//! Must NEVER import `zzdds` or `zidl`.

pub const ipc = @import("ipc.zig");
pub const process = @import("process.zig");
pub const resource = @import("resource.zig");

test {
    _ = ipc;
    _ = process;
    _ = resource;
}
