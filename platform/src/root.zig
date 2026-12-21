//! Portable OS IPC and child process backends (spec §3, §7.3, §10).
//! Must NEVER import `zzdds` or `zidl`.

pub const ipc = @import("ipc.zig");
pub const process = @import("process.zig");

test {
    _ = ipc;
    _ = process;
}
