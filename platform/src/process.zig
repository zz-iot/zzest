//! Child process spawning and bounded cleanup helpers (spec §10).

const std = @import("std");
const builtin = @import("builtin");

pub const ManagedChild = struct {
    child: std.process.Child,
    reaped: bool = false,
    last_term: ?std.process.Child.Term = null,

    pub const StdIo = std.process.SpawnOptions.StdIo;

    pub const Options = struct {
        stdin: StdIo = .ignore,
        stdout: StdIo = .inherit,
        stderr: StdIo = .inherit,
    };

    pub fn spawn(io: std.Io, argv: []const []const u8) !ManagedChild {
        return spawnWithOptions(io, argv, .{});
    }

    pub fn spawnWithOptions(io: std.Io, argv: []const []const u8, opts: Options) !ManagedChild {
        const child = try std.process.spawn(io, .{
            .argv = argv,
            .stdin = opts.stdin,
            .stdout = opts.stdout,
            .stderr = opts.stderr,
        });
        return .{ .child = child };
    }

    /// Waits for clean exit up to `timeout_ms`; if the child has not exited
    /// within the bound, forcibly kills it and returns `error.ExitTimeout`.
    pub fn waitBounded(self: *ManagedChild, io: std.Io, timeout_ms: u32) !std.process.Child.Term {
        if (self.reaped) return self.last_term orelse .{ .unknown = 1 };

        if (comptime builtin.os.tag == .windows) {
            const win = struct {
                const WAIT_OBJECT_0: std.os.windows.DWORD = 0x00000000;
                const WAIT_TIMEOUT: std.os.windows.DWORD = 0x00000102;
                extern "kernel32" fn WaitForSingleObject(h: std.os.windows.HANDLE, ms: std.os.windows.DWORD) callconv(.winapi) std.os.windows.DWORD;
            };
            const h = self.child.id orelse {
                self.reaped = true;
                self.last_term = .{ .exited = 0 };
                return .{ .exited = 0 };
            };
            const wait_ms: std.os.windows.DWORD = @min(timeout_ms, 0xFFFF_FFFE);
            const rc = win.WaitForSingleObject(h, wait_ms);
            if (rc == win.WAIT_OBJECT_0) {
                const term = try self.child.wait(io);
                self.reaped = true;
                self.last_term = term;
                return term;
            }
            self.kill(io);
            return if (rc == win.WAIT_TIMEOUT) error.ExitTimeout else error.WaitFailed;
        } else {
            const now_raw = std.Io.Clock.awake.now(io).nanoseconds;
            const start_ns: u64 = if (now_raw > 0) @intCast(now_raw) else 0;
            const deadline_ns = std.math.add(u64, start_ns, @as(u64, timeout_ms) * std.time.ns_per_ms) catch std.math.maxInt(u64);

            const pid = self.child.id orelse {
                self.reaped = true;
                self.last_term = .{ .exited = 0 };
                return .{ .exited = 0 };
            };
            while (true) {
                var status: c_int = 0;
                const rc = std.c.waitpid(pid, &status, std.c.W.NOHANG);
                if (rc == pid) {
                    // Already reaped by waitpid; mark child.id = null so
                    // kill() won't reuse the PID.
                    self.child.id = null;
                    self.reaped = true;
                    const term = decodePosixStatus(status);
                    self.last_term = term;
                    return term;
                }
                if (rc < 0 and std.posix.errno(rc) != .INTR) {
                    self.child.id = null;
                    self.reaped = true;
                    return error.WaitFailed;
                }
                const cur_raw = std.Io.Clock.awake.now(io).nanoseconds;
                const cur_ns: u64 = if (cur_raw > 0) @intCast(cur_raw) else 0;
                if (cur_ns >= deadline_ns) {
                    self.kill(io);
                    return error.ExitTimeout;
                }
                const sleep_dur = std.Io.Clock.Duration{
                    .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
                    .clock = .awake,
                };
                sleep_dur.sleep(io) catch {};
            }
        }
    }

    pub fn kill(self: *ManagedChild, io: std.Io) void {
        if (self.reaped) return;
        self.child.kill(io);
        self.reaped = true;
        self.last_term = .{ .unknown = 1 };
    }
};

fn decodePosixStatus(status: c_int) std.process.Child.Term {
    const s: u32 = @bitCast(status);
    if (std.c.W.IFEXITED(s)) {
        return .{ .exited = std.c.W.EXITSTATUS(s) };
    }
    if (std.c.W.IFSIGNALED(s)) {
        return .{ .signal = std.c.W.TERMSIG(s) };
    }
    if (std.c.W.IFSTOPPED(s)) {
        return .{ .stopped = std.c.W.STOPSIG(s) };
    }
    return .{ .unknown = s };
}

test "ManagedChild waitBounded handles clean exit and forced kill on timeout" {
    const io = std.testing.io;
    const quick_argv: []const []const u8 = if (comptime builtin.os.tag == .windows)
        &.{ "cmd.exe", "/c", "exit", "0" }
    else
        &.{ "/bin/sh", "-c", "exit 0" };
    const stuck_argv: []const []const u8 = if (comptime builtin.os.tag == .windows)
        &.{ "ping.exe", "-n", "30", "127.0.0.1" }
    else
        &.{ "/bin/sh", "-c", "exec sleep 30" };

    var quick = try ManagedChild.spawnWithOptions(io, quick_argv, .{ .stdout = .ignore, .stderr = .ignore });
    defer quick.kill(io);
    const term = try quick.waitBounded(io, 2_000);
    try std.testing.expect(term.success());

    var stuck = try ManagedChild.spawnWithOptions(io, stuck_argv, .{ .stdout = .ignore, .stderr = .ignore });
    defer stuck.kill(io);
    try std.testing.expectError(error.ExitTimeout, stuck.waitBounded(io, 50));
}
