//! Child process-tree spawning, OS lifetime containment, and bounded cleanup
//! (spec §10, A09).
//!
//! - Linux / macOS: spawns each child in its own process group (`pgid = 0`) so
//!   `SIGTERM` / `SIGKILL` to `-pgid` cleans up the entire descendant tree.
//! - Windows: assigns each child to an owned Win32 Job Object with
//!   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` so both explicit termination and
//!   parent death clean up the entire descendant tree.

const std = @import("std");
const builtin = @import("builtin");

const is_windows = builtin.os.tag == .windows;

pub const DEFAULT_GRACE_MS: u32 = 5_000;
pub const DEFAULT_FORCE_MS: u32 = 5_000;

const win = if (is_windows) struct {
    const HANDLE = std.os.windows.HANDLE;
    const BOOL = std.os.windows.BOOL;
    const DWORD = std.os.windows.DWORD;
    const UINT = std.os.windows.UINT;
    const SIZE_T = usize;
    const ULONG_PTR = usize;
    const LARGE_INTEGER = i64;
    const WAIT_OBJECT_0: DWORD = 0x00000000;
    const WAIT_TIMEOUT: DWORD = 0x00000102;
    const JobObjectExtendedLimitInformation: DWORD = 9;
    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: DWORD = 0x00002000;

    const JOBOBJECT_BASIC_LIMIT_INFORMATION = extern struct {
        PerProcessUserTimeLimit: LARGE_INTEGER = 0,
        PerJobUserTimeLimit: LARGE_INTEGER = 0,
        LimitFlags: DWORD = 0,
        MinimumWorkingSetSize: SIZE_T = 0,
        MaximumWorkingSetSize: SIZE_T = 0,
        ActiveProcessLimit: DWORD = 0,
        Affinity: ULONG_PTR = 0,
        PriorityClass: DWORD = 0,
        SchedulingClass: DWORD = 0,
    };

    const IO_COUNTERS = extern struct {
        ReadOperationCount: u64 = 0,
        WriteOperationCount: u64 = 0,
        OtherOperationCount: u64 = 0,
        ReadTransferCount: u64 = 0,
        WriteTransferCount: u64 = 0,
        OtherTransferCount: u64 = 0,
    };

    const JOBOBJECT_EXTENDED_LIMIT_INFORMATION = extern struct {
        BasicLimitInformation: JOBOBJECT_BASIC_LIMIT_INFORMATION = .{},
        IoInfo: IO_COUNTERS = .{},
        ProcessMemoryLimit: SIZE_T = 0,
        JobMemoryLimit: SIZE_T = 0,
        PeakProcessMemoryUsed: SIZE_T = 0,
        PeakJobMemoryUsed: SIZE_T = 0,
    };

    extern "kernel32" fn CreateJobObjectW(lpJobAttributes: ?*anyopaque, lpName: ?[*:0]const u16) callconv(.winapi) ?HANDLE;
    extern "kernel32" fn SetInformationJobObject(
        hJob: HANDLE,
        JobObjectInformationClass: DWORD,
        lpJobObjectInformation: *const anyopaque,
        cbJobObjectInformationLength: DWORD,
    ) callconv(.winapi) BOOL;
    extern "kernel32" fn AssignProcessToJobObject(hJob: HANDLE, hProcess: HANDLE) callconv(.winapi) BOOL;
    extern "kernel32" fn TerminateJobObject(hJob: HANDLE, uExitCode: UINT) callconv(.winapi) BOOL;
    extern "kernel32" fn WaitForSingleObject(h: HANDLE, ms: DWORD) callconv(.winapi) DWORD;
    extern "kernel32" fn CloseHandle(hObject: HANDLE) callconv(.winapi) BOOL;
} else struct {};

pub const ManagedChild = struct {
    child: std.process.Child,
    pgid: if (is_windows) void else std.posix.pid_t = if (is_windows) {} else 0,
    job_handle: if (is_windows) ?win.HANDLE else void = if (is_windows) null else {},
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
        var child = try std.process.spawn(io, .{
            .argv = argv,
            .stdin = opts.stdin,
            .stdout = opts.stdout,
            .stderr = opts.stderr,
            .pgid = if (comptime is_windows) null else 0,
        });
        errdefer child.kill(io);

        if (comptime is_windows) {
            var job: ?win.HANDLE = null;
            if (child.id) |proc_handle| {
                if (win.CreateJobObjectW(null, null)) |h_job| {
                    var info = win.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{};
                    info.BasicLimitInformation.LimitFlags = win.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                    if (win.SetInformationJobObject(
                        h_job,
                        win.JobObjectExtendedLimitInformation,
                        &info,
                        @sizeOf(win.JOBOBJECT_EXTENDED_LIMIT_INFORMATION),
                    ) != .FALSE and win.AssignProcessToJobObject(h_job, proc_handle) != .FALSE) {
                        job = h_job;
                    } else {
                        _ = win.CloseHandle(h_job);
                    }
                }
            }
            return .{
                .child = child,
                .job_handle = job,
            };
        } else {
            return .{
                .child = child,
                .pgid = child.id orelse 0,
            };
        }
    }

    /// Waits for clean exit up to `timeout_ms`; if the child has not exited
    /// within the bound, forcibly kills its process tree and returns `error.ExitTimeout`.
    pub fn waitBounded(self: *ManagedChild, io: std.Io, timeout_ms: u32) !std.process.Child.Term {
        if (self.reaped) return self.last_term orelse .{ .unknown = 1 };

        if (comptime is_windows) {
            const h = self.child.id orelse {
                self.finishCleanup();
                self.last_term = .{ .exited = 0 };
                return .{ .exited = 0 };
            };
            const wait_ms: win.DWORD = @min(timeout_ms, 0xFFFF_FFFE);
            const rc = win.WaitForSingleObject(h, wait_ms);
            if (rc == win.WAIT_OBJECT_0) {
                const term = try self.child.wait(io);
                self.finishCleanup();
                self.last_term = term;
                return term;
            }
            self.kill(io);
            return if (rc == win.WAIT_TIMEOUT) error.ExitTimeout else error.WaitFailed;
        } else {
            if (try self.pollPosixExit(io, timeout_ms)) |term| {
                return term;
            }
            self.kill(io);
            return error.ExitTimeout;
        }
    }

    /// Bounded two-stage process-tree termination (spec §10, A09):
    ///   1. POSIX: sends SIGTERM to `-pgid` and waits up to `grace_ms`.
    ///      Windows: waits up to `grace_ms` for cooperative exit.
    ///   2. If still alive, sends SIGKILL to `-pgid` (POSIX) or calls
    ///      `TerminateJobObject` (Windows) and reaps within `force_ms`.
    /// Returns true if the process exited cleanly during grace, false if forced.
    pub fn terminateBounded(self: *ManagedChild, io: std.Io, grace_ms: u32, force_ms: u32) bool {
        if (self.reaped) return true;

        if (comptime is_windows) {
            if (self.child.id) |h| {
                const rc = win.WaitForSingleObject(h, @min(grace_ms, 0xFFFF_FFFE));
                if (rc == win.WAIT_OBJECT_0) {
                    const term = self.child.wait(io) catch .{ .unknown = 1 };
                    self.finishCleanup();
                    self.last_term = term;
                    return true;
                }
            }
            if (self.job_handle) |h_job| {
                _ = win.TerminateJobObject(h_job, 1);
            }
            if (self.child.id) |h| {
                _ = win.WaitForSingleObject(h, @min(force_ms, 0xFFFF_FFFE));
            }
            self.kill(io);
            return false;
        } else {
            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.TERM);
            }
            if ((self.pollPosixExit(io, grace_ms) catch null) != null) {
                return true;
            }
            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.KILL);
            }
            if ((self.pollPosixExit(io, force_ms) catch null) == null) {
                self.kill(io);
            }
            return false;
        }
    }

    pub fn kill(self: *ManagedChild, io: std.Io) void {
        if (self.reaped) return;
        if (comptime is_windows) {
            if (self.job_handle) |h_job| {
                _ = win.TerminateJobObject(h_job, 1);
            }
            self.child.kill(io);
            self.finishCleanup();
        } else {
            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.KILL);
            }
            self.child.kill(io);
            self.reaped = true;
        }
        self.last_term = .{ .unknown = 1 };
    }

    fn finishCleanup(self: *ManagedChild) void {
        if (comptime is_windows) {
            if (self.job_handle) |h_job| {
                _ = win.CloseHandle(h_job);
                self.job_handle = null;
            }
        }
        self.reaped = true;
    }

    fn pollPosixExit(self: *ManagedChild, io: std.Io, timeout_ms: u32) !?std.process.Child.Term {
        if (comptime is_windows) unreachable;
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
            if (cur_ns >= deadline_ns) return null;
            const sleep_dur = std.Io.Clock.Duration{
                .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
                .clock = .awake,
            };
            sleep_dur.sleep(io) catch {};
        }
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
    const quick_argv: []const []const u8 = if (comptime is_windows)
        &.{ "cmd.exe", "/c", "exit", "0" }
    else
        &.{ "/bin/sh", "-c", "exit 0" };
    const stuck_argv: []const []const u8 = if (comptime is_windows)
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

test "A09: ManagedChild terminateBounded cleans up descendant process tree" {
    const io = std.testing.io;
    const tree_argv: []const []const u8 = if (comptime is_windows)
        &.{ "cmd.exe", "/c", "ping.exe -n 30 127.0.0.1 >nul" }
    else
        // Trap SIGTERM so grace expires and forced SIGKILL to -pgid must kill both shell and sleep.
        &.{ "/bin/sh", "-c", "trap '' TERM; sleep 30 & wait" };

    var tree = try ManagedChild.spawnWithOptions(io, tree_argv, .{ .stdout = .ignore, .stderr = .ignore });
    defer tree.kill(io);

    // Give the shell a brief moment to spawn its grandchild.
    const brief = std.Io.Clock.Duration{
        .raw = .{ .nanoseconds = 50 * std.time.ns_per_ms },
        .clock = .awake,
    };
    brief.sleep(io) catch {};

    const graceful = tree.terminateBounded(io, 100, 1_000);
    try std.testing.expect(!graceful);
    try std.testing.expect(tree.reaped);
}
