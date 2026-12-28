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
    extern "kernel32" fn GetProcessId(Process: HANDLE) callconv(.winapi) DWORD;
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
            const proc_handle = child.id orelse return error.JobObjectSetupFailed;
            const h_job = win.CreateJobObjectW(null, null) orelse return error.JobObjectSetupFailed;
            errdefer _ = win.CloseHandle(h_job);

            var info = win.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{};
            info.BasicLimitInformation.LimitFlags = win.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if (win.SetInformationJobObject(
                h_job,
                win.JobObjectExtendedLimitInformation,
                &info,
                @sizeOf(win.JOBOBJECT_EXTENDED_LIMIT_INFORMATION),
            ) == .FALSE) {
                return error.JobObjectSetupFailed;
            }
            if (win.AssignProcessToJobObject(h_job, proc_handle) == .FALSE) {
                return error.JobObjectSetupFailed;
            }
            return .{
                .child = child,
                .job_handle = h_job,
            };
        } else {
            return .{
                .child = child,
                .pgid = child.id orelse 0,
            };
        }
    }

    /// Returns the OS process identifier (PID on POSIX and Windows, or null if exited).
    pub fn osPid(self: *const ManagedChild) ?i64 {
        if (comptime is_windows) {
            if (self.reaped) return null;
            const h = self.child.id orelse return null;
            const pid = win.GetProcessId(h);
            return if (pid > 0) @intCast(pid) else null;
        }
        if (self.pgid > 0) return @intCast(self.pgid);
        return null;
    }

    /// Non-blocking check for full process-group exit (or direct child exit on
    /// Windows). Unlike `waitBounded`, this does NOT force-kill surviving
    /// process-group descendants when the direct child exits, preserving the
    /// caller's grace period (e.g. for shell wrappers that launch a candidate
    /// process without `exec`).
    pub fn tryPollGroupGone(self: *ManagedChild, io: std.Io) bool {
        if (comptime is_windows) {
            if (self.reaped) return true;
            const h = self.child.id orelse {
                self.finishCleanup();
                self.last_term = .{ .exited = 0 };
                return true;
            };
            const rc = win.WaitForSingleObject(h, 0);
            if (rc == win.WAIT_OBJECT_0) {
                const term: std.process.Child.Term = self.child.wait(io) catch .{ .unknown = 1 };
                self.finishCleanup();
                self.last_term = term;
                return true;
            }
            return false;
        } else {
            if (!self.reaped) {
                if (self.child.id) |pid| {
                    var status: c_int = 0;
                    const rc = std.c.waitpid(pid, &status, std.c.W.NOHANG);
                    if (rc == pid) {
                        self.child.id = null;
                        self.reaped = true;
                        self.last_term = decodePosixStatus(status);
                    } else if (rc < 0 and std.posix.errno(rc) != .INTR) {
                        self.child.id = null;
                        self.reaped = true;
                    }
                } else {
                    self.reaped = true;
                }
            }
            if (self.reaped and !self.posixGroupAlive()) {
                self.pgid = 0;
                return true;
            }
            return false;
        }
    }

    /// Sends a graceful termination signal (`SIGTERM` to `-pgid` on POSIX;
    /// no-op on Windows) without waiting or force-killing.
    pub fn sendGracefulTerm(self: *ManagedChild) void {
        if (comptime !is_windows) {
            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.TERM);
            }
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
    ///   1. POSIX: sends SIGTERM to `-pgid` and waits up to `grace_ms` for both
    ///      the direct child AND all process-group descendants to exit.
    ///      Windows: waits up to `grace_ms` for cooperative exit.
    ///   2. If still alive (or descendants remain in `-pgid`), sends SIGKILL to
    ///      `-pgid` (POSIX) or calls `TerminateJobObject` (Windows) and reaps
    ///      within `force_ms`.
    /// Returns true if the entire tree exited cleanly during grace, false if forced.
    pub fn terminateBounded(self: *ManagedChild, io: std.Io, grace_ms: u32, force_ms: u32) bool {
        if (comptime is_windows) {
            if (self.reaped) return true;
            if (self.child.id) |h| {
                const rc = win.WaitForSingleObject(h, @min(grace_ms, 0xFFFF_FFFE));
                if (rc == win.WAIT_OBJECT_0) {
                    const term: std.process.Child.Term = self.child.wait(io) catch .{ .unknown = 1 };
                    // Closing the KILL_ON_JOB_CLOSE job handle cleans up any surviving descendants.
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
            if (self.reaped and !self.posixGroupAlive()) {
                self.pgid = 0;
                return true;
            }

            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.TERM);
            }
            if (self.waitPosixGroupGone(io, grace_ms)) {
                self.pgid = 0;
                return true;
            }
            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.KILL);
            }
            if (!self.waitPosixGroupGone(io, force_ms)) {
                self.kill(io);
            } else {
                self.pgid = 0;
            }
            // Always retire pgid once cleanup finishes so a later deferred kill
            // can never signal an unrelated process group if the OS recycles the ID.
            self.pgid = 0;
            return false;
        }
    }

    pub fn kill(self: *ManagedChild, io: std.Io) void {
        if (comptime is_windows) {
            if (self.reaped) return;
            if (self.job_handle) |h_job| {
                _ = win.TerminateJobObject(h_job, 1);
            }
            self.child.kill(io);
            self.finishCleanup();
        } else {
            if (self.pgid > 0) {
                _ = std.c.kill(-self.pgid, std.posix.SIG.KILL);
                _ = self.waitPosixGroupGone(io, 1_000);
                self.pgid = 0;
            }
            if (!self.reaped) {
                self.child.kill(io);
                self.reaped = true;
            }
        }
        self.last_term = .{ .unknown = 1 };
    }

    fn posixGroupAlive(self: *const ManagedChild) bool {
        if (comptime is_windows) return false;
        if (self.pgid <= 0) return false;
        const rc = std.c.kill(-self.pgid, @fromBackingInt(0));
        if (rc == 0) return true;
        return std.posix.errno(rc) != .SRCH;
    }

    fn waitPosixGroupGone(self: *ManagedChild, io: std.Io, timeout_ms: u32) bool {
        if (comptime is_windows) unreachable;
        const now_raw = std.Io.Clock.awake.now(io).nanoseconds;
        const start_ns: u64 = if (now_raw > 0) @intCast(now_raw) else 0;
        const deadline_ns = std.math.add(u64, start_ns, @as(u64, timeout_ms) * std.time.ns_per_ms) catch std.math.maxInt(u64);

        while (true) {
            if (!self.reaped) {
                if (self.child.id) |pid| {
                    var status: c_int = 0;
                    const rc = std.c.waitpid(pid, &status, std.c.W.NOHANG);
                    if (rc == pid) {
                        self.child.id = null;
                        self.reaped = true;
                        self.last_term = decodePosixStatus(status);
                    } else if (rc < 0 and std.posix.errno(rc) != .INTR) {
                        self.child.id = null;
                        self.reaped = true;
                    }
                } else {
                    self.reaped = true;
                }
            }
            if (self.reaped and !self.posixGroupAlive()) return true;

            const cur_raw = std.Io.Clock.awake.now(io).nanoseconds;
            const cur_ns: u64 = if (cur_raw > 0) @intCast(cur_raw) else 0;
            if (cur_ns >= deadline_ns) return false;

            const sleep_dur = std.Io.Clock.Duration{
                .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
                .clock = .awake,
            };
            sleep_dur.sleep(io) catch {};
        }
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
                // Clean up any background descendants left in the process group
                // before retiring pgid (spec §10, A09).
                if (self.pgid > 0) {
                    if (self.posixGroupAlive()) {
                        _ = std.c.kill(-self.pgid, std.posix.SIG.KILL);
                        _ = self.waitPosixGroupGone(io, 1_000);
                    }
                    self.pgid = 0;
                }
                return term;
            }
            if (rc < 0 and std.posix.errno(rc) != .INTR) {
                self.child.id = null;
                self.pgid = 0;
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

    // POSIX: direct child exits cleanly after spawning a background descendant;
    // waitBounded must clean up the process group before retiring pgid.
    if (comptime !is_windows) {
        var bg = try ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "sleep 30 & exit 0" },
            .{ .stdout = .ignore, .stderr = .ignore },
        );
        defer bg.kill(io);
        const bg_pgid = bg.pgid;
        const bg_term = try bg.waitBounded(io, 2_000);
        try std.testing.expect(bg_term.success());
        try std.testing.expectEqual(@as(std.posix.pid_t, 0), bg.pgid);
        const probe = std.c.kill(-bg_pgid, @fromBackingInt(0));
        try std.testing.expect(probe != 0 and std.posix.errno(probe) == .SRCH);
    }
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

    // POSIX: direct child exits on SIGTERM while a grandchild traps SIGTERM;
    // terminateBounded must continue cleaning the process group until grandchild dies.
    if (comptime !is_windows) {
        var orphan_tree = try ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "(trap '' TERM; exec sleep 30) & wait" },
            .{ .stdout = .ignore, .stderr = .ignore },
        );
        defer orphan_tree.kill(io);
        brief.sleep(io) catch {};
        const pgid = orphan_tree.pgid;
        const orphan_graceful = orphan_tree.terminateBounded(io, 100, 1_000);
        try std.testing.expect(!orphan_graceful);
        try std.testing.expect(orphan_tree.reaped);
        const probe = std.c.kill(-pgid, @fromBackingInt(0));
        try std.testing.expect(probe != 0 and std.posix.errno(probe) == .SRCH);
    }
}

test "ManagedChild tryPollGroupGone and sendGracefulTerm preserve descendant grace" {
    if (comptime is_windows) return;
    const io = std.testing.io;

    // Shell spawns a short-lived background child and exits immediately;
    // tryPollGroupGone must wait for the descendant rather than force-killing it.
    var ch = try ManagedChild.spawnWithOptions(
        io,
        &.{ "/bin/sh", "-c", "(sleep 0.15) & exit 0" },
        .{ .stdout = .ignore, .stderr = .ignore },
    );
    defer ch.kill(io);

    try std.testing.expect(!ch.tryPollGroupGone(io));

    const deadline_ns = std.math.add(u64, @intCast(std.Io.Clock.awake.now(io).nanoseconds), 2 * std.time.ns_per_s) catch std.math.maxInt(u64);
    var gone = false;
    while (true) {
        if (ch.tryPollGroupGone(io)) {
            gone = true;
            break;
        }
        if (@as(u64, @intCast(std.Io.Clock.awake.now(io).nanoseconds)) >= deadline_ns) break;
        const d = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
        d.sleep(io) catch {};
    }
    try std.testing.expect(gone);
    try std.testing.expect(ch.reaped);
    try std.testing.expectEqual(@as(std.posix.pid_t, 0), ch.pgid);

    // sendGracefulTerm stops a sleeping process cleanly via tryPollGroupGone.
    var sleeper = try ManagedChild.spawnWithOptions(
        io,
        &.{ "/bin/sh", "-c", "exec sleep 30" },
        .{ .stdout = .ignore, .stderr = .ignore },
    );
    defer sleeper.kill(io);

    try std.testing.expect(!sleeper.tryPollGroupGone(io));
    sleeper.sendGracefulTerm();
    const s_deadline = std.math.add(u64, @intCast(std.Io.Clock.awake.now(io).nanoseconds), 2 * std.time.ns_per_s) catch std.math.maxInt(u64);
    var s_gone = false;
    while (true) {
        if (sleeper.tryPollGroupGone(io)) {
            s_gone = true;
            break;
        }
        if (@as(u64, @intCast(std.Io.Clock.awake.now(io).nanoseconds)) >= s_deadline) break;
        const d = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
        d.sleep(io) catch {};
    }
    try std.testing.expect(s_gone);
    try std.testing.expect(sleeper.reaped);
}
