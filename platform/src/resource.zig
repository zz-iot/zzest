//! Portable process CPU and RSS resource sampling (spec §9).
//!
//! Separately samples node-agent overhead (`sampleSelf`) and candidate worker
//! processes (`samplePid`). Missing or unsupported OS metrics are explicitly
//! represented as `null` (`unavailable`), never fabricated as zero.

const std = @import("std");
const builtin = @import("builtin");
const process = @import("process.zig");

const is_windows = builtin.os.tag == .windows;
const is_macos = builtin.os.tag == .macos;

const win = if (is_windows) struct {
    const HANDLE = std.os.windows.HANDLE;
    const BOOL = std.os.windows.BOOL;
    const DWORD = std.os.windows.DWORD;
    const FILETIME = std.os.windows.FILETIME;
    const SIZE_T = usize;

    const PROCESS_QUERY_LIMITED_INFORMATION: DWORD = 0x1000;
    const PROCESS_VM_READ: DWORD = 0x0010;

    const PROCESS_MEMORY_COUNTERS = extern struct {
        cb: DWORD = @sizeOf(PROCESS_MEMORY_COUNTERS),
        PageFaultCount: DWORD = 0,
        PeakWorkingSetSize: SIZE_T = 0,
        WorkingSetSize: SIZE_T = 0,
        QuotaPeakPagedPoolUsage: SIZE_T = 0,
        QuotaPagedPoolUsage: SIZE_T = 0,
        QuotaPeakNonPagedPoolUsage: SIZE_T = 0,
        QuotaNonPagedPoolUsage: SIZE_T = 0,
        PagefileUsage: SIZE_T = 0,
        PeakPagefileUsage: SIZE_T = 0,
    };

    extern "kernel32" fn GetCurrentProcess() callconv(.winapi) HANDLE;
    extern "kernel32" fn OpenProcess(dwDesiredAccess: DWORD, bInheritHandle: BOOL, dwProcessId: DWORD) callconv(.winapi) ?HANDLE;
    extern "kernel32" fn CloseHandle(hObject: HANDLE) callconv(.winapi) BOOL;
    extern "kernel32" fn GetProcessTimes(
        hProcess: HANDLE,
        lpCreationTime: *FILETIME,
        lpExitTime: *FILETIME,
        lpKernelTime: *FILETIME,
        lpUserTime: *FILETIME,
    ) callconv(.winapi) BOOL;
    extern "kernel32" fn K32GetProcessMemoryInfo(
        Process: HANDLE,
        ppsmemCounters: *PROCESS_MEMORY_COUNTERS,
        cb: DWORD,
    ) callconv(.winapi) BOOL;
} else struct {};

const darwin = if (is_macos) struct {
    const PROC_PIDTASKINFO: c_int = 4;

    /// Exact ABI layout of `struct proc_taskinfo` from `<sys/proc_info.h>`.
    const ProcTaskInfo = extern struct {
        pti_virtual_size: u64 = 0,
        pti_resident_size: u64 = 0,
        pti_total_user: u64 = 0,
        pti_total_system: u64 = 0,
        pti_threads_user: u64 = 0,
        pti_threads_system: u64 = 0,
        pti_policy: i32 = 0,
        pti_faults: i32 = 0,
        pti_pageins: i32 = 0,
        pti_cow_faults: i32 = 0,
        pti_messages_sent: i32 = 0,
        pti_messages_received: i32 = 0,
        pti_syscalls_mach: i32 = 0,
        pti_syscalls_unix: i32 = 0,
        pti_csw: i32 = 0,
        pti_threadnum: i32 = 0,
        pti_numrunning: i32 = 0,
        pti_priority: i32 = 0,
    };

    comptime {
        std.debug.assert(@sizeOf(ProcTaskInfo) == 96);
    }

    const MachTimebaseInfo = extern struct {
        numer: u32 = 0,
        denom: u32 = 0,
    };

    extern "c" fn proc_pidinfo(
        pid: c_int,
        flavor: c_int,
        arg: u64,
        buffer: ?*anyopaque,
        buffersize: c_int,
    ) c_int;

    extern "c" fn mach_timebase_info(info: *MachTimebaseInfo) c_int;
} else struct {};

pub const ProcessSample = struct {
    timestamp_ns: u64,
    /// Cumulative process CPU time (user + kernel) in nanoseconds, or null if unavailable.
    cpu_time_ns: ?u64 = null,
    /// Current resident set size in bytes, or null if unavailable.
    rss_bytes: ?u64 = null,
    /// Peak resident set size in bytes, or null if unavailable.
    peak_rss_bytes: ?u64 = null,
    /// Platform semantics label for `peak_rss_bytes` (spec §9).
    peak_rss_semantics: []const u8 = "unavailable",
};

/// Computes CPU utilization percentage (100.0 = 1 logical CPU) across two
/// samples of the same process, returning null if unavailable or invalid.
pub fn cpuUtilizationPercent(prev: ProcessSample, cur: ProcessSample) ?f64 {
    const p_cpu = prev.cpu_time_ns orelse return null;
    const c_cpu = cur.cpu_time_ns orelse return null;
    if (cur.timestamp_ns <= prev.timestamp_ns) return null;
    if (c_cpu < p_cpu) return null;
    const dt: f64 = @floatFromInt(cur.timestamp_ns - prev.timestamp_ns);
    const dcpu: f64 = @floatFromInt(c_cpu - p_cpu);
    return (dcpu / dt) * 100.0;
}

/// Samples the current process (node-agent overhead).
pub fn sampleSelf(io: std.Io, now_ns: u64) ProcessSample {
    if (comptime builtin.os.tag == .linux) {
        return sampleLinuxProc(io, "/proc/self/stat", "/proc/self/status", now_ns);
    }
    if (comptime is_windows) {
        return sampleWindowsHandle(win.GetCurrentProcess(), now_ns);
    }
    if (comptime is_macos) {
        return sampleMacosPid(std.c.getpid(), now_ns);
    }
    return .{ .timestamp_ns = now_ns };
}

/// Samples a process by OS PID:
/// - Linux: `/proc/<pid>/stat` and `/proc/<pid>/status` (`linux_vmhwm_bytes`)
/// - Windows: `OpenProcess` + `GetProcessTimes` + `K32GetProcessMemoryInfo` (`windows_peak_working_set_bytes`)
/// - macOS: `proc_pidinfo(PROC_PIDTASKINFO)` (`macos_sampled_resident_bytes`)
/// On other platforms, returns explicit unavailable (`null`) metrics.
pub fn samplePid(io: std.Io, os_pid: i64, now_ns: u64) ProcessSample {
    if (os_pid <= 0) return .{ .timestamp_ns = now_ns };
    if (comptime builtin.os.tag == .linux) {
        var stat_buf: [64]u8 = undefined;
        var status_buf: [64]u8 = undefined;
        const stat_path = std.fmt.bufPrint(&stat_buf, "/proc/{d}/stat", .{os_pid}) catch return .{ .timestamp_ns = now_ns };
        const status_path = std.fmt.bufPrint(&status_buf, "/proc/{d}/status", .{os_pid}) catch return .{ .timestamp_ns = now_ns };
        return sampleLinuxProc(io, stat_path, status_path, now_ns);
    }
    if (comptime is_windows) {
        if (os_pid > std.math.maxInt(win.DWORD)) return .{ .timestamp_ns = now_ns };
        const pid: win.DWORD = @intCast(os_pid);
        const h = win.OpenProcess(win.PROCESS_QUERY_LIMITED_INFORMATION | win.PROCESS_VM_READ, .FALSE, pid) orelse
            win.OpenProcess(win.PROCESS_QUERY_LIMITED_INFORMATION, .FALSE, pid) orelse
            return .{ .timestamp_ns = now_ns };
        defer _ = win.CloseHandle(h);
        return sampleWindowsHandle(h, now_ns);
    }
    if (comptime is_macos) {
        if (os_pid > std.math.maxInt(c_int)) return .{ .timestamp_ns = now_ns };
        return sampleMacosPid(@intCast(os_pid), now_ns);
    }
    return .{ .timestamp_ns = now_ns };
}

/// Converts a pair of Win32 FILETIME 100-ns counts (kernel + user) into nanoseconds.
pub fn windowsFiletimePairToNs(kernel_100ns: u64, user_100ns: u64) ?u64 {
    const total_100ns = std.math.add(u64, kernel_100ns, user_100ns) catch return null;
    return std.math.mul(u64, total_100ns, 100) catch null;
}

fn sampleWindowsHandle(h: if (is_windows) win.HANDLE else void, now_ns: u64) ProcessSample {
    if (comptime !is_windows) unreachable;
    var out = ProcessSample{
        .timestamp_ns = now_ns,
    };

    var creation_time: win.FILETIME = .{ .dwLowDateTime = 0, .dwHighDateTime = 0 };
    var exit_time: win.FILETIME = .{ .dwLowDateTime = 0, .dwHighDateTime = 0 };
    var kernel_time: win.FILETIME = .{ .dwLowDateTime = 0, .dwHighDateTime = 0 };
    var user_time: win.FILETIME = .{ .dwLowDateTime = 0, .dwHighDateTime = 0 };
    if (win.GetProcessTimes(h, &creation_time, &exit_time, &kernel_time, &user_time) != .FALSE) {
        const k_100ns = (@as(u64, kernel_time.dwHighDateTime) << 32) | @as(u64, kernel_time.dwLowDateTime);
        const u_100ns = (@as(u64, user_time.dwHighDateTime) << 32) | @as(u64, user_time.dwLowDateTime);
        out.cpu_time_ns = windowsFiletimePairToNs(k_100ns, u_100ns);
    }

    var pmc = win.PROCESS_MEMORY_COUNTERS{};
    if (win.K32GetProcessMemoryInfo(h, &pmc, @sizeOf(win.PROCESS_MEMORY_COUNTERS)) != .FALSE) {
        out.rss_bytes = @intCast(pmc.WorkingSetSize);
        out.peak_rss_bytes = @intCast(pmc.PeakWorkingSetSize);
        out.peak_rss_semantics = "windows_peak_working_set_bytes";
    }
    return out;
}

/// Converts Mach absolute time ticks to nanoseconds using `mach_timebase_info`
/// (`numer / denom`: 1/1 on Intel Macs, 125/3 on Apple Silicon).
pub fn machTicksToNs(ticks: u64, numer: u32, denom: u32) ?u64 {
    if (denom == 0) return null;
    const scaled = (@as(u128, ticks) * @as(u128, numer)) / @as(u128, denom);
    if (scaled > std.math.maxInt(u64)) return null;
    return @intCast(scaled);
}

fn sampleMacosPid(pid: c_int, now_ns: u64) ProcessSample {
    if (comptime !is_macos) unreachable;
    var out = ProcessSample{
        .timestamp_ns = now_ns,
    };
    var info = darwin.ProcTaskInfo{};
    const rc = darwin.proc_pidinfo(
        pid,
        darwin.PROC_PIDTASKINFO,
        0,
        &info,
        @sizeOf(darwin.ProcTaskInfo),
    );
    if (rc != @sizeOf(darwin.ProcTaskInfo)) return out;

    // `proc_taskinfo.pti_total_user` and `pti_total_system` are in Mach absolute time
    // units (1 ns/tick on x86_64, 125/3 ns/tick on Apple Silicon); scale via mach_timebase_info.
    var tb = darwin.MachTimebaseInfo{};
    if (darwin.mach_timebase_info(&tb) == 0) {
        if (std.math.add(u64, info.pti_total_user, info.pti_total_system)) |ticks| {
            out.cpu_time_ns = machTicksToNs(ticks, tb.numer, tb.denom);
        } else |_| {}
    }
    out.rss_bytes = info.pti_resident_size;
    // `proc_taskinfo` reports current resident bytes, not an OS-tracked lifetime peak.
    // Label both self and child samples consistently as `macos_sampled_resident_bytes`
    // so phase-boundary maxima in reports are never mislabeled as `getrusage` `maxrss`.
    out.peak_rss_bytes = info.pti_resident_size;
    out.peak_rss_semantics = "macos_sampled_resident_bytes";
    return out;
}

fn sampleLinuxProc(io: std.Io, stat_path: []const u8, status_path: []const u8, now_ns: u64) ProcessSample {
    var out = ProcessSample{
        .timestamp_ns = now_ns,
        .peak_rss_semantics = "linux_vmhwm_bytes",
    };

    var buf: [4096]u8 = undefined;
    if (readSmallFile(io, stat_path, &buf)) |stat_bytes| {
        out.cpu_time_ns = parseLinuxProcStatCpuNs(stat_bytes);
    }
    if (readSmallFile(io, status_path, &buf)) |status_bytes| {
        const mem = parseLinuxProcStatusMemory(status_bytes);
        out.rss_bytes = mem.rss_bytes;
        out.peak_rss_bytes = mem.peak_rss_bytes;
    }
    if (out.peak_rss_bytes == null) {
        out.peak_rss_semantics = "unavailable";
    }
    return out;
}

fn readSmallFile(io: std.Io, path: []const u8, buf: []u8) ?[]const u8 {
    const file = std.Io.Dir.openFileAbsolute(io, path, .{}) catch return null;
    defer file.close(io);
    var total: usize = 0;
    while (total < buf.len) {
        const n = file.readStreaming(io, &.{buf[total..]}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return null,
        };
        if (n == 0) break;
        total += n;
    }
    return buf[0..total];
}

/// Parses Linux `/proc/<pid>/stat` fields 14 (utime) + 15 (stime) in clock ticks.
/// Handles arbitrary process comm names containing spaces or parentheses by
/// finding the LAST `')'` before splitting subsequent fields.
pub fn parseLinuxProcStatCpuNs(content: []const u8) ?u64 {
    const rparen = std.mem.lastIndexOfScalar(u8, content, ')') orelse return null;
    if (rparen + 2 >= content.len) return null;
    const rest = content[rparen + 2 ..];
    var it = std.mem.tokenizeScalar(u8, rest, ' ');
    // Field 3 (state) is index 0 after ") ".
    // utime is field 14 -> index 11; stime is field 15 -> index 12.
    var utime: ?u64 = null;
    var stime: ?u64 = null;
    var idx: usize = 0;
    while (it.next()) |tok| : (idx += 1) {
        if (idx == 11) {
            utime = std.fmt.parseInt(u64, tok, 10) catch return null;
        } else if (idx == 12) {
            stime = std.fmt.parseInt(u64, tok, 10) catch return null;
            break;
        }
    }
    const ticks = std.math.add(u64, utime orelse return null, stime orelse return null) catch return null;
    // Standard Linux USER_HZ = 100 ticks/sec -> 10_000_000 ns per tick.
    const ns_per_tick: u64 = std.time.ns_per_s / 100;
    return std.math.mul(u64, ticks, ns_per_tick) catch null;
}

pub const LinuxMemSample = struct {
    rss_bytes: ?u64 = null,
    peak_rss_bytes: ?u64 = null,
};

/// Parses `VmRSS:` and `VmHWM:` (in KiB) from Linux `/proc/<pid>/status`.
pub fn parseLinuxProcStatusMemory(content: []const u8) LinuxMemSample {
    var out = LinuxMemSample{};
    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "VmRSS:")) {
            out.rss_bytes = parseStatusKib(line["VmRSS:".len..]);
        } else if (std.mem.startsWith(u8, line, "VmHWM:")) {
            out.peak_rss_bytes = parseStatusKib(line["VmHWM:".len..]);
        }
    }
    return out;
}

fn parseStatusKib(raw: []const u8) ?u64 {
    var it = std.mem.tokenizeAny(u8, raw, " \t\r");
    const num_tok = it.next() orelse return null;
    const kib = std.fmt.parseInt(u64, num_tok, 10) catch return null;
    return std.math.mul(u64, kib, 1024) catch null;
}

test "parseLinuxProcStatCpuNs handles parentheses in comm and computes ticks" {
    const line = "1234 (zzest (worker)) S 1 1234 1234 0 -1 4194304 10 0 0 0 25 15 0 0 20 0 1 0 100 0 0";
    // utime=25 + stime=15 = 40 ticks -> 400_000_000 ns
    try std.testing.expectEqual(@as(?u64, 400_000_000), parseLinuxProcStatCpuNs(line));
    try std.testing.expectEqual(@as(?u64, null), parseLinuxProcStatCpuNs("corrupt"));
}

test "parseLinuxProcStatusMemory extracts VmRSS and VmHWM in bytes" {
    const status =
        \\Name:   zzest-worker
        \\VmHWM:    12345 kB
        \\VmRSS:     4096 kB
    ;
    const mem = parseLinuxProcStatusMemory(status);
    try std.testing.expectEqual(@as(?u64, 4096 * 1024), mem.rss_bytes);
    try std.testing.expectEqual(@as(?u64, 12345 * 1024), mem.peak_rss_bytes);
}

test "cpuUtilizationPercent computes utilization and returns null when unavailable" {
    const a = ProcessSample{ .timestamp_ns = 1_000_000_000, .cpu_time_ns = 100_000_000 };
    const b = ProcessSample{ .timestamp_ns = 2_000_000_000, .cpu_time_ns = 600_000_000 };
    const pct = cpuUtilizationPercent(a, b).?;
    try std.testing.expectApproxEqAbs(@as(f64, 50.0), pct, 0.001);

    const missing = ProcessSample{ .timestamp_ns = 2_000_000_000, .cpu_time_ns = null };
    try std.testing.expectEqual(@as(?f64, null), cpuUtilizationPercent(a, missing));
    try std.testing.expectEqual(@as(?f64, null), cpuUtilizationPercent(b, a));
}

test "windowsFiletimePairToNs handles conversions and overflow" {
    // 10_000_000 * 100ns = 1 second; kernel 250ms + user 750ms = 1_000_000_000 ns
    try std.testing.expectEqual(@as(?u64, 1_000_000_000), windowsFiletimePairToNs(2_500_000, 7_500_000));
    try std.testing.expectEqual(@as(?u64, null), windowsFiletimePairToNs(std.math.maxInt(u64), 1));
    try std.testing.expectEqual(@as(?u64, null), windowsFiletimePairToNs(std.math.maxInt(u64) / 10, 0));
}

test "machTicksToNs converts Intel (1/1) and Apple Silicon (125/3) timebases" {
    try std.testing.expectEqual(@as(?u64, 100_000_000), machTicksToNs(100_000_000, 1, 1));
    // 2_400_000 ticks @ 24 MHz (125/3 ns/tick) = 100 ms.
    try std.testing.expectEqual(@as(?u64, 100_000_000), machTicksToNs(2_400_000, 125, 3));
    try std.testing.expectEqual(@as(?u64, null), machTicksToNs(100, 125, 0));
    try std.testing.expectEqual(@as(?u64, null), machTicksToNs(std.math.maxInt(u64), 125, 3));
}

test "sampleSelf returns valid metrics on Linux, Windows, and macOS" {
    const io = std.testing.io;
    // Burn CPU in a joined helper thread on macOS until getrusage(SELF) reaches >= 100 ms:
    // XNU's PROC_PIDTASKINFO folds terminated thread CPU into pti_total_user immediately on
    // thread exit (avoiding main-thread quantum lag), and >= 100 ms guarantees a unit-scaling
    // bug (e.g. us or raw Mach ticks) fails the 50 ms cross-check below.
    if (comptime is_macos) {
        const Burner = struct {
            fn run() void {
                var acc: u64 = 0;
                while (true) {
                    for (0..250_000) |i| {
                        acc = acc +% @as(u64, i) *% 2654435761;
                    }
                    std.mem.doNotOptimizeAway(&acc);
                    var ru_now: std.c.rusage = std.mem.zeroes(std.c.rusage);
                    if (std.c.getrusage(std.c.rusage.SELF, &ru_now) == 0) {
                        const cpu_ns: u64 = @as(u64, @intCast(ru_now.utime.sec)) * std.time.ns_per_s +
                            @as(u64, @intCast(ru_now.utime.usec)) * std.time.ns_per_us +
                            @as(u64, @intCast(ru_now.stime.sec)) * std.time.ns_per_s +
                            @as(u64, @intCast(ru_now.stime.usec)) * std.time.ns_per_us;
                        if (cpu_ns >= 100 * std.time.ns_per_ms) break;
                    } else break;
                }
            }
        };
        const burner = try std.Thread.spawn(.{}, Burner.run, .{});
        burner.join();
    }
    const s = sampleSelf(io, 1_000_000);
    switch (builtin.os.tag) {
        .linux => {
            try std.testing.expect(s.cpu_time_ns != null);
            try std.testing.expect(s.rss_bytes != null and s.rss_bytes.? > 0);
            try std.testing.expect(s.peak_rss_bytes != null and s.peak_rss_bytes.? > 0);
            try std.testing.expectEqualStrings("linux_vmhwm_bytes", s.peak_rss_semantics);
        },
        .windows => {
            try std.testing.expect(s.cpu_time_ns != null);
            try std.testing.expect(s.rss_bytes != null and s.rss_bytes.? > 0);
            try std.testing.expect(s.peak_rss_bytes != null and s.peak_rss_bytes.? > 0);
            try std.testing.expectEqualStrings("windows_peak_working_set_bytes", s.peak_rss_semantics);
        },
        .macos => {
            try std.testing.expect(s.cpu_time_ns != null);
            try std.testing.expect(s.rss_bytes != null and s.rss_bytes.? > 0);
            try std.testing.expect(s.peak_rss_bytes != null and s.peak_rss_bytes.? > 0);
            try std.testing.expectEqualStrings("macos_sampled_resident_bytes", s.peak_rss_semantics);

            // Cross-check proc_pidinfo CPU nanoseconds against getrusage(SELF) to guard against unit-scaling bugs.
            var ru: std.c.rusage = std.mem.zeroes(std.c.rusage);
            try std.testing.expectEqual(@as(c_int, 0), std.c.getrusage(std.c.rusage.SELF, &ru));
            const rusage_ns: u64 = @as(u64, @intCast(ru.utime.sec)) * std.time.ns_per_s +
                @as(u64, @intCast(ru.utime.usec)) * std.time.ns_per_us +
                @as(u64, @intCast(ru.stime.sec)) * std.time.ns_per_s +
                @as(u64, @intCast(ru.stime.usec)) * std.time.ns_per_us;
            try std.testing.expect(s.cpu_time_ns.? <= rusage_ns * 4 + 50 * std.time.ns_per_ms);
            try std.testing.expect(s.cpu_time_ns.? * 4 + 50 * std.time.ns_per_ms >= rusage_ns);
        },
        else => {
            try std.testing.expectEqual(@as(?u64, null), s.cpu_time_ns);
        },
    }
}

test "samplePid samples a live ManagedChild on Linux, Windows, and macOS" {
    const io = std.testing.io;
    try std.testing.expectEqual(@as(?u64, null), samplePid(io, 0, 1_000).cpu_time_ns);
    try std.testing.expectEqual(@as(?u64, null), samplePid(io, -1, 1_000).cpu_time_ns);

    const argv: []const []const u8 = if (comptime is_windows)
        &.{ "ping.exe", "-n", "10", "127.0.0.1" }
    else
        &.{ "/bin/sh", "-c", "exec sleep 10" };

    var ch = try process.ManagedChild.spawnWithOptions(io, argv, .{ .stdout = .ignore, .stderr = .ignore });
    defer ch.kill(io);

    const pid = ch.osPid() orelse return error.MissingChildPid;
    try std.testing.expect(pid > 0);

    const s = samplePid(io, pid, 2_000_000);
    switch (builtin.os.tag) {
        .linux => {
            try std.testing.expect(s.cpu_time_ns != null);
            try std.testing.expect(s.rss_bytes != null and s.rss_bytes.? > 0);
            try std.testing.expect(s.peak_rss_bytes != null and s.peak_rss_bytes.? > 0);
            try std.testing.expectEqualStrings("linux_vmhwm_bytes", s.peak_rss_semantics);
        },
        .windows => {
            try std.testing.expect(s.cpu_time_ns != null);
            try std.testing.expect(s.rss_bytes != null and s.rss_bytes.? > 0);
            try std.testing.expect(s.peak_rss_bytes != null and s.peak_rss_bytes.? > 0);
            try std.testing.expectEqualStrings("windows_peak_working_set_bytes", s.peak_rss_semantics);
        },
        .macos => {
            try std.testing.expect(s.cpu_time_ns != null);
            try std.testing.expect(s.rss_bytes != null and s.rss_bytes.? > 0);
            try std.testing.expect(s.peak_rss_bytes != null and s.peak_rss_bytes.? > 0);
            try std.testing.expectEqualStrings("macos_sampled_resident_bytes", s.peak_rss_semantics);
        },
        else => {},
    }
}
