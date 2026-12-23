//! Portable process CPU and RSS resource sampling (spec §9).
//!
//! Separately samples node-agent overhead (`sampleSelf`) and candidate worker
//! processes (`samplePid`). Missing or unsupported OS metrics are explicitly
//! represented as `null` (`unavailable`), never fabricated as zero.

const std = @import("std");
const builtin = @import("builtin");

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
    return .{ .timestamp_ns = now_ns };
}

/// Samples a child process by OS PID (Linux `/proc/<pid>/stat` and `/proc/<pid>/status`).
/// On platforms without procfs child sampling, returns explicit unavailable (`null`) metrics.
pub fn samplePid(io: std.Io, os_pid: i64, now_ns: u64) ProcessSample {
    if (os_pid <= 0) return .{ .timestamp_ns = now_ns };
    if (comptime builtin.os.tag == .linux) {
        var stat_buf: [64]u8 = undefined;
        var status_buf: [64]u8 = undefined;
        const stat_path = std.fmt.bufPrint(&stat_buf, "/proc/{d}/stat", .{os_pid}) catch return .{ .timestamp_ns = now_ns };
        const status_path = std.fmt.bufPrint(&status_buf, "/proc/{d}/status", .{os_pid}) catch return .{ .timestamp_ns = now_ns };
        return sampleLinuxProc(io, stat_path, status_path, now_ns);
    }
    return .{ .timestamp_ns = now_ns };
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

test "sampleSelf returns valid metrics on Linux and unavailable elsewhere" {
    const io = std.testing.io;
    const s = sampleSelf(io, 1_000_000);
    if (builtin.os.tag == .linux) {
        try std.testing.expect(s.cpu_time_ns != null);
        try std.testing.expect(s.rss_bytes != null);
        try std.testing.expect(s.rss_bytes.? > 0);
        try std.testing.expectEqualStrings("linux_vmhwm_bytes", s.peak_rss_semantics);
    } else {
        try std.testing.expectEqual(@as(?u64, null), s.cpu_time_ns);
    }
}
