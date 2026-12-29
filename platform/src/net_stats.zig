//! Cross-platform OS-level network traffic & UDP drop counter sampling (M12).
//!
//! Captures host-level UDP datagrams, UDP receive-buffer errors, and
//! non-loopback RX/TX byte counters without external dependencies:
//! - Linux: `/proc/net/snmp` (`Udp:`) and `/proc/net/dev` (non-loopback)
//! - macOS: `sysctlbyname("net.inet.udp.stats", ...)`
//! - Windows: `GetUdpStatisticsEx` loaded dynamically from `iphlpapi.dll`
//!
//! Missing or unsupported counters are explicitly `null`, never fabricated as 0.

const std = @import("std");
const builtin = @import("builtin");

pub const NetSnapshot = struct {
    udp_in_datagrams: ?u64 = null,
    udp_out_datagrams: ?u64 = null,
    udp_rcvbuf_errors: ?u64 = null,
    net_rx_bytes: ?u64 = null,
    net_tx_bytes: ?u64 = null,
};

pub const NetDelta = struct {
    udp_in_datagrams: ?u64 = null,
    udp_out_datagrams: ?u64 = null,
    udp_rcvbuf_errors: ?u64 = null,
    net_rx_bytes: ?u64 = null,
    net_tx_bytes: ?u64 = null,
};

fn subOpt(start: ?u64, end: ?u64) ?u64 {
    const s = start orelse return null;
    const e = end orelse return null;
    if (e < s) return null;
    return e - s;
}

/// Computes non-negative counter deltas between two snapshots.
/// Returns `null` for any counter that is unavailable or wrapped backwards.
pub fn delta(start: NetSnapshot, end: NetSnapshot) NetDelta {
    return .{
        .udp_in_datagrams = subOpt(start.udp_in_datagrams, end.udp_in_datagrams),
        .udp_out_datagrams = subOpt(start.udp_out_datagrams, end.udp_out_datagrams),
        .udp_rcvbuf_errors = subOpt(start.udp_rcvbuf_errors, end.udp_rcvbuf_errors),
        .net_rx_bytes = subOpt(start.net_rx_bytes, end.net_rx_bytes),
        .net_tx_bytes = subOpt(start.net_tx_bytes, end.net_tx_bytes),
    };
}

pub const UdpSnmpCounters = struct {
    in_datagrams: ?u64 = null,
    out_datagrams: ?u64 = null,
    rcvbuf_errors: ?u64 = null,
};

pub const DevByteCounters = struct {
    rx_bytes: ?u64 = null,
    tx_bytes: ?u64 = null,
};

/// Parses Linux `/proc/net/snmp` text and extracts `Udp:` `InDatagrams`,
/// `OutDatagrams`, and `RcvbufErrors` by header column name.
pub fn parseLinuxProcNetSnmp(text: []const u8) UdpSnmpCounters {
    var out: UdpSnmpCounters = .{};
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |raw_hdr| {
        const hdr = std.mem.trim(u8, raw_hdr, " \t\r");
        if (!std.mem.startsWith(u8, hdr, "Udp:")) continue;
        const raw_vals = lines.next() orelse break;
        const vals = std.mem.trim(u8, raw_vals, " \t\r");
        if (!std.mem.startsWith(u8, vals, "Udp:")) continue;

        var h_it = std.mem.tokenizeAny(u8, hdr["Udp:".len..], " \t");
        var v_it = std.mem.tokenizeAny(u8, vals["Udp:".len..], " \t");
        while (h_it.next()) |col| {
            const val_tok = v_it.next() orelse break;
            if (std.mem.eql(u8, col, "InDatagrams")) {
                out.in_datagrams = std.fmt.parseInt(u64, val_tok, 10) catch null;
            } else if (std.mem.eql(u8, col, "OutDatagrams")) {
                out.out_datagrams = std.fmt.parseInt(u64, val_tok, 10) catch null;
            } else if (std.mem.eql(u8, col, "RcvbufErrors")) {
                out.rcvbuf_errors = std.fmt.parseInt(u64, val_tok, 10) catch null;
            }
        }
        break;
    }
    return out;
}

/// Parses Linux `/proc/net/dev` text and sums RX/TX bytes across all
/// non-loopback interfaces (`iface != "lo"`).
pub fn parseLinuxProcNetDev(text: []const u8) DevByteCounters {
    var rx_sum: u64 = 0;
    var tx_sum: u64 = 0;
    var found_any = false;

    var lines = std.mem.splitScalar(u8, text, '\n');
    // Skip the two header lines.
    _ = lines.next();
    _ = lines.next();
    while (lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t\r");
        if (line.len == 0) continue;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const iface = std.mem.trim(u8, line[0..colon], " \t");
        if (iface.len == 0 or std.mem.eql(u8, iface, "lo")) continue;

        var toks = std.mem.tokenizeAny(u8, line[colon + 1 ..], " \t");
        const rx_tok = toks.next() orelse continue;
        const rx_b = std.fmt.parseInt(u64, rx_tok, 10) catch continue;
        // Columns 1..7 are rx_packets, rx_errs, rx_drop, rx_fifo, rx_frame, rx_compressed, rx_multicast.
        var skip_ok = true;
        for (0..7) |_| {
            if (toks.next() == null) {
                skip_ok = false;
                break;
            }
        }
        if (!skip_ok) continue;
        const tx_tok = toks.next() orelse continue;
        const tx_b = std.fmt.parseInt(u64, tx_tok, 10) catch continue;

        rx_sum +|= rx_b;
        tx_sum +|= tx_b;
        found_any = true;
    }
    if (!found_any) return .{};
    return .{ .rx_bytes = rx_sum, .tx_bytes = tx_sum };
}

const darwin = if (builtin.os.tag == .macos) struct {
    extern "c" fn sysctlbyname(
        name: [*:0]const u8,
        oldp: ?*anyopaque,
        oldlenp: *usize,
        newp: ?*anyopaque,
        newlen: usize,
    ) c_int;
} else struct {};

const win = if (builtin.os.tag == .windows) struct {
    const HMODULE = std.os.windows.HMODULE;
    const BOOL = std.os.windows.BOOL;
    const AF_INET: u32 = 2;
    const NO_ERROR: u32 = 0;

    const MIB_UDPSTATS = extern struct {
        dwInDatagrams: u32 = 0,
        dwNoPorts: u32 = 0,
        dwInErrors: u32 = 0,
        dwOutDatagrams: u32 = 0,
        dwNumAddrs: u32 = 0,
    };

    const GetUdpStatisticsExFn = *const fn (*MIB_UDPSTATS, u32) callconv(.winapi) u32;

    extern "kernel32" fn LoadLibraryA(lpLibFileName: [*:0]const u8) callconv(.winapi) ?HMODULE;
    extern "kernel32" fn GetProcAddress(hModule: HMODULE, lpProcName: [*:0]const u8) callconv(.winapi) ?*const anyopaque;
    extern "kernel32" fn FreeLibrary(hLibModule: HMODULE) callconv(.winapi) BOOL;
} else struct {};

/// Samples host-level OS network counters. Best-effort: never fails, leaving
/// unsupported counters as `null`.
pub fn sample(io: std.Io) NetSnapshot {
    if (comptime builtin.os.tag == .linux) {
        var snap: NetSnapshot = .{};
        var buf: [65536]u8 = undefined;
        if (readCompleteFile(io, "/proc/net/snmp", &buf)) |txt| {
            const u = parseLinuxProcNetSnmp(txt);
            snap.udp_in_datagrams = u.in_datagrams;
            snap.udp_out_datagrams = u.out_datagrams;
            snap.udp_rcvbuf_errors = u.rcvbuf_errors;
        }
        if (readCompleteFile(io, "/proc/net/dev", &buf)) |txt| {
            const d = parseLinuxProcNetDev(txt);
            snap.net_rx_bytes = d.rx_bytes;
            snap.net_tx_bytes = d.tx_bytes;
        }
        return snap;
    } else if (comptime builtin.os.tag == .macos) {
        var snap: NetSnapshot = .{};
        // Darwin <netinet/udp_var.h> struct udpstat: u32 counters where
        // [0] = udps_ipackets, [6] = udps_fullsock, [9] = udps_opackets.
        var words: [64]u32 = @splat(0);
        var len: usize = @sizeOf(@TypeOf(words));
        if (darwin.sysctlbyname("net.inet.udp.stats", @ptrCast(&words), &len, null, 0) == 0 and len >= 10 * @sizeOf(u32)) {
            snap.udp_in_datagrams = words[0];
            snap.udp_rcvbuf_errors = words[6];
            snap.udp_out_datagrams = words[9];
        }
        return snap;
    } else if (comptime builtin.os.tag == .windows) {
        var snap: NetSnapshot = .{};
        const mod = win.LoadLibraryA("iphlpapi.dll") orelse return snap;
        defer _ = win.FreeLibrary(mod);
        const proc = win.GetProcAddress(mod, "GetUdpStatisticsEx") orelse return snap;
        const fn_ptr: win.GetUdpStatisticsExFn = @ptrCast(@alignCast(proc));
        var stats: win.MIB_UDPSTATS = .{};
        if (fn_ptr(&stats, win.AF_INET) == win.NO_ERROR) {
            snap.udp_in_datagrams = stats.dwInDatagrams;
            snap.udp_out_datagrams = stats.dwOutDatagrams;
            // MIB_UDPSTATS.dwInErrors aggregates all UDP receive errors rather
            // than socket-buffer drops specifically, so leave udp_rcvbuf_errors null.
        }
        return snap;
    } else {
        return .{};
    }
}

/// Reads a complete procfs file into `buf`. Returns `null` if the file cannot
/// be opened/read or if its contents exceed `buf.len` (never returns truncated data).
fn readCompleteFile(io: std.Io, path: []const u8, buf: []u8) ?[]const u8 {
    const f = std.Io.Dir.openFileAbsolute(io, path, .{}) catch return null;
    defer f.close(io);
    var total: usize = 0;
    while (total < buf.len) {
        const n = f.readStreaming(io, &.{buf[total..]}) catch |err| switch (err) {
            error.EndOfStream => return buf[0..total],
            else => return null,
        };
        if (n == 0) return buf[0..total];
        total += n;
    }
    var extra: [1]u8 = undefined;
    const more = f.readStreaming(io, &.{&extra}) catch |err| switch (err) {
        error.EndOfStream => return buf[0..total],
        else => return null,
    };
    if (more > 0) return null;
    return buf[0..total];
}

test "M12: parseLinuxProcNetSnmp extracts UDP datagrams and rcvbuf errors" {
    const sample_snmp =
        \\Ip: Forwarding DefaultTTL InReceives
        \\Ip: 2 64 100
        \\Udp: InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors SndbufErrors InCsumErrors IgnoredMulti MemErrors
        \\Udp: 123456 7 2 654321 42 0 0 0 0
        \\UdpLite: InDatagrams NoPorts
        \\UdpLite: 0 0
    ;
    const u = parseLinuxProcNetSnmp(sample_snmp);
    try std.testing.expectEqual(@as(?u64, 123456), u.in_datagrams);
    try std.testing.expectEqual(@as(?u64, 654321), u.out_datagrams);
    try std.testing.expectEqual(@as(?u64, 42), u.rcvbuf_errors);

    // Missing Udp section returns all nulls.
    const empty = parseLinuxProcNetSnmp("Ip: Forwarding\nIp: 1\n");
    try std.testing.expect(empty.in_datagrams == null);
    try std.testing.expect(empty.out_datagrams == null);
    try std.testing.expect(empty.rcvbuf_errors == null);
}

test "M12: parseLinuxProcNetDev sums non-loopback RX/TX bytes and skips lo" {
    const sample_dev =
        \\Inter-|   Receive                                                |  Transmit
        \\ face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
        \\    lo: 9999999   1000    0    0    0     0          0         0  9999999   1000    0    0    0     0       0          0
        \\  eth0: 1000000    500    0    0    0     0          0         0  2000000    600    0    0    0     0       0          0
        \\ wlan0:  250000    100    0    0    0     0          0         0   500000    200    0    0    0     0       0          0
    ;
    const d = parseLinuxProcNetDev(sample_dev);
    try std.testing.expectEqual(@as(?u64, 1_250_000), d.rx_bytes);
    try std.testing.expectEqual(@as(?u64, 2_500_000), d.tx_bytes);

    // Loopback-only returns nulls.
    const lo_only =
        \\Inter-| Receive | Transmit
        \\ face | bytes | bytes
        \\    lo: 100 1 0 0 0 0 0 0 200 1 0 0 0 0 0 0
    ;
    const d_lo = parseLinuxProcNetDev(lo_only);
    try std.testing.expect(d_lo.rx_bytes == null);
    try std.testing.expect(d_lo.tx_bytes == null);
}

test "M12: NetSnapshot delta handles normal increments, counter resets, and nulls" {
    const s1 = NetSnapshot{
        .udp_in_datagrams = 100,
        .udp_out_datagrams = 200,
        .udp_rcvbuf_errors = 5,
        .net_rx_bytes = 1000,
        .net_tx_bytes = null,
    };
    const s2 = NetSnapshot{
        .udp_in_datagrams = 150,
        .udp_out_datagrams = 180, // wrapped/reset -> null
        .udp_rcvbuf_errors = 5,
        .net_rx_bytes = 3500,
        .net_tx_bytes = 500,
    };
    const d = delta(s1, s2);
    try std.testing.expectEqual(@as(?u64, 50), d.udp_in_datagrams);
    try std.testing.expect(d.udp_out_datagrams == null);
    try std.testing.expectEqual(@as(?u64, 0), d.udp_rcvbuf_errors);
    try std.testing.expectEqual(@as(?u64, 2500), d.net_rx_bytes);
    try std.testing.expect(d.net_tx_bytes == null);

    // Live OS sample smoke test (never crashes; Linux should report UDP datagrams).
    const live = sample(std.testing.io);
    if (builtin.os.tag == .linux) {
        try std.testing.expect(live.udp_in_datagrams != null);
        try std.testing.expect(live.udp_out_datagrams != null);
    }
}
