//! Portable monotonic and wall-clock helpers (spec §9).
//!
//! Monotonic values are strictly local to a process/host and are never
//! directly subtracted across hosts. Wall timestamps are metadata only.

const std = @import("std");

pub const SOURCE_NAME: []const u8 = "std.Io.Clock.awake";

pub const ClockInfo = struct {
    source: []const u8 = SOURCE_NAME,
    resolution_ns: u64 = 1,
};

pub fn monotonicNs(io: std.Io) u64 {
    const raw = std.Io.Clock.awake.now(io).nanoseconds;
    if (raw <= 0) return 0;
    return @intCast(raw);
}

pub fn wallUnixNs(io: std.Io) i64 {
    const raw = std.Io.Clock.real.now(io).nanoseconds;
    return std.math.lossyCast(i64, raw);
}

pub fn sleepNs(io: std.Io, ns: u64) void {
    const clamped: i96 = @intCast(@min(ns, @as(u64, std.math.maxInt(i64))));
    (std.Io.Clock.Duration{ .raw = .{ .nanoseconds = clamped }, .clock = .awake }).sleep(io) catch {};
}

/// Estimates local monotonic clock granularity using the minimum positive
/// consecutive delta across 16 samples. Returns `0` when all samples fall
/// within a single tick (unknown / coarser than the probe loop) rather than
/// fabricating a 1 ns claim (spec §9).
pub fn info(io: std.Io) ClockInfo {
    var min_delta: ?u64 = null;
    for (0..16) |_| {
        const a = monotonicNs(io);
        const b = monotonicNs(io);
        if (b > a) {
            const d = b - a;
            if (min_delta == null or d < min_delta.?) min_delta = d;
        }
    }
    return .{
        .source = SOURCE_NAME,
        .resolution_ns = min_delta orelse 0,
    };
}

/// Computes remaining milliseconds until `deadline_ns` (returns 0 if expired).
pub fn remainingMs(io: std.Io, deadline_ns: u64) i32 {
    const now = monotonicNs(io);
    if (now >= deadline_ns) return 0;
    const rem_ns = deadline_ns - now;
    const rem_ms = (rem_ns - 1) / std.time.ns_per_ms + 1;
    return @intCast(@min(rem_ms, @as(u64, std.math.maxInt(i32))));
}

test "clock monotonic is non-decreasing and remainingMs clamps" {
    const io = std.testing.io;
    const t0 = monotonicNs(io);
    sleepNs(io, 1 * std.time.ns_per_ms);
    const t1 = monotonicNs(io);
    try std.testing.expect(t1 >= t0);
    const ci = info(io);
    try std.testing.expectEqualStrings(SOURCE_NAME, ci.source);
    try std.testing.expectEqual(@as(i32, 0), remainingMs(io, t0));
}
