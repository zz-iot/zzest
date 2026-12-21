//! Exact decimal duration parser normalized to integer nanoseconds (spec §4.2).
//!
//! Supported units: `ns`, `us`, `ms`, `s`, `min`.
//! Rejects sub-nanosecond fractions, negative/signed values, non-decimal
//! numbers, infinite keywords, and integer overflow above `maxInt(i64)` ns.

const std = @import("std");

pub const Error = error{
    InvalidDuration,
    SubNanosecond,
    DurationOverflow,
    NonPositiveDuration,
};

pub const MAX_DURATION_NS: u64 = @intCast(std.math.maxInt(i64));

const Unit = struct {
    suffix: []const u8,
    ns_per_unit: u128,
};

const units = [_]Unit{
    .{ .suffix = "min", .ns_per_unit = 60 * std.time.ns_per_s },
    .{ .suffix = "ns", .ns_per_unit = 1 },
    .{ .suffix = "us", .ns_per_unit = std.time.ns_per_us },
    .{ .suffix = "ms", .ns_per_unit = std.time.ns_per_ms },
    .{ .suffix = "s", .ns_per_unit = std.time.ns_per_s },
};

/// Parses an exact nonnegative decimal duration string into integer nanoseconds.
pub fn parseNs(text: []const u8) Error!u64 {
    if (text.len == 0) return error.InvalidDuration;

    var matched_unit: ?Unit = null;
    for (units) |u| {
        if (text.len > u.suffix.len and std.mem.endsWith(u8, text, u.suffix)) {
            matched_unit = u;
            break;
        }
    }
    const unit = matched_unit orelse return error.InvalidDuration;
    const num_str = text[0 .. text.len - unit.suffix.len];
    if (num_str.len == 0) return error.InvalidDuration;

    const dot_pos = std.mem.indexOfScalar(u8, num_str, '.');
    const whole_str = if (dot_pos) |idx| num_str[0..idx] else num_str;
    const frac_str: ?[]const u8 = if (dot_pos) |idx| num_str[idx + 1 ..] else null;

    if (whole_str.len == 0) return error.InvalidDuration;
    for (whole_str) |c| {
        if (!std.ascii.isDigit(c)) return error.InvalidDuration;
    }

    var whole: u128 = 0;
    for (whole_str) |c| {
        whole = std.math.mul(u128, whole, 10) catch return error.DurationOverflow;
        whole = std.math.add(u128, whole, c - '0') catch return error.DurationOverflow;
        if (whole > MAX_DURATION_NS) return error.DurationOverflow;
    }

    var total_ns: u128 = std.math.mul(u128, whole, unit.ns_per_unit) catch return error.DurationOverflow;
    if (total_ns > MAX_DURATION_NS) return error.DurationOverflow;

    if (frac_str) |frac| {
        if (frac.len == 0) return error.InvalidDuration;
        for (frac) |c| {
            if (!std.ascii.isDigit(c)) return error.InvalidDuration;
        }

        // Trim trailing zeros so exact representations like "1.500ms" or "1.0ns"
        // are evaluated by their actual mathematical precision, while any
        // non-zero sub-nanosecond digit is rejected.
        var sig_len = frac.len;
        while (sig_len > 0 and frac[sig_len - 1] == '0') : (sig_len -= 1) {}
        const sig = frac[0..sig_len];

        if (sig.len > 0) {
            if (sig.len > 12) return error.SubNanosecond;
            var frac_val: u128 = 0;
            var scale: u128 = 1;
            for (sig) |c| {
                frac_val = frac_val * 10 + (c - '0');
                scale *= 10;
            }
            const numer = std.math.mul(u128, frac_val, unit.ns_per_unit) catch return error.DurationOverflow;
            if (numer % scale != 0) return error.SubNanosecond;
            const frac_ns = numer / scale;
            total_ns = std.math.add(u128, total_ns, frac_ns) catch return error.DurationOverflow;
            if (total_ns > MAX_DURATION_NS) return error.DurationOverflow;
        }
    }

    return @intCast(total_ns);
}

/// Parses an exact strictly positive (> 0 ns) decimal duration string.
pub fn parsePositiveNs(text: []const u8) Error!u64 {
    const ns = try parseNs(text);
    if (ns == 0) return error.NonPositiveDuration;
    return ns;
}
