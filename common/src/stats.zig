//! Mergeable integer log-linear nanosecond histogram and online moments
//! (spec §9, A11).
//!
//! Pure Zig, zero external dependencies (`zzdds`/`zidl`-free).
//!
//! Histogram scheme `log_linear_ns_v1`:
//!   - 256 subdivisions per power-of-two range (`SUBDIVISIONS = 256`).
//!   - Values `0..511` ns use exact 1-ns bins `0..511` (`[b, b+1)`).
//!   - For `512 <= x <= maxInt(i64)`:
//!       `e = floor(log2(x))` (`9..62`),
//!       `width = 2^(e - 8)`,
//!       `j = floor(x / width) - 256` (`0..255`),
//!       `bin = 512 + (e - 9) * 256 + j`,
//!       covering `[(256 + j) * width, (257 + j) * width)`.
//!   - Negative signed 64-bit ns increment `invalid_count`.
//!   - Values `> maxInt(i64)` increment `overflow_count`.
//!   - Counter overflow on `u64` addition sets `counter_overflow = true`
//!     (invalidates the statistic rather than saturating silently).
//!   - Empty sets return `null` statistics, never zeros.
//!   - `p99.9` is suppressed by default below 10,000 valid observations
//!     (display rule only, not a confidence guarantee).

const std = @import("std");

pub const SCHEME_NAME: []const u8 = "log_linear_ns_v1";
pub const SCHEME_VERSION: u16 = 1;
pub const SUBDIVISIONS: u32 = 256;
pub const EXACT_MAX_NS: u64 = 511;
pub const MAX_VALID_NS: u64 = @intCast(std.math.maxInt(i64));
pub const NUM_BINS: usize = 512 + 54 * 256; // 14,336 finite bins covering [0, 2^63)
pub const P999_MIN_SAMPLES: u64 = 10_000;
pub const P999_SUPPRESSED_NOTE: []const u8 =
    "p99.9 suppressed below 10,000 valid observations (display rule, not a confidence guarantee)";

pub const BinBounds = struct {
    lower_ns: u64,
    upper_ns: u64,

    pub fn midpointNs(self: BinBounds) u64 {
        return self.lower_ns + (self.upper_ns - self.lower_ns) / 2;
    }
};

pub const QuantileResult = struct {
    bin_index: u32,
    rank: u64,
    valid_count: u64,
    lower_ns: u64,
    upper_ns: u64,
    midpoint_ns: u64,
};

pub const MergeError = error{
    IncompatibleHistogramDefinition,
};

/// Maps a valid nanosecond duration `x <= MAX_VALID_NS` to its exact bin index
/// in `0..NUM_BINS`.
pub fn binIndexFor(x: u64) usize {
    std.debug.assert(x <= MAX_VALID_NS);
    if (x <= EXACT_MAX_NS) return @intCast(x);
    const e: u6 = @intCast(63 - @clz(x)); // 9..62
    const shift: u6 = e - 8; // 1..54
    const j: u64 = (x >> shift) - 256; // 0..255
    return 512 + @as(usize, @intCast(e - 9)) * 256 + @as(usize, @intCast(j));
}

/// Returns the half-open nanosecond interval `[lower_ns, upper_ns)` covered by `bin`.
pub fn binBounds(bin: usize) BinBounds {
    std.debug.assert(bin < NUM_BINS);
    if (bin <= EXACT_MAX_NS) {
        const b: u64 = @intCast(bin);
        return .{ .lower_ns = b, .upper_ns = b + 1 };
    }
    const offset = bin - 512;
    const e_minus_9: u6 = @intCast(offset / 256);
    const j: u64 = @intCast(offset % 256);
    const shift: u6 = e_minus_9 + 1; // e - 8
    const width: u64 = @as(u64, 1) << shift;
    const lower = (256 + j) * width;
    const upper = (257 + j) * width;
    return .{ .lower_ns = lower, .upper_ns = upper };
}

/// Mergeable online moments using Welford's recurrence and Chan's parallel
/// variance merge formula.
pub const OnlineMoments = struct {
    count: u64 = 0,
    min_ns: u64 = 0,
    max_ns: u64 = 0,
    mean: f64 = 0.0,
    m2: f64 = 0.0,
    counter_overflow: bool = false,

    pub fn add(self: *OnlineMoments, x: u64) void {
        if (self.counter_overflow) return;
        const new_count = std.math.add(u64, self.count, 1) catch {
            self.counter_overflow = true;
            return;
        };
        const xf: f64 = @floatFromInt(x);
        if (self.count == 0) {
            self.count = 1;
            self.min_ns = x;
            self.max_ns = x;
            self.mean = xf;
            self.m2 = 0.0;
            return;
        }
        self.count = new_count;
        if (x < self.min_ns) self.min_ns = x;
        if (x > self.max_ns) self.max_ns = x;
        const delta = xf - self.mean;
        self.mean += delta / @as(f64, @floatFromInt(new_count));
        const delta2 = xf - self.mean;
        self.m2 += delta * delta2;
    }

    pub fn merge(self: *OnlineMoments, other: OnlineMoments) void {
        if (self.counter_overflow or other.counter_overflow) {
            self.counter_overflow = true;
            return;
        }
        if (other.count == 0) return;
        if (self.count == 0) {
            self.* = other;
            return;
        }
        const total = std.math.add(u64, self.count, other.count) catch {
            self.counter_overflow = true;
            return;
        };
        const na: f64 = @floatFromInt(self.count);
        const nb: f64 = @floatFromInt(other.count);
        const nf: f64 = @floatFromInt(total);
        const delta = other.mean - self.mean;
        self.mean = (na * self.mean + nb * other.mean) / nf;
        self.m2 = self.m2 + other.m2 + delta * delta * (na * nb / nf);
        if (other.min_ns < self.min_ns) self.min_ns = other.min_ns;
        if (other.max_ns > self.max_ns) self.max_ns = other.max_ns;
        self.count = total;
    }

    pub fn minNs(self: OnlineMoments) ?u64 {
        if (self.count == 0 or self.counter_overflow) return null;
        return self.min_ns;
    }

    pub fn maxNs(self: OnlineMoments) ?u64 {
        if (self.count == 0 or self.counter_overflow) return null;
        return self.max_ns;
    }

    pub fn meanNs(self: OnlineMoments) ?f64 {
        if (self.count == 0 or self.counter_overflow) return null;
        return self.mean;
    }

    pub fn populationVariance(self: OnlineMoments) ?f64 {
        if (self.count == 0 or self.counter_overflow) return null;
        return self.m2 / @as(f64, @floatFromInt(self.count));
    }
};

pub const DistributionSummary = struct {
    scheme: []const u8 = SCHEME_NAME,
    scheme_version: u16 = SCHEME_VERSION,
    subdivisions: u32 = SUBDIVISIONS,
    valid_count: u64 = 0,
    missing_count: u64 = 0,
    invalid_count: u64 = 0,
    overflow_count: u64 = 0,
    counter_overflow: bool = false,
    min_ns: ?u64 = null,
    max_ns: ?u64 = null,
    mean_ns: ?f64 = null,
    population_variance_ns2: ?f64 = null,
    p50: ?QuantileResult = null,
    p90: ?QuantileResult = null,
    p95: ?QuantileResult = null,
    p99: ?QuantileResult = null,
    p999: ?QuantileResult = null,
    p999_suppressed: bool = false,
};

/// Heap-backed log-linear nanosecond histogram + online moments.
pub const Histogram = struct {
    alloc: std.mem.Allocator,
    scheme: []const u8 = SCHEME_NAME,
    scheme_version: u16 = SCHEME_VERSION,
    subdivisions: u32 = SUBDIVISIONS,
    bins: []u64,
    valid_count: u64 = 0,
    missing_count: u64 = 0,
    invalid_count: u64 = 0,
    overflow_count: u64 = 0,
    counter_overflow: bool = false,
    moments: OnlineMoments = .{},

    pub fn init(alloc: std.mem.Allocator) !Histogram {
        const bins = try alloc.alloc(u64, NUM_BINS);
        @memset(bins, 0);
        return .{
            .alloc = alloc,
            .bins = bins,
        };
    }

    pub fn deinit(self: *Histogram) void {
        self.alloc.free(self.bins);
        self.* = undefined;
    }

    pub fn recordSigned(self: *Histogram, x: i64) void {
        if (x < 0) {
            self.invalid_count = std.math.add(u64, self.invalid_count, 1) catch {
                self.counter_overflow = true;
                return;
            };
            return;
        }
        self.recordUnsigned(@intCast(x));
    }

    pub fn recordUnsigned(self: *Histogram, x: u64) void {
        if (self.counter_overflow) return;
        if (x > MAX_VALID_NS) {
            self.overflow_count = std.math.add(u64, self.overflow_count, 1) catch {
                self.counter_overflow = true;
                return;
            };
            return;
        }
        const idx = binIndexFor(x);
        const new_bin = std.math.add(u64, self.bins[idx], 1) catch {
            self.counter_overflow = true;
            return;
        };
        const new_valid = std.math.add(u64, self.valid_count, 1) catch {
            self.counter_overflow = true;
            return;
        };
        self.bins[idx] = new_bin;
        self.valid_count = new_valid;
        self.moments.add(x);
        if (self.moments.counter_overflow) self.counter_overflow = true;
    }

    pub fn recordMissing(self: *Histogram, n: u64) void {
        if (self.counter_overflow or n == 0) return;
        self.missing_count = std.math.add(u64, self.missing_count, n) catch {
            self.counter_overflow = true;
            return;
        };
    }

    pub fn merge(self: *Histogram, other: *const Histogram) MergeError!void {
        if (!std.mem.eql(u8, self.scheme, other.scheme) or
            self.scheme_version != other.scheme_version or
            self.subdivisions != other.subdivisions or
            self.bins.len != other.bins.len)
        {
            return error.IncompatibleHistogramDefinition;
        }
        if (self.counter_overflow or other.counter_overflow) {
            self.counter_overflow = true;
            return;
        }
        const new_valid = std.math.add(u64, self.valid_count, other.valid_count) catch {
            self.counter_overflow = true;
            return;
        };
        const new_missing = std.math.add(u64, self.missing_count, other.missing_count) catch {
            self.counter_overflow = true;
            return;
        };
        const new_invalid = std.math.add(u64, self.invalid_count, other.invalid_count) catch {
            self.counter_overflow = true;
            return;
        };
        const new_overflow = std.math.add(u64, self.overflow_count, other.overflow_count) catch {
            self.counter_overflow = true;
            return;
        };
        for (self.bins, other.bins) |*dst, src| {
            if (src == 0) continue;
            dst.* = std.math.add(u64, dst.*, src) catch {
                self.counter_overflow = true;
                return;
            };
        }
        self.valid_count = new_valid;
        self.missing_count = new_missing;
        self.invalid_count = new_invalid;
        self.overflow_count = new_overflow;
        self.moments.merge(other.moments);
        if (self.moments.counter_overflow) self.counter_overflow = true;
    }

    pub const SparseBin = struct {
        bin: u16,
        count: u64,
    };

    /// Merges a sparse histogram snapshot (e.g., from a remote worker's
    /// `WorkloadStateResult`) into this histogram, preserving exact Chan
    /// parallel online moments.
    pub fn mergeSparse(
        self: *Histogram,
        valid_count: u64,
        invalid_count: u64,
        overflow_count: u64,
        moments: OnlineMoments,
        sparse_bins: []const SparseBin,
    ) void {
        if (self.counter_overflow) return;
        const new_valid = std.math.add(u64, self.valid_count, valid_count) catch {
            self.counter_overflow = true;
            return;
        };
        const new_invalid = std.math.add(u64, self.invalid_count, invalid_count) catch {
            self.counter_overflow = true;
            return;
        };
        const new_overflow = std.math.add(u64, self.overflow_count, overflow_count) catch {
            self.counter_overflow = true;
            return;
        };
        for (sparse_bins) |sb| {
            if (sb.count == 0 or sb.bin >= self.bins.len) continue;
            self.bins[sb.bin] = std.math.add(u64, self.bins[sb.bin], sb.count) catch {
                self.counter_overflow = true;
                return;
            };
        }
        self.valid_count = new_valid;
        self.invalid_count = new_invalid;
        self.overflow_count = new_overflow;
        self.moments.merge(moments);
        if (self.moments.counter_overflow) self.counter_overflow = true;
    }

    /// Nearest-rank quantile over valid observations (`p` in `(0.0, 1.0]`).
    /// Returns `null` for empty sets or counter-overflowed histograms.
    pub fn quantile(self: *const Histogram, p: f64) ?QuantileResult {
        if (self.valid_count == 0 or self.counter_overflow) return null;
        if (p <= 0.0 or p > 1.0 or std.math.isNan(p)) return null;

        const raw_rank = @ceil(p * @as(f64, @floatFromInt(self.valid_count)));
        const rank: u64 = @max(@as(u64, 1), @min(self.valid_count, @as(u64, @intFromFloat(raw_rank))));

        var cum: u64 = 0;
        for (self.bins, 0..) |c, i| {
            if (c == 0) continue;
            cum += c;
            if (cum >= rank) {
                const bounds = binBounds(i);
                return .{
                    .bin_index = @intCast(i),
                    .rank = rank,
                    .valid_count = self.valid_count,
                    .lower_ns = bounds.lower_ns,
                    .upper_ns = bounds.upper_ns,
                    .midpoint_ns = bounds.midpointNs(),
                };
            }
        }
        return null;
    }

    pub fn summarize(self: *const Histogram) DistributionSummary {
        if (self.counter_overflow) {
            return .{
                .scheme = self.scheme,
                .scheme_version = self.scheme_version,
                .subdivisions = self.subdivisions,
                .valid_count = self.valid_count,
                .missing_count = self.missing_count,
                .invalid_count = self.invalid_count,
                .overflow_count = self.overflow_count,
                .counter_overflow = true,
            };
        }
        const suppress_p999 = self.valid_count > 0 and self.valid_count < P999_MIN_SAMPLES;
        return .{
            .scheme = self.scheme,
            .scheme_version = self.scheme_version,
            .subdivisions = self.subdivisions,
            .valid_count = self.valid_count,
            .missing_count = self.missing_count,
            .invalid_count = self.invalid_count,
            .overflow_count = self.overflow_count,
            .counter_overflow = false,
            .min_ns = self.moments.minNs(),
            .max_ns = self.moments.maxNs(),
            .mean_ns = self.moments.meanNs(),
            .population_variance_ns2 = self.moments.populationVariance(),
            .p50 = self.quantile(0.50),
            .p90 = self.quantile(0.90),
            .p95 = self.quantile(0.95),
            .p99 = self.quantile(0.99),
            .p999 = if (suppress_p999) null else self.quantile(0.999),
            .p999_suppressed = suppress_p999,
        };
    }
};

test "A11 exact and log-linear bin boundaries" {
    // Exact bins 0..511
    for (0..512) |x| {
        const idx = binIndexFor(@intCast(x));
        try std.testing.expectEqual(x, idx);
        const b = binBounds(idx);
        try std.testing.expectEqual(@as(u64, @intCast(x)), b.lower_ns);
        try std.testing.expectEqual(@as(u64, @intCast(x + 1)), b.upper_ns);
    }

    // e = 9, width = 2: 512..513 -> bin 512 [512, 514); 1022..1023 -> bin 767 [1022, 1024)
    try std.testing.expectEqual(@as(usize, 512), binIndexFor(512));
    try std.testing.expectEqual(@as(usize, 512), binIndexFor(513));
    try std.testing.expectEqual(BinBounds{ .lower_ns = 512, .upper_ns = 514 }, binBounds(512));
    try std.testing.expectEqual(@as(usize, 767), binIndexFor(1022));
    try std.testing.expectEqual(@as(usize, 767), binIndexFor(1023));
    try std.testing.expectEqual(BinBounds{ .lower_ns = 1022, .upper_ns = 1024 }, binBounds(767));

    // e = 10, width = 4: 1024..1027 -> bin 768 [1024, 1028)
    try std.testing.expectEqual(@as(usize, 768), binIndexFor(1024));
    try std.testing.expectEqual(@as(usize, 768), binIndexFor(1027));
    try std.testing.expectEqual(BinBounds{ .lower_ns = 1024, .upper_ns = 1028 }, binBounds(768));

    // Max valid signed 64-bit ns -> last bin
    const max_idx = binIndexFor(MAX_VALID_NS);
    try std.testing.expectEqual(NUM_BINS - 1, max_idx);
    const max_bounds = binBounds(max_idx);
    try std.testing.expect(MAX_VALID_NS >= max_bounds.lower_ns);
    try std.testing.expect(MAX_VALID_NS < max_bounds.upper_ns);
}

test "A11 empty histogram returns null statistics, never zeros" {
    var h = try Histogram.init(std.testing.allocator);
    defer h.deinit();

    const s = h.summarize();
    try std.testing.expectEqual(@as(u64, 0), s.valid_count);
    try std.testing.expect(s.min_ns == null);
    try std.testing.expect(s.max_ns == null);
    try std.testing.expect(s.mean_ns == null);
    try std.testing.expect(s.population_variance_ns2 == null);
    try std.testing.expect(s.p50 == null);
    try std.testing.expect(s.p99 == null);
    try std.testing.expect(s.p999 == null);
    try std.testing.expect(!s.p999_suppressed);
}

test "A11 negative, overflow, counter overflow, merge, and p99.9 suppression" {
    const alloc = std.testing.allocator;
    var a = try Histogram.init(alloc);
    defer a.deinit();
    var b = try Histogram.init(alloc);
    defer b.deinit();
    var combined = try Histogram.init(alloc);
    defer combined.deinit();

    const vals_a = [_]u64{ 10, 20, 512, 1024, 50_000 };
    const vals_b = [_]u64{ 0, 511, 513, 1_000_000, 2_500_000 };
    for (vals_a) |v| {
        a.recordUnsigned(v);
        combined.recordUnsigned(v);
    }
    for (vals_b) |v| {
        b.recordUnsigned(v);
        combined.recordUnsigned(v);
    }
    a.recordSigned(-42);
    b.recordUnsigned(MAX_VALID_NS + 1);
    a.recordMissing(2);

    try a.merge(&b);
    try std.testing.expectEqual(@as(u64, 10), a.valid_count);
    try std.testing.expectEqual(@as(u64, 1), a.invalid_count);
    try std.testing.expectEqual(@as(u64, 1), a.overflow_count);
    try std.testing.expectEqual(@as(u64, 2), a.missing_count);

    const sa = a.summarize();
    const sc = combined.summarize();
    try std.testing.expectEqual(sc.min_ns, sa.min_ns);
    try std.testing.expectEqual(sc.max_ns, sa.max_ns);
    try std.testing.expectApproxEqRel(sc.mean_ns.?, sa.mean_ns.?, 1e-12);
    try std.testing.expectApproxEqRel(sc.population_variance_ns2.?, sa.population_variance_ns2.?, 1e-12);
    try std.testing.expectEqual(sc.p50.?.bin_index, sa.p50.?.bin_index);
    try std.testing.expectEqual(sc.p99.?.bin_index, sa.p99.?.bin_index);
    try std.testing.expect(sa.p999 == null);
    try std.testing.expect(sa.p999_suppressed);

    // Incompatible merge must fail.
    var bad = try Histogram.init(alloc);
    defer bad.deinit();
    bad.scheme_version = 99;
    try std.testing.expectError(error.IncompatibleHistogramDefinition, a.merge(&bad));

    // Counter overflow invalidates statistic instead of saturating.
    var ov = try Histogram.init(alloc);
    defer ov.deinit();
    ov.valid_count = std.math.maxInt(u64);
    ov.recordUnsigned(100);
    try std.testing.expect(ov.counter_overflow);
    const sov = ov.summarize();
    try std.testing.expect(sov.counter_overflow);
    try std.testing.expect(sov.mean_ns == null);
    try std.testing.expect(sov.p50 == null);

    // >= 10,000 samples enables p99.9.
    var big = try Histogram.init(alloc);
    defer big.deinit();
    for (0..P999_MIN_SAMPLES) |i| {
        big.recordUnsigned(@intCast(i));
    }
    const sbig = big.summarize();
    try std.testing.expect(!sbig.p999_suppressed);
    try std.testing.expect(sbig.p999 != null);
    try std.testing.expect(sbig.p999.?.lower_ns <= 9989 and 9989 < sbig.p999.?.upper_ns);
}
