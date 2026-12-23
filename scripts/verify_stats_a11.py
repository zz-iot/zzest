#!/usr/bin/env python3
"""Independent Python A11 reference verification for zzest log-linear nanosecond
histograms and Chan/Welford online moments (spec §9, A11).

Cross-checks the exact mathematical specification against the golden values
asserted in control/test/m4_report_test.zig and common/src/stats.zig.
"""

import math
import sys

EXACT_MAX_NS = 511
MAX_VALID_NS = (1 << 63) - 1
NUM_BINS = 512 + 54 * 256


def bin_index_for(x: int) -> int:
    assert 0 <= x <= MAX_VALID_NS
    if x <= EXACT_MAX_NS:
        return x
    e = x.bit_length() - 1  # floor(log2(x)) in 9..62
    shift = e - 8
    j = (x >> shift) - 256
    return 512 + (e - 9) * 256 + j


def bin_bounds(b: int) -> tuple[int, int]:
    assert 0 <= b < NUM_BINS
    if b <= EXACT_MAX_NS:
        return (b, b + 1)
    offset = b - 512
    e_minus_9, j = divmod(offset, 256)
    width = 1 << (e_minus_9 + 1)
    return ((256 + j) * width, (257 + j) * width)


def exact_moments(values: list[int]) -> tuple[float, float]:
    n = len(values)
    mean = sum(values) / n
    var = sum((x - mean) ** 2 for x in values) / n
    return mean, var


def nearest_rank_quantile(bins: list[int], total: int, p: float) -> tuple[int, int, int]:
    rank = max(1, min(total, math.ceil(p * total)))
    cum = 0
    for idx, c in enumerate(bins):
        if c == 0:
            continue
        cum += c
        if cum >= rank:
            lo, hi = bin_bounds(idx)
            return idx, lo, hi
    raise AssertionError("unreachable")


def main() -> int:
    # 1. Verify boundary continuity across every power-of-two transition.
    for x in [0, 1, 511, 512, 513, 1022, 1023, 1024, 1027, 1028, MAX_VALID_NS]:
        idx = bin_index_for(x)
        lo, hi = bin_bounds(idx)
        assert lo <= x < hi, f"x={x} not in [{lo}, {hi}) for bin {idx}"
    assert bin_index_for(MAX_VALID_NS) == NUM_BINS - 1

    # 2. Verify shared A11 golden fixture dataset with control/test/m4_report_test.zig.
    part1 = [0, 1, 511, 512, 513, 1023, 1024, 1025, 10_000, 250_000]
    part2 = [500_000, 1_000_000, 2_500_000, 10_000_000, 100_000_000, 1_000_000_000]
    combined = part1 + part2

    bins = [0] * NUM_BINS
    for v in combined:
        bins[bin_index_for(v)] += 1

    mean, var = exact_moments(combined)
    assert math.isclose(mean, 69641538.0625, rel_tol=1e-12), f"mean={mean}"
    assert math.isclose(var, 5.828177883903513e+16, rel_tol=1e-9), f"var={var}"

    p50_idx, p50_lo, p50_hi = nearest_rank_quantile(bins, len(combined), 0.50)
    assert (p50_idx, p50_lo, p50_hi) == (768, 1024, 1028), f"p50={(p50_idx, p50_lo, p50_hi)}"

    p95_idx, p95_lo, p95_hi = nearest_rank_quantile(bins, len(combined), 0.95)
    assert p95_lo <= 1_000_000_000 < p95_hi, f"p95={(p95_idx, p95_lo, p95_hi)}"

    print("PASS (A11): Python reference histogram & moments match Zig golden fixtures.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
