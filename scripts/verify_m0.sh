#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ZIG="${ZIG:-zig}"
TMP_ROOT="$(mktemp -d /tmp/zzest-m0-verify.XXXXXX)"
trap 'rm -rf "$TMP_ROOT"' EXIT

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

echo "=== zzest M0 Verification (A01 + A02) ==="
echo "repo: $ROOT_DIR"
echo "zig:  $ZIG ($("$ZIG" version))"

echo ""
echo "--- 1. Formatting check ---"
"$ZIG" fmt --check \
    "$ROOT_DIR/idl/build.zig.zon" \
    "$ROOT_DIR/common/build.zig" "$ROOT_DIR/common/build.zig.zon" "$ROOT_DIR/common/src/" \
    "$ROOT_DIR/platform/build.zig" "$ROOT_DIR/platform/build.zig.zon" "$ROOT_DIR/platform/src/" \
    "$ROOT_DIR/control/build.zig" "$ROOT_DIR/control/build.zig.zon" "$ROOT_DIR/control/src/" "$ROOT_DIR/control/test/" \
    "$ROOT_DIR/worker/build.zig" "$ROOT_DIR/worker/build.zig.zon" "$ROOT_DIR/worker/src/"

echo ""
echo "--- 2. Package unit & golden wire tests ---"
(cd "$ROOT_DIR/common" && "$ZIG" build test)
(cd "$ROOT_DIR/platform" && "$ZIG" build test)
(cd "$ROOT_DIR/worker" && "$ZIG" build test && "$ZIG" build)
(cd "$ROOT_DIR/control" && "$ZIG" build test)
python3 "$ROOT_DIR/scripts/verify_stats_a11.py"

echo ""
echo "--- 3. Build baseline control plane and candidate worker ---"
(cd "$ROOT_DIR/control" && "$ZIG" build)
(cd "$ROOT_DIR/worker" && "$ZIG" build)

CTRL_BIN="$ROOT_DIR/control/zig-out/bin/zzest"
NODE_BIN="$ROOT_DIR/control/zig-out/bin/zzest-node"
WORKER_BIN="$ROOT_DIR/worker/zig-out/bin/zzest-worker"

CTRL_SHA_BEFORE="$(sha256_file "$CTRL_BIN")"
NODE_SHA_BEFORE="$(sha256_file "$NODE_BIN")"
WORKER_SHA_BEFORE="$(sha256_file "$WORKER_BIN")"

echo "baseline zzest:        $CTRL_SHA_BEFORE"
echo "baseline zzest-node:   $NODE_SHA_BEFORE"
echo "baseline zzest-worker: $WORKER_SHA_BEFORE"

echo ""
echo "--- 4. A01: Static build-graph isolation + candidate zzdds mutation check ---"
if grep -En '\.\./worker|"worker"' "$ROOT_DIR/control/build.zig.zon" "$ROOT_DIR/control/build.zig" >/dev/null 2>&1; then
    echo "FAIL (A01): control build files must not reference worker/" >&2
    exit 1
fi
if grep -En 'zzdds|zidl' "$ROOT_DIR/common/build.zig.zon" "$ROOT_DIR/platform/build.zig.zon" "$ROOT_DIR/idl/build.zig.zon" >/dev/null 2>&1; then
    echo "FAIL (A01): shared common/platform/idl packages must not depend on zzdds or zidl" >&2
    exit 1
fi
ZZDDS_HASH="$(sed -n 's/.*\.hash = "\([^"]*zzdds[^"]*\)".*/\1/p' "$ROOT_DIR/worker/build.zig.zon" | head -n 1)"
if [[ -z "$ZZDDS_HASH" || ! -d "$ROOT_DIR/worker/zig-pkg/$ZZDDS_HASH" ]]; then
    echo "FAIL: could not locate pinned candidate zzdds ($ZZDDS_HASH) under worker/zig-pkg" >&2
    exit 1
fi
CANDIDATE_ZZDDS_SRC="$ROOT_DIR/worker/zig-pkg/$ZZDDS_HASH"

ZIDL_HASH="$(sed -n 's/.*\.hash = "\([^"]*zidl[^"]*\)".*/\1/p' "$CANDIDATE_ZZDDS_SRC/build.zig.zon" | head -n 1)"
if [[ -z "$ZIDL_HASH" || ! -d "$ROOT_DIR/worker/zig-pkg/$ZIDL_HASH" ]]; then
    echo "FAIL: could not locate candidate zidl ($ZIDL_HASH) under worker/zig-pkg" >&2
    exit 1
fi
ZIDL_PKG_SRC="$ROOT_DIR/worker/zig-pkg/$ZIDL_HASH"

MOD_ZZDDS="$TMP_ROOT/zzdds-candidate-mod"
cp -a "$CANDIDATE_ZZDDS_SRC" "$MOD_ZZDDS"
# Mutate an actually-executed constant in candidate zzdds (100 ms -> 101 ms default writer blocking timeout).
sed -i.bak 's/100 \* std\.time\.ns_per_ms/101 * std.time.ns_per_ms/' "$MOD_ZZDDS/src/resources/qos_profiles.zig"
rm -f "$MOD_ZZDDS/src/resources/qos_profiles.zig.bak"

# Copy only clean package manifests and sources (no .zig-cache or zig-out).
for pkg in common platform; do
    mkdir -p "$TMP_ROOT/$pkg"
    cp -a "$ROOT_DIR/$pkg/build.zig" "$ROOT_DIR/$pkg/build.zig.zon" "$ROOT_DIR/$pkg/src" "$TMP_ROOT/$pkg/"
done
mkdir -p "$TMP_ROOT/idl"
cp -a "$ROOT_DIR/idl/build.zig.zon" "$ROOT_DIR/idl/"*.idl "$TMP_ROOT/idl/"

MOD_WORKER="$TMP_ROOT/worker-mod"
mkdir -p "$MOD_WORKER/zig-pkg"
cp -a "$ROOT_DIR/worker/build.zig" "$ROOT_DIR/worker/src" "$MOD_WORKER/"
cp -a "$ZIDL_PKG_SRC" "$MOD_WORKER/zig-pkg/"

cat > "$MOD_WORKER/build.zig.zon" <<EOF
.{
    .name = .zzest_worker,
    .version = "0.1.0",
    .fingerprint = 0x84328d5c09311f5f,
    .minimum_zig_version = "0.17.1",
    .dependencies = .{
        .zzdds = .{ .path = "../zzdds-candidate-mod" },
        .zzest_common = .{ .path = "../common" },
        .zzest_platform = .{ .path = "../platform" },
        .zzest_idl = .{ .path = "../idl" },
    },
    .paths = .{ "build.zig", "build.zig.zon", "src" },
}
EOF

# Build with the SAME default -Dcandidate-label so the binary hash change comes
# strictly from the candidate zzdds source mutation itself.
(cd "$MOD_WORKER" && "$ZIG" build)

# Rebuild control plane output after candidate mutation (preserving .zig-cache
# so Zig re-hashes control's full input graph without hitting Zig 0.17.1
# self-hosted x86_64 parallel-codegen layout nondeterminism).
(cd "$ROOT_DIR/control" && rm -rf zig-out && "$ZIG" build)

CTRL_SHA_AFTER="$(sha256_file "$CTRL_BIN")"
NODE_SHA_AFTER="$(sha256_file "$NODE_BIN")"
WORKER_SHA_MOD="$(sha256_file "$MOD_WORKER/zig-out/bin/zzest-worker")"

echo "after-mod zzest:        $CTRL_SHA_AFTER"
echo "after-mod zzest-node:   $NODE_SHA_AFTER"
echo "modified  zzest-worker: $WORKER_SHA_MOD"

if [[ "$CTRL_SHA_BEFORE" != "$CTRL_SHA_AFTER" ]]; then
    echo "FAIL (A01): zzest controller binary changed when only candidate source changed!" >&2
    exit 1
fi
if [[ "$NODE_SHA_BEFORE" != "$NODE_SHA_AFTER" ]]; then
    echo "FAIL (A01): zzest-node binary changed when only candidate source changed!" >&2
    exit 1
fi
if [[ "$WORKER_SHA_BEFORE" == "$WORKER_SHA_MOD" ]]; then
    echo "FAIL (A01): modified candidate worker binary was unexpectedly identical to baseline!" >&2
    exit 1
fi
echo "PASS (A01): control binaries byte-identical after rebuild; candidate worker reflects zzdds source mutation."
"$CTRL_BIN" --version
"$NODE_BIN" --version

echo ""
echo "--- 5. A02: Live two-worker discovery, readiness, departure, GUID reconciliation & report ---"
ART_DIR="$TMP_ROOT/artifacts-baseline"
"$CTRL_BIN" m0-run --worker "$WORKER_BIN" --domain 77 --artifact-dir "$ART_DIR"
test -f "$ART_DIR/COMPLETE"
test -s "$ART_DIR/report.txt"
test -s "$ART_DIR/writer_report.cdr1"
test -s "$ART_DIR/reader_report.cdr1"

echo ""
echo "--- 6. Cross-build wire compatibility: unchanged stable control <-> modified candidate worker ---"
(cd "$MOD_WORKER" && "$ZIG" build -Dcandidate-label=zzdds-candidate-modified-a01)
ART_DIR_MOD="$TMP_ROOT/artifacts-mod"
"$CTRL_BIN" m0-run --worker "$MOD_WORKER/zig-out/bin/zzest-worker" --domain 78 --artifact-dir "$ART_DIR_MOD"
test -f "$ART_DIR_MOD/COMPLETE"
grep -q "zzdds-candidate-modified-a01" "$ART_DIR_MOD/report.txt"

echo ""
echo "=== ALL M0 CHECKS PASSED (A01 + A02) ==="
