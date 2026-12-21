# zzest

DDS performance and discovery testing framework for `zzdds`, implemented in Zig.

See [docs/zzest-v1-spec.md](docs/zzest-v1-spec.md) for the v1 specification.

## Repository Layout (Separate Build Roots)

- `idl/` — Shared versioned IDL schemas (`zzest_probe.idl`, `zzest_ipc.idl`); no `zzdds` dependency.
- `common/` — Schema-independent pure-Zig helpers (clocks, RTPS GUIDs, `ZZST` wire framing, compiled M0 fixture); no `zzdds` dependency.
- `platform/` — Portable OS IPC (Unix-domain sockets / Windows named pipes) and child process management; no `zzdds` dependency.
- `control/` — Build root #1 (`zzest` controller and `zzest-node`), pinned to stable `zzdds` (`v0.4.1-zig.0.17.1`).
- `worker/` — Build root #2 (`zzest-worker`), built independently against the candidate `zzdds` under test.
- `scripts/` — End-to-end acceptance verification scripts (e.g. `verify_m0.sh` for A01/A02).
- `docs/` — Architecture and v1 specification documents.

## Quick Start (M0)

```bash
# Build control plane (stable zzdds)
(cd control && zig build test && zig build)

# Build candidate worker (independent build root)
(cd worker && zig build test && zig build)

# Run M0 acceptance verification (A01 byte identity + A02 live discovery & unmatch audit)
./scripts/verify_m0.sh
```
