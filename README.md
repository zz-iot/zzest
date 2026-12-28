# zzest

DDS performance and discovery testing framework for `zzdds`, implemented in Zig.

See [docs/zzest-v1-spec.md](docs/zzest-v1-spec.md) for the v1 specification and
[docs/debugging-and-profiling.md](docs/debugging-and-profiling.md) for running candidate
workers and brokers under Valgrind, ThreadSanitizer (`-Dsanitize-thread=true`),
Callgrind, or `mutrace`/`LD_PRELOAD` with `--capture-logs`.

## Repository Layout (Separate Build Roots)

- `idl/` — Shared versioned IDL schemas (`zzest_probe.idl`, `zzest_ipc.idl`, `zzest_control.idl`, `zzest_resources.idl`, `zzest_scenario.idl`, `zzest_report.idl`); no `zzdds` dependency.
- `common/` — Schema-independent pure-Zig helpers (clocks, RTPS GUIDs, `ZZST` wire framing, A11 log-linear statistics); no `zzdds` dependency.
- `platform/` — Portable OS IPC (Unix-domain sockets / Windows named pipes), child process-tree management, and cross-platform CPU/RSS sampling (Linux, Windows, macOS); no `zzdds` dependency.
- `control/` — Build root #1 (`zzest` controller and `zzest-node`), pinned to stable `zzdds`.
- `worker/` — Build root #2 (`zzest-worker`), built independently against the candidate `zzdds` under test.
- `scenarios/` — Sample scenario TOML definitions (e.g. `discovery-join.toml`).
- `scripts/` — End-to-end verification scripts (`verify_m0.sh`, `verify_stats_a11.py`).
- `docs/` — Architecture and v1 specification documents.

## Quick Start

```bash
# Build and test control plane (stable zzdds)
(cd control && zig build test && zig build)

# Build and test candidate worker (independent build root)
(cd worker && zig build test && zig build)

# Run full verification (fmt, unit tests, A11 stats, A01 build isolation, A02 live discovery)
./scripts/verify_m0.sh
```

### Validate, Plan, Report, and Compare

```bash
# Validate a scenario and preview its resolved execution plan
./control/zig-out/bin/zzest validate scenarios/discovery-join.toml
./control/zig-out/bin/zzest plan scenarios/discovery-join.toml --set role.writers.count=16

# Render a saved run report (--text or --json) or compare baseline vs candidate bundles
./control/zig-out/bin/zzest report ./run-out --text
./control/zig-out/bin/zzest compare ./base ./cand --strict-compat
```

## Portable & Cross-Host Builds

When deploying binaries across heterogeneous hosts (for example, older x86_64 machines alongside newer workstations, or cross-compiling for Windows from Linux), pass `-Dcpu=baseline` with `-Doptimize=ReleaseSafe` so the compiler does not emit host-specific instructions:

```bash
# Portable Linux x86_64
(cd control && zig build -Doptimize=ReleaseSafe -Dtarget=x86_64-linux-gnu -Dcpu=baseline)
(cd worker  && zig build -Doptimize=ReleaseSafe -Dtarget=x86_64-linux-gnu -Dcpu=baseline)

# Cross-compile Windows x86_64
(cd control && zig build -Doptimize=ReleaseSafe -Dtarget=x86_64-windows-gnu -Dcpu=baseline)
(cd worker  && zig build -Doptimize=ReleaseSafe -Dtarget=x86_64-windows-gnu -Dcpu=baseline)
```

### Running Across Multiple Hosts

Start `zzest-node serve` on each participating host, then launch the scenario from the controller:

```bash
# On host-a:
./zzest-node serve --label host-a --worker ./zzest-worker

# On host-b:
./zzest-node serve --label host-b --worker ./zzest-worker

# On the controller host:
./zzest run scenarios/discovery-join.toml \
  --node population=host-a --node arrival=host-b \
  --artifact-dir ./run-out
```
