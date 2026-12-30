# zzest

DDS performance and discovery testing framework for `zzdds`, implemented in Zig.

See the [implementation status](docs/implementation-status.md) for supported scenarios,
the [v1 design](docs/zzest-v1-spec.md) for the proposed contracts and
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

Use Zig 0.17.1. Run these commands from the repository root. Both build
roots default to a released zzdds. Override only the worker dependency
when testing a candidate. The M0 verification script is a separate baseline
check and requires Python 3 and Bash.

```bash
# Build and test control plane (stable zzdds)
(cd control && zig build test && zig build)

# Build and test candidate worker (independent build root)
(cd worker && zig build test && zig build)

# Run baseline verification (fmt, unit tests, A11 stats, A01 build isolation, A02 live discovery)
./scripts/verify_m0.sh
```

### Validate, Plan, Report, and Compare

```bash
# Validate a scenario and preview its resolved execution plan
./control/zig-out/bin/zzest validate scenarios/discovery-join.toml
./control/zig-out/bin/zzest plan scenarios/discovery-join.toml --set role.writers.count=2 --set run.repetitions=1

# Start these in two separate terminals on the same host
./control/zig-out/bin/zzest-node serve --label population --worker "$PWD/worker/zig-out/bin/zzest-worker"
./control/zig-out/bin/zzest-node serve --label arrival --worker "$PWD/worker/zig-out/bin/zzest-worker"

# In a third terminal, confirm both labels are available and run the same plan
./control/zig-out/bin/zzest nodes --wait-ms 2500
./control/zig-out/bin/zzest run scenarios/discovery-join.toml \
  --node population=population --node arrival=arrival \
  --set role.writers.count=2 --set run.repetitions=1 --artifact-dir ./run-out
./control/zig-out/bin/zzest report ./run-out --text
```

Stop both daemons with Ctrl-C when finished. Use a fresh artifact directory
for each run. For multiple repetitions, pass a single bundle such as
`./run-out/rep_1` to `report`. To compare two saved bundles, use
`./control/zig-out/bin/zzest compare ./base/rep_1 ./cand/rep_1 --strict-compat`.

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

Stage the matching binaries on each host and the `scenarios/` directory on
the controller. Each host needs DDS connectivity on the management domain.
The values after `=` in `--node` are advertised labels, not DNS names.
This example uses the five repetitions from the scenario.

```bash
# On host-a:
./zzest-node serve --label host-a --worker ./zzest-worker

# On host-b:
./zzest-node serve --label host-b --worker ./zzest-worker

# On the controller host:
./zzest run scenarios/discovery-join.toml \
  --node population=host-a --node arrival=host-b \
  --artifact-dir ./lan-out
./zzest report ./lan-out/rep_1 --text
```
