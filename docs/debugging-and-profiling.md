# Debugging & Profiling Candidate Processes with `zzest`

`zzest-node` launches `zzest-worker` and managed `zzdds-broker` processes using the
executable paths passed via `--worker` and `--broker`, forwarding all CLI arguments
verbatim. Because the control plane (`zzest` and `zzest-node`) is separate from the
candidate processes, you can wrap or instrument workers and/or brokers with Valgrind,
ThreadSanitizer (TSan), Callgrind, or `mutrace`/`LD_PRELOAD` without modifying any
scenario file.

## Node Supervision Flags for Instrumentation

When running under heavy dynamic instrumentation (such as Valgrind), three optional
`zzest-node serve` flags prevent premature timeouts and bring diagnostic logs back
through the control plane into the controller's run bundle:

- `--capture-logs` — pipes each worker's and managed service's `stdout` and `stderr`
  through a bounded tail-preserving buffer (256 KiB per stream) and includes non-empty
  logs in the node's post-run artifact. The controller writes them into the run bundle
  as manifest-hashed `log_<node_hex8>_<stream>.log` files.
- `--exit-grace-ms <ms>` — overrides the graceful exit/shutdown wait (default: 5000 ms
  for workers, 1500 ms for managed brokers) so Valgrind, TSan, or Callgrind have time
  to flush their leak/race/profile summaries before being force-killed.
- `--broker-ready-timeout-ms <ms>` — overrides the managed `zzdds-broker` startup
  readiness timeout (default: 5000 ms) when wrapping `zzdds-broker` under instrumentation.

Also consider passing `--command-timeout-ms 60000` (or higher) to `zzest run` so
controller phase barriers allow extra time for instrumented startup and teardown.

---

## 1. Valgrind Memcheck (Wrapper Script)

Create an executable wrapper script (for example, `scripts/valgrind-worker.sh`):

```bash
#!/usr/bin/env bash
set -euo pipefail
exec valgrind \
  --tool=memcheck \
  --leak-check=full \
  --show-leak-kinds=definite,possible \
  --errors-for-leak-kinds=definite \
  /path/to/zzest/worker/zig-out/bin/zzest-worker "$@"
```

Make it executable (`chmod +x scripts/valgrind-worker.sh`) and pass it to `zzest-node`:

```bash
zzest-node serve \
  --label node_a \
  --worker ./scripts/valgrind-worker.sh \
  --worker-version valgrind-memcheck \
  --capture-logs \
  --exit-grace-ms 30000 \
  --broker-ready-timeout-ms 30000
```

Run the scenario against your `zzest-node` instances (for example, `node_a` running
under Valgrind and `node_b` running natively or also wrapped), then inspect the
captured logs in the run bundle:

```bash
zzest run scenarios/dataplane-throughput-data.toml \
  --node writers_node=node_a --node readers_node=node_b \
  --artifact-dir ./run-valgrind \
  --command-timeout-ms 60000

ls ./run-valgrind/log_*_stderr.log
```

The same wrapper pattern works for `--broker ./scripts/valgrind-broker.sh` when testing
a managed `zzdds-broker` (Valgrind writes its diagnostics to `stderr`, which does not
interfere with `zzdds-broker`'s `"zzdds-broker listening on ..."` readiness line).

---

## 2. Valgrind Callgrind / Cachegrind (Hot-Path Profiling)

Because `zzest-node` may spawn multiple workers per node, use `%p` in `--callgrind-out-file`
so each worker writes its own profile file:

```bash
#!/usr/bin/env bash
set -euo pipefail
mkdir -p /tmp/zzest-callgrind
exec valgrind \
  --tool=callgrind \
  --callgrind-out-file=/tmp/zzest-callgrind/callgrind.%p.out \
  /path/to/zzest/worker/zig-out/bin/zzest-worker "$@"
```

Run `zzest-node serve` with `--exit-grace-ms 30000` so Callgrind finishes flushing its
profile files cleanly on worker exit, then inspect with `callgrind_annotate` or
`kcachegrind`.

---

## 3. ThreadSanitizer (TSan)

`worker/build.zig` exposes `-Dsanitize-thread=true`, which forwards
`-Dsanitize-thread=true` to the candidate `zzdds` dependency and builds `zzest-worker`
with LLVM TSan instrumentation:

```bash
cd worker
zig build -Doptimize=ReleaseSafe -Dsanitize-thread=true -Dcandidate-label=zzdds-tsan
```

Similarly, build a TSan-instrumented `zzdds-broker` in `zzdds`:

```bash
cd ../zzdds
zig build -Doptimize=ReleaseSafe -Dsanitize-thread=true
```

Then point `zzest-node serve` at the TSan binaries with `--capture-logs`:

```bash
zzest-node serve \
  --label node_a \
  --worker ./worker/zig-out/bin/zzest-worker \
  --broker ../zzdds/zig-out/bin/zzdds-broker \
  --worker-version zzdds-tsan \
  --capture-logs \
  --exit-grace-ms 20000
```

Any TSan data-race reports printed to `stderr` are collected automatically into
`<out-dir>/log_<node_hex8>_worker_<id>_stderr.log` and `log_<node_hex8>_svc_<name>_stderr.log`.

---

## 4. `mutrace` / `LD_PRELOAD` Wrappers

To profile mutex/condvar contention or inject a preload library into candidate processes
without affecting `zzest-node`, wrap the binary in a small script:

```bash
#!/usr/bin/env bash
set -euo pipefail
exec mutrace /path/to/zzest/worker/zig-out/bin/zzest-worker "$@"
```

Or with a custom `LD_PRELOAD` library:

```bash
#!/usr/bin/env bash
set -euo pipefail
export LD_PRELOAD=/path/to/libcustom_profiler.so
exec /path/to/zzest/worker/zig-out/bin/zzest-worker "$@"
```

Run `zzest-node serve` with `--capture-logs` so `mutrace`'s exit summary on `stderr`
is captured into the controller's run bundle.

---

## 5. Selective Per-Role Instrumentation

You do not need to slow down every process in a multi-role scenario. Because `zzest`
places roles onto nodes by `--node` label, you can run:

- One `zzest-node serve --label fast_node --worker .../zzest-worker` at full native speed
  for background load generators or peer roles, and
- A second `zzest-node serve --label suspect_node --worker ./scripts/valgrind-worker.sh --capture-logs --exit-grace-ms 30000`
  for the specific role you want to inspect.

Map the role you want to debug to `suspect_node` via `--node` (for example,
`zzest run scenarios/dataplane-throughput-data.toml --node writers_node=fast_node --node readers_node=suspect_node --artifact-dir ./run-debug`)
so only that process pays instrumentation overhead while still interacting with
full-speed peers over the network.
