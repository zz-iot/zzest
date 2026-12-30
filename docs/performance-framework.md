# zzest performance testing framework — discussion draft

The consolidated [v1 implementation specification](zzest-v1-spec.md) is now the
primary review document. See the [implementation status](implementation-status.md) for runnable scenarios. This file preserves the exploratory design and Bench survey;
where proposals differ, the v1 specification takes precedence.

Status: initial proposal, 2026-09-30. Nothing here is an accepted implementation
decision yet unless explicitly recorded as agreed. Product name: **zzest**
(selected 2026-10-02).

## Purpose and boundaries

Build reproducible DDS performance scenarios around a native Zig worker, with
multi-process and eventually multi-host execution. Measure discovery, throughput,
latency distributions, resource use, and delivery correctness. Preserve the ability
to model realistic entity graphs and application behaviors.

Keep live performance runs separate from `zig build test`, examples, integration
tests, and stress tests. Deterministic tests for the framework itself belong in its
own unit suite. Required desktop platforms (clarified 2026-10-02): Linux, Windows,
and macOS for the three core processes and routine post-processing tools. Start
with real UDP and the native Zig API. Desktop portability is part of v1 acceptance,
not a deferred extension. Android/iOS are possible future targets; process launch,
background execution, deployment, and application sandbox constraints will need
separate platform designs. Other bindings, brokers, profilers, and interoperability
are extensions.

## OpenDDS Bench: what was inspected

Local checkout: `/home/tsimpson/code/OpenDDS`, remote
`git@sqt-github:OpenDDS/OpenDDS.git`, commit
`86b4e68bb651a972397b22b3b1ccc5dae483e504`. Source inspection only; Bench was not built
or benchmarked.

The useful foundation is its three-role architecture: test controller allocates a
scenario; node controllers launch processes and collect resources/artifacts;
workers build DDS entities, run actions, and report measurements. Preserve named
entities, configurable QoS, placement constraints, standalone workers, and offline
report processing.

Specific observations from this revision:

- `docs/internal/bench.rst` describes scenario/worker JSON derived from IDL,
  separate QoS masks, entity graphs, actions, node allocation, and reports.
- `performance-tests/bench/idl/Bench.idl` already permits arbitrary executables
  and commands, optional worker reports, and ignored exit errors. Future process
  types are an existing Bench capability to retain, not a new invention.
- `worker/main.cpp` has create/enable/start/stop/destroy timing and an optional
  bounded discovery wait. It calls `do_wait(config.stop_time, ...)` after starting
  actions, then separately waits for destruction.
- `worker/WriteAction.cpp` stops scheduling writes after `max_count`, but that
  completion does not release the main stop-time wait. Its final acknowledgement
  wait defaults to infinite. This is a concrete opportunity for event-driven
  completion and bounded drain.
- `worker/ReadAction.cpp` also provides a WaitSet-based read action; the prose
  documentation's three-action list does not describe every current action.
- `worker/WorkerDataReaderListener.cpp` measures latency with system timestamps;
  its round-trip metric divides elapsed time by the configured hop count. Its
  byte accounting uses an in-memory type-size expression plus payload length.
- `common/PropertyStatBlock.cpp` maintains whole-run moments but uses a bounded
  circular sample buffer for median/MAD. After wrapping, these are statistics of
  retained recent samples, not a whole-run latency distribution.
- `node_controller/ProcessStatsCollector.cpp` and `node_controller/main.cpp`
  collect process resources externally; collection includes periodic wakeups.

These observations motivate changes; they are not measured claims about Bench's
overhead or performance.

## Architecture

```text
scenario TOML -> validate/expand -> immutable execution plan
                                      |
                                test controller
                                      |
                           DDS control plane (stable zzdds)
                                      |
                              node agent (per host)
                              /       |        \
                         worker    worker    external process
                              \       /
                            DDS test traffic
```

Logical roles remain distinct even if the local CLI embeds the test controller
and starts an ephemeral node agent. A local run must exercise the same worker
protocol as a distributed run. No permanent daemon should be necessary to try it.

Suggested commands: `zzest validate`, `zzest plan`, `zzest run`,
`zzest report`, `zzest compare`. The three executables are `zzest` (test controller),
`zzest-node` (node controller), and `zzest-worker`; the worker also runs independently.
These names describe an interface, not implemented commands.

The node agent owns process groups, work directories, resource sampling, bounded
shutdown, and artifact collection. The test controller owns placement, global
phase membership, and completion decisions. Workers report facts; one authority
commits each phase transition. Avoid a distributed worker consensus algorithm.

Decision (2026-10-01): all three core processes are Zig. Use shared Zig libraries
for protocol types, statistics accumulation/merging, report decoding, and routine
post-processing. Python is an optional consumer for independent correctness
verification, deeper statistical analysis, and visualization; it is not required
to execute a scenario or produce its normal report. Export documented, versioned
data so independent Python calculations can verify Zig results, rather than merely
calling the same Zig implementation and reproducing its mistakes.

Decision (2026-10-01): the distributed control plane uses DDS implemented by a
pinned stable zzdds build. Testing stable zzdds while it orchestrates experiments
against latest zzdds is an explicit project objective. Control-plane failures are
useful findings and must retain diagnostic evidence; do not silently fall back to
another distributed transport. Stable is a reproducible version/build identity,
not an assumption that the control plane cannot fail.

Version boundary: test controller and node agents link stable zzdds; workers link
the candidate zzdds build. Direction agreed 2026-10-02: the node agent opens a local
control endpoint and configures cooperative workers to connect to it. It represents
workers on the DDS control plane. External/non-worker processes are not expected
to connect or acknowledge worker state changes; their lifecycle remains governed
by their declared process contract. Identify connections by run/process identity,
not connection order, and bound connection/setup waits.

Use a portable local-control transport interface, with proposed Unix-domain socket
backends on Linux/macOS and a named-pipe backend on Windows. Final backend selection
must be checked against supported OS versions and Zig APIs. Endpoint naming,
connection/readiness, message framing, bounded reads/writes, cancellation, peer
identity, and cleanup are interface contracts; scenario files must not depend on
Unix paths or file descriptors. Local sockets/pipes need no IP or NIC traffic.
Files remain an alternative, but require explicit atomic publication,
notification/polling, acknowledgement, and stale-run cleanup rules; they are not
automatically less intrusive. Use files for plans and bulk artifacts, with small
socket messages for coarse state changes and acknowledgements. Preload worker
state definitions before measurement wherever possible. No per-sample control
traffic. This boundary avoids loading two zzdds versions into one process.

Keep stable and candidate dependencies, generated bindings, build caches/artifacts,
and runtime library resolution unambiguous. Record both source revisions, compiler
versions, build options, and binary identities in each run. A candidate rebuild
must not silently rebuild or replace the stable control stack. Use separate DDS
domains and independently configurable interfaces/ports for the two planes;
domain separation alone does not isolate CPU or network interference.

Define versioned IDL control types with bounded payloads, run/process identities,
phase epochs, command IDs, and application acknowledgements. Select reliable QoS,
history/resource limits, and durability per topic. DDS reliable delivery is not
proof that a command was applied, and historical commands must never execute in a
new run. Status may benefit from late-join delivery; commands need explicit replay
rules. Plan chunking and bounded buffering for large configurations/reports so
artifact transfer cannot exhaust the command path. Exact topics/QoS remain open.

"Mostly silent" means minimal application-level coordination during measurement,
not zero DDS traffic: discovery, liveliness, and reliability may still emit packets
or wake threads. Record the stable stack's configuration and, where observable,
background activity. Keep bulk artifact transfer outside measured intervals.
A management interface and reserved CPU set may be selected independently of test
interfaces and worker CPUs. Language alone does not establish low interference.

Prearmed local deadlines, OS process supervision, and locally persisted artifacts
remain necessary when DDS control stalls. A control failure marks a run failed or
incomplete with origin unknown until diagnosed; it must not automatically become
a candidate performance regression. Remote authentication/deployment and the
control-plane DDS security policy remain to be specified for multi-host use.

## Configuration

Concrete schema proposal: [discovery-join worked example](zzest-discovery-experiment.md)
separates reusable DDS application definitions from placement, state transitions,
and measurements, and maps the reusable fields to OMG configuration concepts.

Standards review (2026-10-02): see
[DDS configuration standards research](zzest-dds-configuration-standards.md).
DDS-XML 1.0 and DDS-JSON 1.0 cover reusable DDS resource/application configuration;
DDS-XML 1.1 beta also models nodes/deployments. Recommendation: retain TOML for
experiments, align the reusable DDS model with these standards, and design a boundary
for explicit versioned XML/JSON adapters. Full adapter implementation/conformance is
not yet agreed v1 scope. Keep DDS application definitions distinct from worker process
launches, and deployment scenarios distinct from experiment state sequences.

Configuration implementation direction: extend existing zidl-generated TOML decoding
and zzdds's generic parser rather than introduce a parallel mechanism. Audit generic
presence tracking as well as collection support: omitted fields must remain distinct
from explicit values until profiles and overrides are resolved. DDS-specific
configuration semantics remain outside generic zidl; zzest orchestration concepts
remain in zzest.

Portability implementation rule: isolate local IPC, process-tree supervision,
resource collection, monotonic clocks, affinity, and filesystem operations behind
small platform interfaces. Define common semantics and explicit capability flags;
unsupported optional counters/settings must be reported as unavailable or rejected
when required, never silently approximated. Exercise launch, state transitions,
cancellation, crash cleanup, and report generation in CI on all three desktop OSes.
Do not assume POSIX signals, `/proc`, fork, or shell command syntax in shared code.

Recommend TOML for authored scenarios: comments, familiar project convention,
explicit scalar types, and no executable configuration. ZON remains an alternative
if complex nested entity graphs prove cumbersome in TOML. Decide from representative
scenarios, not the smallest ping-pong example alone.

Separate three concepts:

1. **Workload:** entity graph, QoS, actions, payloads, measurement policy.
2. **Placement:** process counts, host labels, colocation/separation, resource needs.
3. **Experiment:** parameters, repetitions, ordering, comparisons, acceptance limits.

A small scenario can contain all three. Reusable named profiles and explicit
parameter substitution avoid copying large entity graphs. Defer arbitrary
expressions, scripting, and complicated inheritance. Define one merge order:
built-in defaults -> named profile -> instance fields -> explicit CLI overrides.
Reject conflicting profiles rather than guessing. Omitted QoS means inherit;
explicit `false` or zero means apply it. No parallel `qos_mask` tree.

Validation must reject unknown keys, wrong types, duplicate names, unresolved
references, invalid units, incompatible actions, and impossible placements before
launch. Preserve source locations in diagnostics. Semantic defaults and their
resolved values must appear in the plan. Record every input, override, seed, binary
hash, and resolved plan for reproduction. Inherited environment/DDS configuration
must be controlled and recorded, not silently change a run.

Use named tables for entities and actions, explicit duration strings such as
`"10s"`, and exact integer byte/sample counts. A planner can offer small-workload
shorthand, but expands it into the same explicit graph used for larger scenarios.

Illustrative fragment, deliberately not a complete schema or runnable scenario:

```toml
schema_version = 1
name = "reliable-throughput"
seed = 42

[phases.measure]
duration = "10s"
stop = "duration"

[phases.drain]
completion = "all_expected_received"
timeout = "2s"

[actions.send]
kind = "publish"
writer = "publisher.writer"
payload_bytes = 1024
rate_per_second = 100000
pacing = "open_loop"
late_policy = "skip"

[measurement]
latency = "off" # Use RTT separately unless cross-host clocks are qualified.
resource_sample_period = "1s"
```

Implementation caveat: `src/config/toml.zig` supports a limited value tree, not
general TOML. Generated consumers can leave unknown keys unused. Reuse requires
strict schema validation and a parser coverage audit; arrays of tables, inline
tables, general arrays, and rich strings cannot be assumed available. Do not call
the existing parser a complete solution. Decide on report/wire encoding separately;
the no-JSON-config requirement does not imply a human-authored wire format.

## Lifecycle and the mostly silent control channel

Default scenario progression (a convenience template, not reserved state names):

`spawn -> configure -> create -> enable -> ready -> warmup -> measure -> drain -> destroy -> report`

Each phase has explicit participants, completion conditions, and a hard timeout.
Discovery/startup experiments can measure create/enable/ready rather than excluding
them. Deliberately late-joining processes must not accidentally join the initial
readiness barrier. Services can span multiple workload phases.

Readiness means the requested topology is usable, not merely that a process exists.
For ordinary reliable steady-state scenarios use expected peer matches plus
zzdds's reliable-reader-ready notification where applicable. Permit matching-only
readiness for experiments intentionally measuring the handshake. Record unexpected
matches and rematches. Counts alone do not identify expected peers; correlate
endpoint identities where APIs permit and isolate runs to avoid foreign matches.

Use a small fixed protocol vocabulary for preparing/entering/completing a state,
reporting workload completion, cancellation, failure, and artifact availability.
Scenario state names are data, not new protocol verbs. Exact message names and
fields need a protocol pass. Include run ID, state ID and occurrence epoch,
process ID, command ID, and
acknowledgement semantics. Replayed/duplicate commands must be idempotent; stale
epochs must never start or stop a new phase.

During steady measurement the worker control receiver blocks. No per-sample
messages, mandatory progress polling, or continuous statistics streaming. Collect
aggregate data in memory and export it after the measured phase. Resource sampling
is separately selectable because it also disturbs a host. Record control messages,
bytes, wakeups where observable, and their timing relative to measurement.

Offer two policies using the same protocol:

- **Coordinated:** completion/failure events can shorten phases, with bounded
  traffic at transitions. Default for development and count-limited experiments.
- **Quiet:** arm a fixed schedule before measurement, suppress ordinary management
  traffic during the interval, retain emergency cancellation and local deadlines.
  Record any exceptional traffic. Appropriate when minimizing disturbance matters.

Dynamic stop example:

1. All selected workers report ready; the controller arms and starts the phase.
2. Each producer stops after its configured successful sample count and reports
   a final manifest per stream: accepted sample count and sequence extent, including
   any holes. Failed attempts are recorded separately. Sequences are unique within
   a run/phase/stream; no ambiguous reuse after an uncertain write outcome.
3. Once the configured producer condition is satisfied, the controller tells
   readers which samples constitute completion. Readers remain active and drain.
4. Readers report complete once the expected unique samples have arrived, or
   report a bounded timeout and missing ranges. The phase advances immediately
   when its completion rule is satisfied.

The final manifest is especially useful for detecting lost trailing samples.
It is evidence about production, not a substitute for test-plane delivery.
DDS acknowledgement is not proof that an application's reader consumed a sample.
For best-effort traffic, loss is possible: finish early if complete, otherwise use
the configured drain bound and report loss. An optional inactivity heuristic is
not proof of completion. Filtered/durable/late-join scenarios need explicit expected
delivery rules; do not apply an all-samples rule blindly.

Support fixed duration and all-producers-complete first. Keep minimum duration,
maximum duration, and workload completion distinct. Later stability-triggered stops
must predeclare their rule, minimum observations, and maximum duration; adaptive
termination can bias comparisons.

For a shared future stop time, schedule a deadline with sufficient lead time and
an explicit clock mapping/error bound, collect acknowledgements, and record actual
stop timestamps. Local monotonic timestamps cannot be compared between hosts.
Barrier release is sufficient for many workloads, but does not promise simultaneous
execution. Deadline misses or partial command delivery invalidate synchronized
results; no distributed protocol can guarantee simultaneous stopping through an
arbitrary partition. Every worker also has a prearmed local maximum deadline, and
the agent has a process-group watchdog.

Control loss, worker crash, agent crash, and cancellation produce explicit failed
or incomplete outcomes with surviving artifacts. No automatic restart inside a
measurement. Reconnection may retrieve artifacts, but must not silently resume a
partially executed phase. Define bounded graceful stop -> terminate -> kill.

## Scenario-defined states and topology changes

Direction agreed 2026-10-02: scenario authors define state names, and participating
workers implement matching state definitions. Separate the fixed process lifecycle
(configure, execute scenario, finalize, exit/fail) from the scenario state sequence.
Names such as `baseline`, `add_readers`, `fanout`, and `recovery` have no hard-coded
meaning. Default templates provide conventional phases for simple scenarios.
Use "state" for the scenario construct; earlier references to workload "phases"
refer to these states or their measurement intervals.

Each state declares participating worker roles, entry operations, active actions,
completion criteria, timeout, measurement policy, and successor. A planner resolves
names to stable IDs and validates each worker's applicable definitions before
launch. Absence is valid only for explicit non-members; a participating worker
without a definition is a configuration error. Freeze barrier membership per state
occurrence. Later process launches/late joiners use explicitly planned membership,
not automatic enrollment. A repeated state name has a fresh occurrence epoch.

Design for named entities/actions with lifetimes spanning states. A state change
does not implicitly rebuild the whole graph. Future entry operations may create,
enable, disable actions, delete, or reconfigure selected objects, with dependency
ordering and capability checks. Immutable QoS changes require explicit recreation;
do not pretend every QoS policy is mutable. Preserve entity identity across states
when it survives; assign a new generation on recreation. An unchanged background
action can continue while other roles change topology. Record the resolved graph
and action configuration for every state and its transition.

Distinguish preparing a transition from applying it. Preparation validates and
stages the plan; observable entity creation/deletion or action changes occur only
at the declared transition boundary. For discovery experiments that boundary is
the measurement start. Do not wait until matching completes before timing the
transition. A steady-state experiment may instead exclude entry/settling from its
measurement window. Both policies must be explicit, with actual boundary timestamps.

Distributed transitions are not atomic. Record per-worker transition start/finish,
acknowledgements, and skew. The controller advances according to the declared
membership/completion rule; independent roles need not all pause their workloads.
Partial application/failure marks the occurrence failed or incomplete. V1 aborts
with diagnostics rather than attempting general rollback of DDS entity changes.

Every metric accumulator is keyed by run, state ID, occurrence epoch, and relevant
process/entity/stream identity. Histograms/moments must remain separately available
per state occurrence; reports may merge compatible occurrences explicitly. Resource
intervals crossing a boundary are marked mixed or split from sufficient observations,
not assigned entirely to one state. A late sample has both an originating workload
state/epoch and the receiving worker's observation state/epoch. Preserve both where
applicable, so transition traffic and latency are not silently reassigned. Keep
application stream sequence identity meaningful across surviving actions; an epoch
change must not conceal outstanding samples. Any tracing/storage limits apply per
declared budget, not an unbounded allocation for every event or possible graph edge.

Example intended progression: `initial_discovery -> baseline -> add_readers ->
expanded_fanout -> remove_readers -> recovery`. Publishers may continue across
`add_readers` and `remove_readers`; compare their latency/throughput and the new
readers' discovery times by state. This is future topology-transition capability,
not a promise that v1 implements the full example.

V1 should establish user-defined names, a finite linear sequence, occurrence IDs,
per-state metrics, explicit membership, and timeout/completion semantics. Its
supported entry operations can be limited to the discovery baseline and existing
action start/stop behavior. Reject unsupported mutations at validation time.
Defer arbitrary branching/loops, general graph reconciliation, live QoS mutation,
and dynamic process placement, while leaving room for them in the plan/protocol.

In the inspected OpenDDS Bench revision, the worker creates its builder process
and action manager once and invokes fixed `action_start`, `test_start`, `test_stop`,
and `action_stop` hooks. Actions can change behavior during that interval (notably
content-filter parameters), but the inspected schema/lifecycle does not expose a
general scenario-defined state sequence with entity/action graph transitions.
The proposed state model extends that structure; it does not assume Bench has no
runtime behavior changes at all.

## Native Zig worker

Build DDS entities using the native generated API and zidl-generated benchmark
types, rather than measuring binding overhead by accident. Support multiple
participants, publishers/subscribers, readers/writers, instances, and actions in
one process. Preserve entity creation/destruction timings and DDS status counts.

Start with publish, consume, and echo actions. Echo permits actual RTT measurement;
general forwarding chains, content-filter changes, and entity churn can follow.
Provide both listener and WaitSet receive modes as an explicit workload parameter;
their scheduling and contention differ. Choose one default after a small prototype.

A benchmark envelope identifies run, phase, stream, instance, and a 64-bit sequence
number. Optional timing/correlation fields support echo and one-way measurements.
Define payload size separately from serialized envelope size. Start with a variable
payload type; later add bounded/fixed-size and keyed variants so serialization/type
shape can itself be measured. Raw/loan APIs should be explicit alternate workloads,
not silently substituted for typed API measurements.

Preallocate instrumentation and payload buffers where feasible. Avoid logging,
report serialization, global metric locks, and instrumentation allocation on each
sample. Bound sequence tracking and histogram storage. If tracking overflows, mark
the affected integrity measurements incomplete; never turn an estimate into an
exact no-loss claim. Library/application allocations remain part of the workload.

Pacing must be specified: maximum-throughput, scheduled open-loop, or closed-loop
request/reply. Open-loop scheduling uses absolute monotonic deadlines. Report missed
deadlines and explicitly choose skip or bounded catch-up behavior. Record intended
rate, attempts, successful writes, timeouts, and actual rate. Blocking writes must
not silently lower offered load while making latency appear healthy. Report both
scheduled-to-receive and write-call-to-receive latency when clocks permit; distinguish
these from DDS write-call duration.

## Measurement contract

| Measurement | Required meaning |
|---|---|
| Throughput | Unique delivered samples or declared byte class divided by a defined measured interval; record counts and denominators |
| Byte rate | Distinguish application payload, serialized DDS data, and observed wire bytes; never infer wire bytes from `sizeof` |
| Write duration | Local monotonic time around the API call, with outcome counts |
| RTT | Local monotonic send-to-correlated-reply interval at the originating process; report full RTT |
| One-way latency | Timestamp locations and clock domain explicit; require cross-host synchronization/error evidence before calling it valid |
| Delivery | Attempted, accepted, unique received, duplicate, reordered, missing, and late, by stream and phase |
| Startup | Spawn, entity create/enable, first/complete expected matching, reliable readiness, and first sample separately |
| Resources | CPU time, utilization with documented denominator, RSS/peak RSS, faults/context switches where supported; sampling cadence included |

Record phase eligibility in samples and receipts so warmup or late traffic cannot
leak into another phase. Report in-window throughput separately from eventual
delivery after drain. Latency should include late completions for the declared
sample cohort, plus counts of missing/censored observations, to avoid showing only
fast successes. Define RTT in-flight limits and echo processing explicitly.

Use bounded mergeable histograms with specified range, precision, and overflow
counters for latency distributions (p50/p90/p99/p99.9 where sample counts support
them), alongside count/min/max/mean/variance. Do not average worker percentiles;
merge compatible distributions. Do not pool repetitions without also preserving
run-to-run variation. Optional traces must have a stated sampling policy and cost.
Histogram algorithm/dependency selection remains open.

One-way latency is unavailable or explicitly unqualified without sufficient clock
evidence. Detect clock steps and preserve signed anomalies; do not clamp negative
latency to zero. RTT needs no cross-host clock synchronization. Synchronization good
enough for phase scheduling may still be inadequate for microsecond latency.

Tag metrics by process, entity, stream, and scenario role. Preserve per-reader
tails and fairness: a global aggregate can hide a slow reader. Do not sum multicast
receiver goodput and call it network throughput. Record measurement overhead with
instrumentation-disabled/minimal/full comparison scenarios before setting regression
limits; no claim of zero interference.

## Results, reproducibility, and process extensibility

Every run produces a versioned artifact bundle: authored inputs, resolved plan,
placement, binary/source/compiler identities, build mode, seed, host/kernel/CPU/NIC
metadata, affinity, relevant clock information, phase/control timeline, process
outcomes, metric summaries/distributions, and logs. Preserve partial bundles on
failure. Formatting and graphing happen offline and must not rerun the workload.
Storage encoding is open; machine-generated JSON is an option, not a config mandate.

Separate execution success, delivery correctness, measurement validity, and
performance thresholds. A process exiting zero does not establish all four.
Comparison tools reject or clearly flag incompatible measurement definitions,
build instrumentation, placement, and relevant environment changes.

Experiments specify warmup, repetitions, and seeded ordering of parameter sweeps.
Preserve individual runs; compare run-level variation, not just sample-level
variation. Ordinary shared CI should smoke-test the harness and correctness.
Performance gates need controlled hosts and an agreed variance policy.

Model each launched process using command + argument vector, environment, working
directory, artifacts, readiness mechanism, dependencies, expected exit behavior,
and shutdown policy. Cooperative workers implement the lifecycle protocol. External
processes can use agent-side readiness adapters and exit/artifact contracts. Avoid
a general plugin ABI initially.

A broker is a service dependency with readiness and a longer lifetime than a
worker. Valgrind is usually a wrapper around a worker, with its own diagnostics and
exit interpretation; it is not necessarily another peer process. Profiler/debugger
runs have separate result identities and must not be compared with ordinary
performance baselines. Support process-tree accounting/termination where wrappers
spawn descendants.

## Delivery slices and acceptance examples

First scenario selected with the user (2026-10-01): **discovery scaling**.
It exercises shared RTPS startup mechanics and can expose improvements that benefit
many later workloads. It is not a substitute for subsequent steady-state tests.

Vary participants/processes separately from endpoints/participant: these stress
different discovery costs. Begin with participant fan-out and endpoint fan-out,
then add one participant joining an established population. Record the expected
match graph and distinguish participant discovery, endpoint matching, reliable
readiness, and optional first successful data exchange. Public API observability
must be audited: participant discovery may require a dedicated instrumentation
hook, which must be identified as instrumentation rather than inferred from
endpoint matching. First-data probes should follow discovery measurement or run
as a separately labelled variant so they do not change a discovery-only workload.

Use local monotonic entity-enable-to-event timestamps; preserve first, intermediate,
and final expected-match times, missing matches, and timeouts. Pair-level and
per-entity completion distributions answer different questions and must be labelled.
Match identities matter, not just counts. Readiness is the measured outcome here,
not a barrier that happens before the timer starts. Record enable spread for a
coordinated-start test and distinguish it from naturally staggered process startup.
All-host convergence timing needs clock qualification; controller receipt time is
an orchestration measurement, not precise discovery latency. Buffer events locally
and summarize after measurement to avoid control traffic proportional to matches.
Predeclare instrumentation memory budgets as the expected match graph grows.

1. **Discovery baseline:** strict config/plan, Zig worker, minimal local runner
   and agent, participant/endpoint scaling scenarios, bounded discovery completion,
   event timestamps/distributions, resource measurements, artifacts, and offline
   summaries. Include a tiny data-exchange check for functional validation. Keep
   the protocol independent of the runner language.
2. **Distributed and reproducible:** multi-host placement, deployment/connection
   policy, clock qualification, affinity, resource accounting, repetitions/sweeps,
   comparisons, control-loss handling.
3. **Data performance and broader scenarios:** publish/consume and RTT, pacing,
   fixed duration/count completion, bounded drain, forwarding, filtering, durability/late join, churn,
   external services/wrappers, raw/loan variants, other language/vendor workers.

Acceptance examples for the discovery slice: expected peers are correctly identified;
missing matches yield a bounded failed result; delayed matching appears in the
completion distribution; entity-enable skew is recorded; a killed worker leaves a
partial bundle and no orphaned siblings; misspelled configuration fails before launch.

Acceptance examples for subsequent data scenarios: a count-limited reliable run finishes as
soon as verified delivery completes; lost best-effort tails are reported within
the drain bound; a killed worker leaves a failed partial bundle without orphaned
siblings; unknown configuration keys fail before launch; RTT works without synced
hosts; histogram merging preserves counts; warmup/late samples obey phase rules;
missed pacing deadlines remain visible. Deterministic protocol tests cover duplicate
commands, stale epochs, timeouts, and disconnects using a fake clock. Live tests
check end-to-end lifecycle behavior, not fragile absolute speed thresholds.

## Decisions to discuss next

- Local socket protocol framing and connection identity; workers opt in explicitly.
- State schema, supported v1 entry operations, and transition metric attribution.
- Control topic schemas/QoS, bounded artifact transfer, and stable-version pinning.
- TOML vs ZON after sketching fan-out, relay, and late-join entity graphs.
- Local-first delivery with multi-host protocol designed now vs multi-host in the
  very first usable release.
- Discovery-scaling axes, event observability, and the initial expected-match graph.
- Default receive mode, histogram representation, and final report encoding.

## Source pointers

- [Pinned Bench documentation](https://github.com/OpenDDS/OpenDDS/blob/86b4e68bb651a972397b22b3b1ccc5dae483e504/docs/internal/bench.rst)
- [Pinned Bench schema](https://github.com/OpenDDS/OpenDDS/blob/86b4e68bb651a972397b22b3b1ccc5dae483e504/performance-tests/bench/idl/Bench.idl)
- [Pinned worker lifecycle](https://github.com/OpenDDS/OpenDDS/blob/86b4e68bb651a972397b22b3b1ccc5dae483e504/performance-tests/bench/worker/main.cpp)
- [Pinned write action](https://github.com/OpenDDS/OpenDDS/blob/86b4e68bb651a972397b22b3b1ccc5dae483e504/performance-tests/bench/worker/WriteAction.cpp)
- [Pinned reader measurements](https://github.com/OpenDDS/OpenDDS/blob/86b4e68bb651a972397b22b3b1ccc5dae483e504/performance-tests/bench/worker/WorkerDataReaderListener.cpp)
- [Pinned statistics implementation](https://github.com/OpenDDS/OpenDDS/blob/86b4e68bb651a972397b22b3b1ccc5dae483e504/performance-tests/bench/common/PropertyStatBlock.cpp)
- Existing zzdds context: [testing strategy](https://github.com/zz-iot/zzdds/blob/99dac6a1746da17611a0cd2c54a134cd1135852c/docs/design/testing-strategy.md),
  [thread model](https://github.com/zz-iot/zzdds/blob/99dac6a1746da17611a0cd2c54a134cd1135852c/docs/design/thread-model.md), [raw loan API](https://github.com/zz-iot/zzdds/blob/99dac6a1746da17611a0cd2c54a134cd1135852c/docs/design/raw-loan-api.md),
  [TOML parser](https://github.com/zz-iot/zzdds/blob/99dac6a1746da17611a0cd2c54a134cd1135852c/src/config/toml.zig), and
  [reliable readiness extensions](https://github.com/zz-iot/zzdds/blob/99dac6a1746da17611a0cd2c54a134cd1135852c/idl/zzdds.idl).
