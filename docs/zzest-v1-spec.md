# zzest v1 implementation specification

Revision 0.1, 2026-10-02 — original review draft. See the
[implementation status](implementation-status.md) for current coverage.

This consolidates the [discussion draft](performance-framework.md),
[configuration standards review](zzest-dds-configuration-standards.md), and
[worked discovery experiment](zzest-discovery-experiment.md). This document takes
precedence where the earlier proposals differ. MUST denotes a proposed v1 release
requirement; it does not imply that every implementation choice below has already
been approved individually.

## 1. Decisions, scope, and release boundary

Agreed direction: the product is **zzest**; all three core processes and routine
statistics/report processing use Zig; Linux, Windows, and macOS are required;
distributed control uses pinned stable zzdds, workers use the candidate zzdds;
local worker coordination is sparse IPC; discovery scaling comes first; scenarios
name their states and results retain state identity. Python is optional for
independent verification, analysis, and visualization. Generic improvements extend
zidl/zzdds infrastructure, with no zzest concepts added to zidl.

The following complete the v1 scope as **recommendations for review**:

- Separate zzest repository from implementation start; retain these documents here
  until it exists. No repository creation/publication is implied by this spec.
- TOML authoring with IDL-generated decoding and an extended existing generic parser.
- Local and multi-host execution in v1. Operators install binaries and start nodes;
  remote provisioning, scheduling services, and automatic deployment are deferred.
- Finite linear state sequences; create/enable/delete named application instances,
  while preserving other instances across transitions. General live graph editing
  and QoS mutation are deferred.
- A discovery-only worker with one built-in probe type. A tiny post-measurement
  data-exchange check is an acceptance fixture, not a general workload engine.

Required experiments: participant scaling with fixed endpoints/participant;
endpoint scaling at fixed participants; graceful reader join and departure from an
established writer population. The worked example is the reference join/departure
scenario. All run with real candidate UDP discovery/reliability, not mocks.

Deferred: general publish/consume/echo/forward pacing, latency under data load,
arbitrary IDL payloads, CFT/state-specific QoS mutation, crash/partition experiments
as workloads, branching/loops, brokers/profiler adapters, standard XML/JSON import,
Android/iOS, a web UI, automatic performance gating on shared CI. Crash handling of
the framework itself is required even though crash experiments are deferred.

## 2. Architecture and ownership

```text
TOML -> parse/decode -> resolve/validate -> execution plan -> zzest controller
                                                              |
                                                     stable zzdds DDS
                                                              |
                                                          zzest-node
                                                              |
                                                local framed worker protocol
                                                              |
                                                   zzest-worker (candidate)
                                                              |
                                                candidate DDS test network
```

`zzest` owns planning, fixed allocation, run/state authority, validation of results,
and artifact aggregation. `zzest-node` owns admission, launching configured binaries,
local IPC, process-tree supervision, resource collection, and artifact staging.
`zzest-worker` owns native candidate DDS objects, callbacks, observations, and its
local copy of the state plan. Non-workers do not owe protocol acknowledgements.

Only one controller incarnation may own a run. V1 does not recover leadership or
resume a partially executed run. A restarted controller can inspect/retrieve
artifacts, but a fresh execution gets a new run ID. A node admits at most one active
run in v1. Disjoint-node runs may share a management domain if admission identities
and domain reservations do not conflict.

Ordinary operation assumes a trusted test network. A run token prevents accidental
cross-run association; it is not authentication against malicious peers. DDS
Security and authenticated remote administration are separate scope decisions;
v1 MUST not advertise an authenticated multi-tenant execution service.

## 3. Repository, dependencies, and build isolation

Proposed repository layout:

```text
idl/                 configuration, plan, control, result, probe schemas
common/              schema-independent clocks/IDs/statistics/helpers
controller/          stable zzdds package/build root
node/                same stable dependency graph as controller
worker/              independent candidate package/build root
tools/               report, compare, artifact decoding
platform/            IPC/process/resource backend implementations
scenarios/           authored examples and acceptance scenarios
tests/               deterministic, platform, distributed, golden fixtures
verification/        optional independent Python checks
```

The controller/node release manifest pins stable zzdds, its transitive zidl and
runtime identities, Zig version, build options, and binary hashes. The worker build
accepts an explicit candidate path or content-addressed package. Each build MUST
obtain DDS-related generated modules and `zidl_rt` through its own zzdds dependency,
not add a second copy of the same runtime to that executable's module graph.

Use separate build roots, output directories, and generated artifacts. Sharing an
immutable compiler download is allowed; selecting a worker dependency MUST NOT alter
stable resolution. Do not link both DDS versions into a worker or rely on ambient
shared-library search paths. Shared common source must not import an implicit global
zzdds module. The same schema may be generated separately for each compatible
toolchain; compare encoded fixtures, not Zig in-memory layouts.

New TOML generation may require a newer zidl than the selected stable zzdds release
originally pinned. Qualify an explicit control build combination (stable zzdds source
plus compatible pinned zidl/runtime), using one runtime module throughout that graph.
This is a recorded dependency override, not permission to track latest zidl or to
pull candidate zzdds into the controller. If the combination is incompatible, land
an upstream dependency hook/backport or select a suitable stable release; do not
work around it by importing duplicate runtimes. M0/M1 must prove this combination
before the full configuration schema is committed to a release.

The [control build](../control/build.zig.zon) pins zzdds v0.4.3 for Zig 0.17.1.
The [worker](../worker/build.zig.zon) defaults to the same release and can be
overridden independently. Record any baseline override in the run artifacts.

zzdds acceptance CI uses a released zzest control plane and builds the
worker and broker against its candidate checkout. zzest CI pins a reproducible candidate baseline and separately may test
latest zzdds. Cross-project PRs can explicitly override pins, recorded in artifacts.
Neither repository recursively invokes the other's complete CI.

## 4. Authoring, IDL model, and planning

### 4.1 Decode pipeline

`TOML bytes -> source-located generic tree -> generated presence-aware records ->
resource resolution -> experiment validation -> concrete execution plan`.

Extend the existing zzdds parser and zidl TOML generation. No second field-by-field
decoder is permitted in zzest. Generic mechanisms belong in zidl/parser code;
DDS-specific resource semantics belong in reusable DDS configuration code; zzest
planning stays in zzest. Extracting a reusable parser package is acceptable if it
preserves one implementation and test corpus.

Required parser/generator capabilities: quoted and dotted keys; arrays of records
(inline and table-array forms); nested scalar/record sequences; named table
collections; bounded strings/collections where the schema needs them; strict enum
and range validation; field-presence preservation; source locations; unknown-key
and duplicate-key diagnostics. Existing scalar/nested-struct/string-sequence support
is insufficient. Unsupported syntax must fail explicitly. Document supported TOML
coverage; do not advertise complete TOML compliance without a conformance audit.

Presence must survive until overlays are resolved: absence differs from false,
zero, empty string, and empty sequence. A missing collection inherits; an explicitly
supplied sequence replaces that sequence. Named resource collections merge by name
only at declared resource-composition points; duplicate definitions across files
are errors, not implicit overlays. Source file order must not choose a winner.

### 4.2 Logical schema contract

The table below defines the records to express in `idl/`; field types and constraints
are normative for this revision, while generated identifiers may follow project
conventions. Wire records are separate from authored records.

| Record | Required contents and rules |
|---|---|
| ResourceCatalog | Named QoS libraries/profiles, domains, type registrations, topics, applications; file-independent qualified identities |
| ApplicationDefinition | Named participant definitions, publisher/subscriber containers, endpoint definitions, resource references, presence-aware QoS |
| Scenario | Schema major/minor, name, resource-file list, run policy, domain bindings, roles, measurement policy, ordered state names, named states |
| RunPolicy | Positive run timeout, repetitions >=1, unsigned 64-bit seed |
| DomainBinding | Qualified domain reference and either explicit reserved domain ID or coordinated allocation request |
| Role | Application reference, positive count, node label, processes=`one_per_instance`, initial_entities=`absent` |
| State | Name, unique member-role list, ordered entry operations, completion kind, positive timeout, optional duration, measure_entry |
| EntryOperation | Kind `create_and_enable` or `delete_application_entities`; nonempty target-role list |
| Completion | `duration`, `expected_graph_ready`, or `expected_graph_remaining` |
| MeasurementPolicy | Local monotonic clocks; selected distributions; raw-event retention; positive per-worker byte budget; optional resource sample period |
| ExecutionPlan | Expanded process/application/entity IDs and generations, graph per state, barrier membership, ordered operations, resolved QoS/runtime options, placement, budgets, provenance |

Tables supply names in the TOML example; a generic named-collection mapping injects
those keys into typed records. IDs in the plan are assigned deterministically from
canonical names, not raw TOML iteration order. Fixed-width IDs are mapped back to
full authored paths in the bundle. All IDs are unique within their documented scope.

Authored durations are exact decimal values followed by `ns`, `us`, `ms`, `s`, or
`min`, normalized to integer nanoseconds with checked arithmetic. Reject sub-ns
values and overflow. Execution deadlines cannot be infinite. DDS QoS infinity and
unlimited limits are explicit typed values, not negative execution deadlines.
Schema major mismatches fail; new fields in the same supported version still need
recognition, not permissive silent ignoring.

### 4.3 Resource resolution and standard alignment

Use DDS policy/enum names and distinct library/domain/application/instance concepts
from DDS-XML/JSON. A TOML spelling is not itself standard XML/JSON conformance.
Standard adapters are deferred, with the mapping captured in the standards note.

V1 profile resolution supports one qualified base profile with cycle detection.
Order: explicit base chain -> derived profile -> entity overrides -> recorded CLI
overrides; apply remaining DDS defaults only after these overlays. No multiple-base
conflict rules or topic-filter selection in v1; reject those requested features.
Domain/application inheritance and vendor opaque settings are also rejected unless
explicitly added to the capability contract. Do not silently flatten unknown semantics.

An imported profile adapter added later must implement its standard's resolution
semantics before the zzest override layer. Runtime/transport settings are a separate
candidate configuration input; resolve and archive them, disabling accidental reads
of unrelated working-directory configuration wherever the API supports it.

Resource filenames resolve relative to their declaring document. Inputs are loaded
once, hashed, and captured. No executable config, implicit environment substitution,
or network schema fetching at run time. Paths and runtime node endpoints are not
embedded in DDS application definitions.

### 4.4 Preflight and resource limits

`validate` performs syntax, reference, type, cycle, and static lifecycle checks.
`plan` expands instances and budgets without launching workers. `run` adds node
admission and worker-capability checks. Every requested feature must be supported
by its target before any candidate entity is created.

Membership is frozen per state. Entry targets must be members; creating an existing
application or deleting an absent one is a validation error. Unchanged applications
survive. V1 state names occur once in the finite list; the protocol nevertheless
carries occurrence epochs for future repetition support. Each repetition is a fresh
run ID, fresh workers, and fresh candidate identities.

Expected association counts use checked 64-bit arithmetic. The planner derives only
its supported simple topic/type/partition/QoS matching rules; unsupported matching
semantics fail, rather than guessing an expected graph. A graph may be represented
as role/set relationships without materializing every pair. Report estimated entity,
pair-tracking, event, artifact, and process budgets before launch; reject plans that
exceed configured limits. No unbounded arrays proportional to a quadratic graph.

Proposed default limits: 64 MiB resolved plan per node, 1 MiB event buffer per worker,
256 MiB artifacts per worker, 8 GiB aggregate bundle. Limits are configurable and
recorded; exceeding them is explicit, not silent truncation. Event-budget overflow
may preserve unaffected counters but invalidates affected distribution claims.

## 5. Placement, domains, and isolation

Node bindings are explicit named labels mapped to admitted node incarnations.
Do not redistribute processes after a run starts. V1 nodes are homogeneous in the
sense that each has a configured compatible worker binary; mixed operating systems
are permitted. The same local runner uses the real node/worker protocol.

Separate management and candidate domains. Allocate candidate domain IDs from an
operator-configured nonoverlapping pool shared by cooperating controllers, or require
an explicit external reservation for independent controllers. A random domain ID
is not a reservation. A DDS partition does not isolate participant discovery.
Fail on unexpected candidate peers; do not include them as successful discoveries.

Management interface selection and CPU placement are optional declared capabilities.
Record requested/effective values. Domain separation is not CPU/network isolation.
Keep ordinary management application traffic and resource sampling measurable;
stable DDS discovery/reliability traffic may continue even during a quiet state.

## 6. State machine and measurement boundaries

Worker process lifecycle: `CONFIGURING -> IDLE -> EXECUTING -> FINALIZING -> EXITED`,
with failure/cancellation possible in every nonterminal state. Scenario state names
are arbitrary data; they are not additional protocol message kinds.

For each state the controller performs:

1. **PREPARE:** participants validate next epoch and stage references/buffers. No
   observable candidate mutation. Arm local state timeout and process maximum deadline.
2. **ARM:** all observers establish their local observation boundary, select the
   new metric epoch, and acknowledge. Callback capture is active before acknowledgement.
3. **APPLY:** after all required ARM acknowledgements, mutating roles apply entry
   operations in order. Nonmutating roles receive the same committed epoch. Record
   actual operation/enable timestamps; no simultaneous-start promise is made.
4. **COMPLETE:** members report final local facts when the completion condition
   holds. An application-level acknowledgement includes its applied command ID.
   The controller validates the whole state's facts and issues END_STATE.
5. **END_STATE:** members close the occurrence, acknowledge, and return to IDLE.
   Subsequent callbacks are retained as between-state events until the next ARM.

There is no all-host atomic commit. A partial APPLY is a failed/incomplete state,
not a rollback opportunity. V1 aborts and collects diagnostics. Deadline misses,
transition skew, and absent members are visible in results. The overall run maximum
also applies during preparation, artifact collection, and cleanup.

Observation starts at ARM. `measure_entry=true` includes apply/create/enable work;
the ARM-to-APPLY lead is separately recorded. A duration state's local duration
starts at APPLY reception. Such windows need not coincide across hosts. Exact global
simultaneity and shared wall-clock scheduling are deferred; cross-host timestamp
subtraction is prohibited without a separately implemented clock qualification.

`expected_graph_ready` requires matched pairs at both ends and writer-side reliable
readiness for required reliable pairs. Persistent ready pairs satisfy membership
without generating artificial new latency samples. `expected_graph_remaining`
requires deletion completion and removal of specified matches at survivors, with
required remaining matches intact. Matching/readiness regression before END_STATE
is recorded and causes failure for these baseline scenarios; it does not silently
withdraw an already-sent acknowledgement. Callback histories are reconciled offline
to catch regressions racing completion.

Count-based online completion is provisional when GUID reconciliation is pending.
The final result cannot pass exact-graph validation without identity evidence.
Worker callbacks remain local; report coarse completion, not one network message
per association. A timeout sends a terminal summary with missing counts and an
artifact reference for detailed identities.

## 7. Control contract

### 7.1 Identity and payload rules

Every directed message contains protocol major/minor, 128-bit controller incarnation,
128-bit run ID, node incarnation, process ID (zero for node-wide commands), state ID,
64-bit occurrence epoch, and 64-bit command/event ID. Human-readable state names
are bounded to 128 UTF-8 bytes and resolved to plan IDs before execution. Sequence
IDs must not wrap within a run. The authoritative plan hash is included at admission
and checked by every worker.

Commands: `RESERVE`, `INSTALL_PLAN`, `LAUNCH`, `PREPARE`, `ARM`, `APPLY`, `END_STATE`,
`FINALIZE`, `CANCEL`, `RELEASE`, `QUERY_STATUS`, `ACK_EVENT`, and artifact transfer
requests. QUERY_STATUS and ACK_EVENT are bounded housekeeping messages outside the
ordinary state-command sequence and cannot mutate candidate entities. Responses distinguish
received, applied, rejected, and terminal failure; only applied acknowledgements
satisfy state barriers. `HELLO` exchanges versions, capabilities, and binary/plan
identities. `COMPLETE`, `FAILED`, and `REPORT_AVAILABLE` are worker-originated events.

Each target has at most one outstanding ordinary command. Retransmission reuses
its ID and identical payload hash. Duplicate commands return cached outcomes without
reapplying mutations. Out-of-order commands are rejected, not reordered implicitly.
Stale run/epoch/incarnation messages cannot change state. An ID reused with different
content is a protocol error. CANCEL preempts any ordinary command and is idempotent;
its terminal outcome does not wait for the ordinary command's completion.

Command timeout retries occur within a fixed absolute deadline, not a deadline
extended on each retry. Default command wait is 5 seconds; operations that legitimately
take longer use the declared state/launch deadline. Workers emit accepted/applied
responses so transport delay and long operation duration remain distinguishable.

### 7.2 DDS topics and QoS proposal

All control topics are versioned under a `zzest.control.v1` namespace and carry
bounded IDL types. Namespace here means a topic naming convention, not an implied
DDS partition isolation guarantee. Per-node filtering is an optimization; recipients
must still validate addressing before acting.

| Topic | Key / policy | Use |
|---|---|---|
| NodeStatus | Node incarnation; reliable, transient-local, keep-last 1 | Available/busy, capabilities, configured worker identity |
| Command | Run + target; reliable, volatile, keep-last 8 | One ordinary command in flight plus cancellation |
| Event | Run + source; reliable, volatile, keep-last 32 | Acknowledgements, completion, failure |
| ArtifactChunk | Run + transfer ID; reliable, volatile, keep-last 8 | Explicit bounded transfer window |

The [management implementation](../control/src/mgmt_dds.zig) uses finite
writer blocking and the per-instance KEEP_LAST depths above. Readers and
writers set max_instances and max_samples to LENGTH_UNLIMITED. Run IDs
create distinct keys across sequential runs on a persistent daemon, so a
limit based only on concurrently admitted runs could reject later runs. Retry write timeouts only until the
original operation deadline. Late subscribers recover by application-level status
queries/retransmission; historical command execution is not enabled by durability.
Receivers persist terminal outcomes locally and retain them until release. Event
acknowledgements permit bounded reclamation; on overflow fail the control session.

NodeStatus announces on availability/busy changes and controller solicitation.
Status data is not a lease granting execution rights. RESERVE establishes ownership
and a finite local admission lifetime. Only accepted owner commands may extend that
lifetime outside measured states, within the predeclared run maximum. V1 needs no
per-worker heartbeat during measurement. Prearmed deadlines handle silent loss.

Management readiness is verified before launch. Control packets, bytes where
observable, send/receive timestamps, retries, and control exceptions are recorded.
Do not claim that protocol silence stops DDS background traffic.

### 7.3 Local worker transport

Proposed backends: Unix-domain sockets on Linux/macOS; named pipes on Windows.
Node-created endpoint identifiers and a per-run connection token are passed explicitly
to workers. Connections identify the intended process, not arrival order. External
processes do not get a cooperative-worker requirement by default.

Use a byte stream contract on every backend. Frame header: four literal bytes
`ZZST`, little-endian u16 protocol major, u16 message kind, u32 payload length,
then exactly that many payload bytes. Maximum payload is 65,536 bytes; reject
oversized/truncated/unknown-kind frames. Payload is versioned IDL-generated CDR1
little-endian with its defined encapsulation; never memcpy native Zig structs.
Decode within frame length, declared collection bounds, and a fixed allocation
budget. Checked decoding is a generic prerequisite if generated code does not
already enforce it. Golden byte fixtures cover independent builds and platforms.

The IPC lifecycle vocabulary matches the DDS contract but does not carry DDS
transport semantics. Partial reads/writes, disconnects, cancellation, endpoint
cleanup, and setup timeouts have backend tests. Workers block awaiting coarse
commands; no control polling in the per-event callback path. Bulk worker output
is written to local files; IPC normally carries artifact metadata only.

### 7.4 Artifact transfer

Node/controller transfer uses a manifest with artifact ID, byte length, SHA-256,
kind/schema version, and bounded chunks (at most 32 KiB data per chunk). Chunk
offsets and lengths are checked; retries are idempotent. ACK contiguous offsets
with a maximum eight-chunk window. Verify complete content before publishing the
final artifact. Opaque artifact IDs map into the run directory, never sender-supplied
arbitrary destination paths. No transfer while any measured state is active,
except bounded failure diagnostics needed to abort. Enforce per-artifact/node/run
budgets before admission and while receiving. Partial files remain explicitly partial.

## 8. Worker instrumentation and discovery observability

Use the native generated DDS API and a zidl-generated keyless Probe type with one
unsigned 32-bit member. The type is compiled in; no runtime type compiler is needed.
Install listeners before entity activation where supported. Callbacks record local
monotonic timestamps and minimal identity/status data without file/network I/O.
Preallocate bounded event storage; use a concurrency-safe bounded capture mechanism
and document its drop policy. Expensive mapping/aggregation happens off the callback
path or offline. Do not silently serialize all observation threads on an unbounded
global lock.

The current candidate IDL exposes `get_rtps_guid`, matched-peer GUID lookups, ordinary
matching callbacks, and reliable readiness extensions. These are available design
inputs, not yet verified sufficient under races. M0/M2 must establish which callback
threads fire, whether status deltas coalesce, when peer identities are accessible,
and what remains available after unmatching. Cache peer GUID mappings while valid.
If exact transitions cannot be reconstructed, add a minimal generic discovery event
hook in zzdds or mark that capability unavailable; do not infer exact event timing
from periodically sampled counts.

Per-worker identity manifests map plan entity IDs/generations to actual GUIDs.
Stage these locally and transfer after measurement. Newly created GUIDs need not
be broadcast per endpoint during join; correlate recorded GUID events afterward.
Late callbacks retain the source entity generation so deletion/recreation cannot
attribute an old event to a new instance.

Direct participant discovery timing is a separate capability. The public participant
enumeration APIs are snapshots, not proof of a timestamped event stream. V1 must
report endpoint discovery/readiness scaling; report direct participant timing only
after auditing/implementing an appropriate event hook. Never label endpoint matching
as direct SPDP discovery latency.

## 9. Measurement and statistics contracts

Every observation includes run/state/epoch, process, entity generation, peer identity
where applicable, event kind, and local integer nanoseconds. Store clock source,
resolution information, and suspend behavior. Host suspension/clock discontinuity
during a run invalidates affected timing; monotonic values from different hosts are
never directly subtracted. Wall time is metadata only.

Required distributions: local entity construction/enable duration; first/all expected
endpoint matches relative to local entry/enable; writer reliable-readiness relative
to local boundaries; survivor observation-window delay for join/unmatch. Preserve
the timing origin in each metric definition. ARM-to-APPLY lead and controller phase
duration are separate orchestration measurements. A persistent association produces
no new discovery-latency observation merely because the state changed.

Observations during ARM/entry belong to the new epoch. After END_STATE and before
the next ARM they are retained under an explicit between-state category. Samples
in future data workloads will need origin and observation epochs separately; reserve
that distinction now. Resource intervals crossing boundaries are marked mixed unless
their underlying observations permit a valid split.

Always report count, missing/timeout/censored count, min/max, mean, population
variance, and histogram definition. Empty sets produce absent statistics, not zeros.
Preserve per-entity and per-run summaries alongside aggregates; do not average
percentiles or use pair observations as independent run repetitions.

Proposed v1 histogram: integer log-linear nanosecond bins, with 256 subdivisions per
power-of-two range. Values 0..511 ns use exact bins. For x>=512, e=floor(log2(x)),
width=2^(e-8), j=floor(x/width)-256; bin covers [(256+j)*width,
(257+j)*width). All accepted durations fit nonnegative signed 64-bit ns; remaining
values increment overflow, negatives increment invalid. Record scheme/version and
64-bit counts; checked merges require matching definitions. Quantiles use nearest
rank over valid observations and return the selected bin interval, optionally its
midpoint with the approximation labelled. No undisclosed truncation of tails.

Use mergeable online moments with a documented stable algorithm; verify against
independent Python calculations on fixtures. Keep integer counts and exact min/max.
Counter overflow invalidates the statistic, not saturation to a plausible value.
Report tail-support counts; suppress p99.9 by default below 10,000 valid observations
and explain that this display rule is not a confidence guarantee.

Node resource metrics: process CPU time and elapsed interval (CPU utilization defined
as CPU-time delta / elapsed; 100% equals one logical CPU), RSS where available, and
peak RSS with platform semantics labelled. Other counters/affinity are optional
capabilities. Missing data is unavailable, not zero. Include node-agent overhead
separately; do not combine it with candidate worker CPU without explicit labelling.

## 10. Results, CLI, and failure outcomes

Proposed commands: `zzest validate`, `zzest plan`, `zzest run`, `zzest report`,
`zzest compare`; `zzest-node` serves configured binaries; `zzest-worker` can execute
a standalone single-process plan for diagnostics. Nodes advertise preinstalled
binary hashes. Remote arbitrary shell command deployment is not required for v1.

Each run bundle contains original input bytes, expanded plan and provenance, stable
and candidate/toolchain identities, node/placement/runtime configuration, control and
state timelines, identity manifests, worker observations/summaries, resource data,
logs, and artifact completeness/hash manifests. Publication uses atomic replacement
where supported and a final completeness marker; a missing marker means partial.

Canonical machine records use versioned generated IDL/CDR files plus a documented
framed event stream; the human report is text. Provide a JSON export from the Zig
post-processing tool for independent consumers (machine output, not authored config).
Represent 64-bit integer timestamps/counts as decimal strings in that JSON schema
to avoid loss in binary64 consumers. JSON export and CDR decode must be checked
against the same golden records; do not hand-maintain unrelated metric definitions.

Report four dimensions separately: execution outcome, topology/delivery correctness,
measurement validity, and optional performance threshold result. A zero worker exit
does not prove all four. Any incomplete required dimension prevents an overall pass.
`compare` MUST flag incompatible schema/metric definitions, instrumentation settings,
build mode, and placement/environment differences; v1 need not compute significance
or automatically gate a performance regression.

Failure classes: configuration, admission/capability, control/IPC, candidate process,
state timeout/topology deficit, instrumentation overflow, artifact failure, cancellation.
Record initial evidence and unknown attribution. A stalled stable control stack is
not automatically a candidate performance failure. No automatic retry inside a
measurement; any rerun has a new run identity and is not silently substituted.

Every worker has a fixed local maximum runtime. Every node has an independent
watchdog and cleans up the owned process tree after cancellation/deadline: cooperative
cancel, 5 s grace, platform termination, then forced cleanup within a further 5 s.
Stop is bounded even when a DDS API blocks. Node death requires an owned OS lifetime
container or equivalent supervisor arrangement: e.g. Windows Job Objects and a POSIX
supervisor/watchdog capable of cleaning up descendants. Parent PID checks alone do
not guarantee tree cleanup. These are backend acceptance requirements, not promises
that identical OS primitives exist. Nodes retain partial artifacts locally after
controller loss. No infinite DDS acknowledgement wait is permitted in shutdown.

## 11. Validation and CI

Deterministic framework tests use injected clocks and model events, not wall-clock
sleeps. Live acceptance tests use bounded real waits and assert lifecycle/correctness,
not fragile absolute discovery-speed thresholds. Required coverage:

| ID | Acceptance criterion |
|---|---|
| A01 | Stable controller/node binaries remain byte-identical when only candidate source changes |
| A02 | Two candidate workers discover/match, report GUID identities/readiness, complete, and produce a valid report |
| A03 | Same lifecycle passes on Linux, Windows, macOS; local IPC framing/cancellation covered on each |
| A04 | Two-host run uses DDS management, correctly identifies placement, and does not compare remote monotonic clocks |
| A05 | Discovery join/departure produces 16 -> 32 -> 16 validated pairs in the reference plan, with persistent entities retaining GUIDs |
| A06 | Participant-count and endpoint-count sweeps expand separately and retain concrete graphs and per-run results |
| A07 | Unknown keys, duplicate names, cycles, absent state definitions, unsupported capabilities and impossible budgets fail before candidate creation |
| A08 | Repeated/stale commands do not repeat entity mutations; cancellation preempts a stuck operation |
| A09 | Worker, node, and controller termination each leave bounded cleanup and explicit partial artifacts |
| A10 | Missing/misidentified matches and readiness regression cannot pass by matching counts alone |
| A11 | Histogram merge/count/quantile bounds and moments agree with independent fixture calculations; boundary/counter overflow tested |
| A12 | Tiny event/artifact budgets yield explicit incomplete/invalid outcomes, never fabricated complete statistics |
| A13 | No per-association management reporting during measurement; raw events/large artifacts transfer afterward |
| A14 | A post-measurement probe fixture exchanges a sample; it is excluded from discovery metrics |

Protocol model tests cover duplicate/reordered frames, disconnect after apply but
before acknowledgement, stale incarnations, partial state apply, and deadline races.
Generated decoder tests include invalid lengths/bounds, enum values, truncated input,
and failure-path cleanup. Parser tests cover the exact example syntax and presence
semantics, not only successful scalar decoding.

Shared CI runs small configurations. Dedicated multi-host runners run A04 and repeat
scaling sweeps; the v1 release cannot waive A04 because hosted CI lacks multicast
between machines. Performance baselines are informational until controlled hardware
and a variance policy exist. No throughput/latency performance claims are part of
specification validation.

## 12. Original implementation sequence and review checkpoints

**M0 — version and event proof.** Establish separate build roots, choose a stable
pin, generate a minimal compatible control message, launch two candidate workers
through local IPC, observe exact endpoint identities/readiness, and collect a small
report. Use a compiled fixture plan, not a throwaway parser. Demonstrate A01/A02;
audit callback ordering/unmatch identity. Address control/candidate API gaps here.

**M1 — generic configuration foundations.** Extend existing parser/zidl support,
land generic tests upstream, specify checked CDR decoding bounds, and generate typed
scenario/resource records. Validate both worked TOML documents; add presence and
reference diagnostics. Record the tested zidl/runtime pins for each build graph.

**M2 — state protocol and portable supervision.** Implement admission, fixed plans,
ARM/APPLY/END lifecycle, idempotency, cancellation, local deadlines and artifacts.
Complete desktop platform smoke tests and one two-host run before scaling further.

**M3 — complete discovery experiments.** Implement persistent application lifetimes,
join/departure, independent participant/endpoint scaling, exact graph reconciliation,
bounded instrumentation and resource collection. Add a participant-event hook only
if the capability audit justifies it; label metric availability accurately.

**M4 — reports, verification, release.** Finish mergeable statistics, JSON export,
offline reports/comparisons, independent Python fixtures, fault coverage and CI
integration from zzdds. All A01–A14 must pass or the release scope must be explicitly
revised; do not quietly turn missing capabilities into passing skips.

Review points remaining: acceptance of the recommended scope in §1; supported OS baselines and supervision mechanisms; exact IDL
declarations generated from §4/§7/§10 and version compatibility fixtures. Proposed
QoS depths, byte budgets, timeouts, and histogram precision are concrete starting
values, to be adjusted with documented evidence before protocol/schema freeze.
These are bounded implementation decisions, not a need to restart architectural
brainstorming.
